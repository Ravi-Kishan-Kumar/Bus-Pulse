"""Kafka to TimescaleDB streaming analytics for simulated occupancy."""

from __future__ import annotations

import hashlib
import json
import os
import time
import statistics
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb
from confluent_kafka import Producer
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, from_json, max as spark_max, to_timestamp, window
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)
from ridesense.ml.features import FEATURE_COLUMNS, make_features

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://ridesense:ridesense-local-only@timescaledb:5432/ridesense")
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/app/checkpoints")
OCCUPANCY_THRESHOLD = float(os.getenv("OVERCROWD_THRESHOLD_PCT", "85"))
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "60"))
ALLOWED_LATENESS = int(os.getenv("ALLOWED_LATENESS_SECONDS", "60"))
_LAST_INGEST_MONOTONIC: float | None = None
_STREAM_MAX_SEEN_TS: datetime | None = None
_LGBM_MODEL = None
_LGBM_MODEL_MTIME: float | None = None
_SCHEMA_VERIFIED = False
_OUTPUT_PRODUCER = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "client.id": "bus-pulse-spark-output",
    "enable.idempotence": True,
    "acks": "all",
    "queue.buffering.max.messages": 100000,
    "queue.buffering.max.ms": 20,
})


def _safe_produce(producer: Producer, topic: str, key: str, value: bytes, retries: int = 5):
    for attempt in range(retries):
        try:
            producer.produce(topic, key=key, value=value)
            producer.poll(0)
            return
        except BufferError:
            producer.poll(0.5)
    producer.flush(2)
    producer.produce(topic, key=key, value=value)
    producer.poll(0)

EVENT_SCHEMA = StructType([
    StructField("schema_version", IntegerType()), StructField("event_id", StringType()),
    StructField("event_type", StringType()), StructField("vehicle_id", StringType()),
    StructField("route_id", StringType()), StructField("region_id", StringType()),
    StructField("direction_id", IntegerType()),
    StructField("event_ts", StringType()), StructField("produced_ts_ms", LongType()),
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("progress_m", DoubleType()), StructField("speed_mps", DoubleType()),
    StructField("capacity", IntegerType()),
    StructField("seat_capacity", IntegerType()), StructField("stand_capacity", IntegerType()),
    StructField("support_capacity", IntegerType()), StructField("vehicle_type", StringType()),
    StructField("capacity_range_min", IntegerType()), StructField("capacity_range_max", IntegerType()),
    StructField("delay_s", IntegerType()),
    StructField("onboard_count", IntegerType()), StructField("seated_count", IntegerType()),
    StructField("standing_count", IntegerType()), StructField("supported_standing_count", IntegerType()),
    StructField("unsupported_standing_count", IntegerType()), StructField("occ_est_pct", DoubleType()),
    StructField("apc_missing", BooleanType()), StructField("advisory_extra", BooleanType()),
])


def _dt(value):
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _ensure_schema(cur):
    global _SCHEMA_VERIFIED
    if _SCHEMA_VERIFIED:
        return
    cur.execute("ALTER TABLE simulation_status ADD COLUMN IF NOT EXISTS fleet_reset_ms bigint NOT NULL DEFAULT 0")
    _SCHEMA_VERIFIED = True


def write_raw(batch, batch_id: int):
    global _LAST_INGEST_MONOTONIC, _STREAM_MAX_SEEN_TS
    rows = [r.asDict(recursive=True) for r in batch.collect()]
    if not rows:
        return
    ingest_monotonic = time.monotonic()
    interval = max(0.001, ingest_monotonic - _LAST_INGEST_MONOTONIC) if _LAST_INGEST_MONOTONIC else 1.0
    _LAST_INGEST_MONOTONIC = ingest_monotonic
    now = datetime.now(timezone.utc)
    event_times = [_dt(r["event_ts"]) for r in rows]
    produced_ages = [max(0.0, r["produced_ts_ms"] / 1000 - ts.timestamp())
                     for r, ts in zip(rows, event_times) if r.get("produced_ts_ms")]
    batch_max = max(event_times) if event_times else None
    if batch_max and (_STREAM_MAX_SEEN_TS is None or batch_max > _STREAM_MAX_SEEN_TS):
        _STREAM_MAX_SEEN_TS = batch_max
    lateness_floor = (_STREAM_MAX_SEEN_TS.timestamp() - ALLOWED_LATENESS) if _STREAM_MAX_SEEN_TS else 0.0
    late_dropped = sum(ts.timestamp() < lateness_floor for ts in event_times) if lateness_floor else 0
    ooo_applied = (sum(lateness_floor <= ts.timestamp() < _STREAM_MAX_SEEN_TS.timestamp() for ts in event_times)
                   if _STREAM_MAX_SEEN_TS else 0)

    # Deduplicate occupancy_state rows within the micro-batch
    seen_occ: set[tuple[datetime, str]] = set()
    occ_cols: list[list] = [[] for _ in range(23)]
    for r, event_ts in zip(rows, event_times):
        key = (event_ts, r["event_id"])
        if key in seen_occ:
            continue
        seen_occ.add(key)
        vals = (
            event_ts, r["event_id"], r["vehicle_id"], r["route_id"], r.get("region_id") or "whole_city",
            int(r["direction_id"]), r.get("lat"), r.get("lon"), r.get("progress_m"),
            int(r["onboard_count"]), int(r["seated_count"]), int(r["standing_count"]),
            int(r["supported_standing_count"]), int(r["capacity"]), float(r["occ_est_pct"]),
            bool(r.get("apc_missing", False)), int(r.get("seat_capacity", 40)),
            int(r.get("stand_capacity", 30)), int(r.get("support_capacity", 24)),
            r.get("vehicle_type", "Standard city bus (simulation)"),
            int(r.get("capacity_range_min", 60)), int(r.get("capacity_range_max", 75)),
            bool(r.get("advisory_extra", False)),
        )
        for idx, val in enumerate(vals):
            occ_cols[idx].append(val)

    with psycopg.connect(DATABASE_URL) as conn, conn.cursor() as cur:
        _ensure_schema(cur)
        cur.execute("SELECT COALESCE(fleet_reset_ms, 0) FROM simulation_status WHERE singleton_id=1")
        reset_row = cur.fetchone()
        fleet_reset_ms = int(reset_row[0]) if reset_row else 0

        cur.execute(
            """WITH ins AS (
                   INSERT INTO occupancy_state
                   (event_ts,event_id,vehicle_id,route_id,region_id,direction_id,lat,lon,progress_m,
                    onboard_count,seated_count,standing_count,supported_standing_count,capacity,
                    occ_est_pct,apc_missing,seat_capacity,stand_capacity,support_capacity,
                    vehicle_type,capacity_range_min,capacity_range_max,advisory_extra)
                   SELECT * FROM unnest(
                       %s::timestamptz[],%s::text[],%s::text[],%s::text[],%s::text[],%s::integer[],
                       %s::double precision[],%s::double precision[],%s::double precision[],
                       %s::integer[],%s::integer[],%s::integer[],%s::integer[],%s::integer[],
                       %s::double precision[],%s::boolean[],%s::integer[],%s::integer[],%s::integer[],
                       %s::text[],%s::integer[],%s::integer[],%s::boolean[]
                   )
                   ON CONFLICT (event_ts,event_id) DO NOTHING
                   RETURNING 1
               )
               SELECT count(*) FROM ins""",
            occ_cols,
        )
        inserted_count = int(cur.fetchone()[0])
        duplicates = max(0, len(rows) - inserted_count)

        # Keep only the latest non-stale event per vehicle_id so ON CONFLICT never hits a row twice
        latest_by_vehicle: dict[str, tuple[datetime, int, dict]] = {}
        for r, event_ts in zip(rows, event_times):
            prod_ms = int(r.get("produced_ts_ms") or 0)
            if fleet_reset_ms and prod_ms and prod_ms < fleet_reset_ms:
                continue
            vid = r["vehicle_id"]
            prev = latest_by_vehicle.get(vid)
            if prev is None or (event_ts, prod_ms) >= (prev[0], prev[1]):
                latest_by_vehicle[vid] = (event_ts, prod_ms, r)

        if latest_by_vehicle:
            vl_cols: list[list] = [[] for _ in range(23)]
            for event_ts, _, r in latest_by_vehicle.values():
                vals = (
                    r["vehicle_id"], r["route_id"], r.get("region_id") or "whole_city",
                    int(r["direction_id"]), event_ts, float(r.get("lat") or 0),
                    float(r.get("lon") or 0), float(r.get("progress_m") or 0),
                    float(r.get("speed_mps") or 0), float(r["occ_est_pct"]),
                    int(r["seated_count"]), int(r["standing_count"]),
                    int(r["supported_standing_count"]), now, int(r["onboard_count"]),
                    int(r["capacity"]), int(r.get("seat_capacity", 40)),
                    int(r.get("stand_capacity", 30)), int(r.get("support_capacity", 24)),
                    r.get("vehicle_type", "Standard city bus (simulation)"),
                    int(r.get("capacity_range_min", 60)), int(r.get("capacity_range_max", 75)),
                    bool(r.get("advisory_extra", False)),
                )
                for idx, val in enumerate(vals):
                    vl_cols[idx].append(val)
            cur.execute(
                """INSERT INTO vehicle_latest
                   (vehicle_id,route_id,region_id,direction_id,event_ts,lat,lon,progress_m,speed_mps,occ_est_pct,
                    seated_count,standing_count,supported_standing_count,updated_at,onboard_count,capacity,
                    seat_capacity,stand_capacity,support_capacity,vehicle_type,capacity_range_min,capacity_range_max,
                    advisory_extra)
                   SELECT * FROM unnest(
                       %s::text[],%s::text[],%s::text[],%s::integer[],%s::timestamptz[],
                       %s::double precision[],%s::double precision[],%s::double precision[],%s::double precision[],%s::double precision[],
                       %s::integer[],%s::integer[],%s::integer[],%s::timestamptz[],%s::integer[],%s::integer[],
                       %s::integer[],%s::integer[],%s::integer[],%s::text[],%s::integer[],%s::integer[],%s::boolean[]
                   )
                   ON CONFLICT (vehicle_id) DO UPDATE SET route_id=EXCLUDED.route_id,
                    region_id=EXCLUDED.region_id,direction_id=EXCLUDED.direction_id,event_ts=EXCLUDED.event_ts,lat=EXCLUDED.lat,
                    lon=EXCLUDED.lon,progress_m=EXCLUDED.progress_m,speed_mps=EXCLUDED.speed_mps,
                    occ_est_pct=EXCLUDED.occ_est_pct,
                    seated_count=EXCLUDED.seated_count,standing_count=EXCLUDED.standing_count,
                    supported_standing_count=EXCLUDED.supported_standing_count,updated_at=EXCLUDED.updated_at,
                    onboard_count=EXCLUDED.onboard_count,capacity=EXCLUDED.capacity,
                    seat_capacity=EXCLUDED.seat_capacity,stand_capacity=EXCLUDED.stand_capacity,
                    support_capacity=EXCLUDED.support_capacity,vehicle_type=EXCLUDED.vehicle_type,
                    capacity_range_min=EXCLUDED.capacity_range_min,capacity_range_max=EXCLUDED.capacity_range_max,
                    advisory_extra=EXCLUDED.advisory_extra
                   WHERE vehicle_latest.event_ts <= EXCLUDED.event_ts""",
                vl_cols,
            )

        cur.execute(
            """INSERT INTO dq_metrics
               (ts,query_name,batch_id,events_in,malformed,duplicates,late_dropped,apc_missing,
                ooo_applied,lateness_p95_s,rows_dropped_by_watermark,throughput_eps)
               VALUES (%s,'occupancy_ingest',%s,%s,0,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT DO NOTHING""",
            (now, batch_id, len(rows), duplicates, late_dropped,
             sum(bool(r.get("apc_missing", False)) for r in rows), ooo_applied,
             statistics.quantiles(produced_ages, n=100)[94] if len(produced_ages) > 1 else (produced_ages[0] if produced_ages else 0),
             late_dropped, len(rows) / interval),
        )


def write_windows(batch, batch_id: int):
    raw_rows = [r.asDict(recursive=True) for r in batch.collect()]
    if not raw_rows:
        return
    # Deduplicate by (vehicle_id, window_start) within batch
    dedup: dict[tuple[str, datetime], tuple[datetime, datetime, dict]] = {}
    for r in raw_rows:
        start = _dt(r["window_start"])
        end = _dt(r["window_end"])
        dedup[(r["vehicle_id"], start)] = (start, end, r)
    entries = list(dedup.values())

    wa_starts, wa_vids, wa_rids, wa_means, wa_maxs, wa_counts = [], [], [], [], [], []
    unique_routes: dict[tuple[str, datetime], datetime] = {}
    for start, end, r in entries:
        wa_starts.append(start)
        wa_vids.append(r["vehicle_id"])
        wa_rids.append(r["route_id"])
        wa_means.append(float(r["occ_mean"]))
        wa_maxs.append(float(r["occ_max"]))
        wa_counts.append(int(r["n_events"]))
        unique_routes[(r["route_id"], start)] = end

    rw_rids = [k[0] for k in unique_routes]
    rw_starts = [k[1] for k in unique_routes]
    rw_ends = list(unique_routes.values())

    with psycopg.connect(DATABASE_URL) as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO window_aggregates(window_start,vehicle_id,route_id,occ_mean,occ_max,n_events)
               SELECT * FROM unnest(%s::timestamptz[],%s::text[],%s::text[],
                                    %s::double precision[],%s::double precision[],%s::integer[])
               ON CONFLICT (vehicle_id,window_start) DO UPDATE SET
               occ_mean=EXCLUDED.occ_mean,occ_max=EXCLUDED.occ_max,n_events=EXCLUDED.n_events""",
            (wa_starts, wa_vids, wa_rids, wa_means, wa_maxs, wa_counts),
        )

        cur.execute(
            """INSERT INTO route_windows(window_start,route_id,occ_mean,occ_max,n_buses)
               SELECT w.win_start, w.rid, avg(o.occ_est_pct), max(o.occ_est_pct), count(DISTINCT o.vehicle_id)
               FROM unnest(%s::text[],%s::timestamptz[],%s::timestamptz[]) AS w(rid, win_start, win_end)
               JOIN occupancy_state o
                 ON o.route_id = w.rid AND o.event_ts >= w.win_start AND o.event_ts < w.win_end
               GROUP BY w.rid, w.win_start
               HAVING count(*) > 0
               ON CONFLICT (route_id,window_start) DO UPDATE SET
               occ_mean=EXCLUDED.occ_mean,occ_max=EXCLUDED.occ_max,n_buses=EXCLUDED.n_buses""",
            (rw_rids, rw_starts, rw_ends),
        )

        cur.execute(
            """SELECT DISTINCT ON (t.vid, t.cur_start)
                      t.vid, t.cur_start, w.window_start, w.occ_mean
               FROM unnest(%s::text[],%s::timestamptz[]) AS t(vid, cur_start)
               JOIN window_aggregates w
                 ON w.vehicle_id = t.vid AND w.window_start < t.cur_start
                    AND w.window_start >= t.cur_start - interval '15 minutes'
               ORDER BY t.vid, t.cur_start, w.window_start DESC""",
            (wa_vids, wa_starts),
        )
        prev_map = {(row[0], _dt(row[1])): (_dt(row[2]), float(row[3])) for row in cur.fetchall()}

        cur.execute(
            """SELECT rw.route_id, rw.window_start, rw.occ_mean
               FROM unnest(%s::text[],%s::timestamptz[]) AS t(rid, win_start)
               JOIN route_windows rw ON rw.route_id = t.rid AND rw.window_start = t.win_start""",
            (rw_rids, rw_starts),
        )
        route_mean_map = {(row[0], _dt(row[1])): float(row[2]) for row in cur.fetchall()}

        feature_list: list[dict[str, float]] = []
        deltas: list[float] = []
        for start, _, r in entries:
            prev = prev_map.get((r["vehicle_id"], start))
            consecutive = bool(prev and start - prev[0] == timedelta(seconds=WINDOW_SECONDS))
            delta = (float(r["occ_mean"]) - prev[1]) if consecutive else 0.0
            deltas.append(delta)
            route_mean = route_mean_map.get((r["route_id"], start), float(r["occ_mean"]))
            feature_list.append(make_features(
                float(r["occ_mean"]), float(r["occ_max"]), int(r["n_events"]),
                prev[1] if prev else float(r["occ_mean"]), route_mean, start,
            ))

        model, model_version = _load_model()
        if model is not None:
            matrix = [[f[name] for name in FEATURE_COLUMNS] for f in feature_list]
            preds_arr = model.predict(matrix)
            shaps_arr = model.predict(matrix, pred_contrib=True)
        else:
            preds_arr = None
            shaps_arr = None

        pred_made_at, pred_vids, pred_rids, pred_pcts, pred_versions, pred_contribs = [], [], [], [], [], []
        resolve_overcrowd: dict[str, datetime] = {}
        resolve_pred: dict[str, datetime] = {}
        alert_candidates: list[tuple[str, str, str, str, str, datetime, str, float | None, float | None, float]] = []

        for idx, (start, end, r) in enumerate(entries):
            occ_mean = float(r["occ_mean"])
            occ_max = float(r["occ_max"])
            vid = r["vehicle_id"]
            rid = r["route_id"]
            if preds_arr is not None:
                predicted = float(preds_arr[idx])
                shap = shaps_arr[idx]
                contributions = {name: float(shap[i]) for i, name in enumerate(FEATURE_COLUMNS)}
                contributions["bias"] = float(shap[-1])
                ver = model_version
            else:
                predicted = occ_mean + deltas[idx] * 5
                contributions = {"current_window_pct": occ_mean,
                                 "per_window_change_pct": deltas[idx], "horizon_minutes": 5}
                ver = "streaming-trend-v1"
            predicted = max(0.0, min(120.0, predicted))
            made_at = end
            target_at = made_at + timedelta(minutes=5)
            contributions["target_ts"] = target_at.isoformat()

            pred_made_at.append(made_at)
            pred_vids.append(vid)
            pred_rids.append(rid)
            pred_pcts.append(predicted)
            pred_versions.append(ver)
            pred_contribs.append(json.dumps(contributions))

            if occ_max < OCCUPANCY_THRESHOLD * 0.80:
                if vid not in resolve_overcrowd or made_at > resolve_overcrowd[vid]:
                    resolve_overcrowd[vid] = made_at
            if predicted < OCCUPANCY_THRESHOLD:
                if vid not in resolve_pred or made_at > resolve_pred[vid]:
                    resolve_pred[vid] = made_at

            prediction_event = {
                "schema_version": 1,
                "event_id": hashlib.sha256(f"{vid}|{made_at.isoformat()}|plus_5m".encode()).hexdigest(),
                "vehicle_id": vid, "route_id": rid,
                "made_at": made_at.isoformat(), "target_ts": target_at.isoformat(),
                "horizon_minutes": 5, "pred_pct": predicted, "model_version": ver,
                "contributions": contributions,
            }
            _safe_produce(_OUTPUT_PRODUCER, "predictions", key=vid, value=json.dumps(prediction_event).encode())

            if occ_max >= OCCUPANCY_THRESHOLD:
                event_id = hashlib.sha256(f"OVERCROWD|{vid}|{start.isoformat()}".encode()).hexdigest()
                alert_candidates.append((event_id, "OVERCROWD", "critical", vid, rid, made_at,
                                         json.dumps([start.isoformat()]), occ_max, None, OCCUPANCY_THRESHOLD))
            if predicted >= OCCUPANCY_THRESHOLD and occ_mean <= OCCUPANCY_THRESHOLD:
                event_id = hashlib.sha256(f"PREDICTED_OVERCROWD|{vid}|{start.isoformat()}".encode()).hexdigest()
                alert_candidates.append((event_id, "PREDICTED_OVERCROWD", "warning", vid, rid, made_at,
                                         json.dumps([start.isoformat()]), None, predicted, OCCUPANCY_THRESHOLD))

        cur.execute(
            """INSERT INTO predictions(made_at,vehicle_id,route_id,target,pred_pct,model_version,contributions)
               SELECT made_at,vid,rid,'plus_5m',pred_pct,ver,contribs
               FROM unnest(%s::timestamptz[],%s::text[],%s::text[],
                           %s::double precision[],%s::text[],%s::jsonb[])
                    AS t(made_at,vid,rid,pred_pct,ver,contribs)
               ON CONFLICT DO NOTHING""",
            (pred_made_at, pred_vids, pred_rids, pred_pcts, pred_versions, pred_contribs),
        )

        if resolve_overcrowd:
            cur.execute(
                """UPDATE alerts SET resolved_at=COALESCE(resolved_at, t.ts)
                   FROM unnest(%s::text[],%s::timestamptz[]) AS t(vid, ts)
                   WHERE alerts.vehicle_id=t.vid AND alerts.alert_type='OVERCROWD'
                     AND alerts.resolved_at IS NULL AND alerts.detected_at<=t.ts""",
                (list(resolve_overcrowd.keys()), list(resolve_overcrowd.values())),
            )
        if resolve_pred:
            cur.execute(
                """UPDATE alerts SET resolved_at=COALESCE(resolved_at, t.ts)
                   FROM unnest(%s::text[],%s::timestamptz[]) AS t(vid, ts)
                   WHERE alerts.vehicle_id=t.vid AND alerts.alert_type='PREDICTED_OVERCROWD'
                     AND alerts.resolved_at IS NULL AND alerts.detected_at<=t.ts""",
                (list(resolve_pred.keys()), list(resolve_pred.values())),
            )

        if alert_candidates:
            cur.execute(
                """INSERT INTO alerts(event_id,alert_type,severity,vehicle_id,route_id,detected_at,
                                      window_starts,occ_pct,pred_pct,threshold)
                   SELECT * FROM unnest(
                       %s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::timestamptz[],
                       %s::jsonb[],%s::double precision[],%s::double precision[],%s::double precision[]
                   )
                   ON CONFLICT DO NOTHING RETURNING event_id""",
                ([a[0] for a in alert_candidates], [a[1] for a in alert_candidates],
                 [a[2] for a in alert_candidates], [a[3] for a in alert_candidates],
                 [a[4] for a in alert_candidates], [a[5] for a in alert_candidates],
                 [a[6] for a in alert_candidates], [a[7] for a in alert_candidates],
                 [a[8] for a in alert_candidates], [a[9] for a in alert_candidates]),
            )
            inserted_ids = {row[0] for row in cur.fetchall()}
            for a in alert_candidates:
                if a[0] not in inserted_ids:
                    continue
                alert_event = {
                    "schema_version": 1, "event_id": a[0], "alert_type": a[1],
                    "severity": a[2], "vehicle_id": a[3], "route_id": a[4],
                    "detected_at": a[5].isoformat(), "window_starts": json.loads(a[6]),
                    "occ_pct": a[7], "pred_pct": a[8], "threshold": a[9],
                }
                _safe_produce(_OUTPUT_PRODUCER, "alerts", key=a[4], value=json.dumps(alert_event).encode())
    _OUTPUT_PRODUCER.flush(5)


def _load_model():
    global _LGBM_MODEL, _LGBM_MODEL_MTIME
    path = os.getenv("MODEL_PATH", str(Path(__file__).resolve().parents[5] / "models" / "occupancy_lgbm.txt"))
    try:
        mtime = os.path.getmtime(path)
    except OSError:
        return None, "streaming-trend-v1"
    if _LGBM_MODEL is None or _LGBM_MODEL_MTIME != mtime:
        import lightgbm as lgb
        _LGBM_MODEL = lgb.Booster(model_file=path)
        _LGBM_MODEL_MTIME = mtime
    return _LGBM_MODEL, f"lightgbm-{_LGBM_MODEL.current_iteration()}"


def main():
    spark = (SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[4]"))
             .appName("bus-pulse-occupancy-stream")
             .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "3"))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", "occupancy-state").option("startingOffsets", "latest")
           .option("failOnDataLoss", "false").load())
    parsed = raw.select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("e"))
    events = parsed.select("e.*").withColumn("event_ts", to_timestamp("event_ts"))
    valid = events.where(col("event_id").isNotNull() & col("vehicle_id").isNotNull()
                         & col("route_id").isNotNull() & col("event_ts").isNotNull())
    raw_query = (valid.writeStream.foreachBatch(write_raw).option("checkpointLocation", f"{CHECKPOINT}/raw")
                 .trigger(processingTime=os.getenv("TRIGGER_INTERVAL", "5 seconds")).start())
    windows = (valid.withWatermark("event_ts", f"{ALLOWED_LATENESS} seconds")
               .groupBy(window(col("event_ts"), f"{WINDOW_SECONDS} seconds"), "vehicle_id", "route_id")
               .agg(avg("occ_est_pct").alias("occ_mean"), spark_max("occ_est_pct").alias("occ_max"),
                    count("*").alias("n_events"))
               .select(col("window.start").alias("window_start"), col("window.end").alias("window_end"),
                       "vehicle_id", "route_id", "occ_mean", "occ_max", "n_events"))
    agg_query = (windows.writeStream.outputMode("append").foreachBatch(write_windows)
                 .option("checkpointLocation", f"{CHECKPOINT}/windows")
                 .trigger(processingTime=os.getenv("TRIGGER_INTERVAL", "5 seconds")).start())
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
