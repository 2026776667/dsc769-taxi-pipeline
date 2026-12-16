"""
DSC769 group project - PySpark batch pipeline
NYC Yellow Taxi -> next-hour pickup count per zone

Stages (each is a separate function so teammates can test or reuse them):
  1. read_trips / read_zones   explicit schemas, raw files unchanged
  2. flag_trips / clean_trips  validity rules (first failure wins) + exact-duplicate removal
  3. aggregate_hourly          GROUP BY zone, hour -> pickup_count, trip-mile/minute/fare sums
  4. build_panel               complete zone x hour grid, zone-attribute join,
                               true zero vs. no-source-coverage distinction
  5. add_features              ordered window per zone: lags, rolling means,
                               24h weighted averages, next-hour target
  6. select_examples           one row per prediction example -> saved model input

Entry points:
  run_full(spark, size)                  official run: writes cleaned trips, hourly table,
                                         model input and a quality report (untimed)
  run_timed(spark, size, config, run)    benchmark run: read -> prepare -> write model input,
                                         timed, nothing else inside the timing boundary
  save_plans(spark, size)                formatted physical plans for P1 and P2
  preflight(size)                        checks downloaded files match the expected schema

Command line (from the repo root):
  python src/pipeline.py --mode preflight --size S1
  python src/pipeline.py --mode full  --size S1
  python src/pipeline.py --mode timed --size S1 --config P2 --run r1
"""
import argparse
import contextlib
import io
import json
import os
import platform
import shutil
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from functools import reduce

from pyspark.sql.types import (DoubleType, FloatType, IntegerType, LongType,
                               StringType, StructField, StructType,
                               TimestampType)

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as C  # noqa: E402

PICKUP = "tpep_pickup_datetime"
DROPOFF = "tpep_dropoff_datetime"

# ---------------------------------------------------------------------------
# Explicit schemas
# TRIP_SCHEMA is the canonical schema every trip DataFrame has after ingest.
# Only these columns are read. TLC has changed some physical types between
# years (e.g. ID columns are int64 in some years and int32 in others), so
# each file is read with an explicit schema built from the ALLOWED_PHYSICAL
# types below and then cast to TRIP_SCHEMA. Anything else fails preflight.
# ---------------------------------------------------------------------------
TRIP_SCHEMA = StructType([
    StructField("VendorID", IntegerType(), True),
    StructField(PICKUP, TimestampType(), True),
    StructField(DROPOFF, TimestampType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("PULocationID", IntegerType(), True),
    StructField("DOLocationID", IntegerType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
])

ZONE_SCHEMA = StructType([
    StructField("LocationID", IntegerType(), True),
    StructField("Borough", StringType(), True),
    StructField("Zone", StringType(), True),
    StructField("service_zone", StringType(), True),
])

TRIP_COLUMNS = [f.name for f in TRIP_SCHEMA.fields]

# Physical (Arrow) types accepted in the raw files, per column kind.
_INT_OK = {"int32": IntegerType(), "int64": LongType()}
_NUM_OK = {"double": DoubleType(), "float": FloatType(), "int32": IntegerType(), "int64": LongType()}
ALLOWED_PHYSICAL = {
    "VendorID": _INT_OK, "PULocationID": _INT_OK, "DOLocationID": _INT_OK,
    "trip_distance": _NUM_OK, "fare_amount": _NUM_OK, "total_amount": _NUM_OK,
}
TIMESTAMP_COLS = [PICKUP, DROPOFF]

# Cleaning rules in the order they are applied.
CLEAN_RULES = [
    "missing_key_field",
    "pickup_outside_period",
    "invalid_pickup_zone",
    "invalid_duration",
    "invalid_distance",
    "negative_amount",
]

LAG_COLS = [f"pickups_t_minus_{k}" for k in C.TARGET_LAGS]
ROLL_COLS = [f"pickups_mean_{n}h" for n in C.ROLLING_WINDOWS]
COVER_COLS = [f"covered_hours_{n}h" for n in C.ROLLING_WINDOWS]

MODEL_INPUT_COLUMNS = (
    ["example_id", "PULocationID", "Borough", "service_zone",
     "forecast_origin_hour", "target_hour", "hour_index",
     "target_hour_of_day", "target_day_of_week", "target_is_weekend",
     "origin_hour_covered"]
    + LAG_COLS + ROLL_COLS + COVER_COLS
    + ["avg_trip_miles_24h", "avg_trip_minutes_24h", "avg_fare_24h",
       "target_pickup_count"]
)


# ===========================================================================
# Helpers: inputs, periods, Spark session, environment
# ===========================================================================
def period_bounds(months):
    """[start, end) covering whole calendar months, e.g. 2024-01..2024-03."""
    start = datetime.strptime(months[0] + "-01", "%Y-%m-%d")
    y, m = map(int, months[-1].split("-"))
    end = datetime(y + (m == 12), m % 12 + 1, 1)
    # months must be consecutive so every zone has an unbroken hourly history
    expected, cur = [], start
    while cur < end:
        expected.append(cur.strftime("%Y-%m"))
        cur = datetime(cur.year + (cur.month == 12), cur.month % 12 + 1, 1)
    if expected != list(months):
        raise ValueError(f"Months must be consecutive: got {months}")
    return start, end


def _ts(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def input_files(size):
    files = [C.RAW_DIR / f"yellow_tripdata_{m}.parquet" for m in C.SIZES[size]]
    zone = C.RAW_DIR / C.ZONE_FILE
    missing = [str(p) for p in files + [zone] if not p.exists()]
    if missing:
        raise FileNotFoundError("Run download_data.py first. Missing: " + ", ".join(missing))
    return [str(p) for p in files], str(zone)


def input_stats(size):
    """Raw input rows and bytes, read from parquet metadata (no Spark job)."""
    import pyarrow.parquet as pq
    files, zone = input_files(size)
    per_file = []
    for f in files:
        per_file.append({"file": Path(f).name,
                         "rows": pq.ParquetFile(f).metadata.num_rows,
                         "bytes": os.path.getsize(f)})
    return {
        "input_rows": sum(p["rows"] for p in per_file),   # throughput denominator
        "input_bytes": sum(p["bytes"] for p in per_file) + os.path.getsize(zone),
        "files": per_file,
        "zone_file_bytes": os.path.getsize(zone),
    }


def file_read_plan(path):
    """Explicit per-file read schema from the file's physical types.

    Returns (StructType to read with, list of nanosecond timestamp columns,
    dict column -> physical type, list of problems).
    """
    import pyarrow.parquet as pq
    arrow = pq.read_schema(path)
    fields, ns_cols, physical, problems = [], [], {}, []
    for col in TRIP_COLUMNS:
        if col not in arrow.names:
            problems.append(f"{Path(path).name}: column {col} missing")
            continue
        t = str(arrow.field(col).type)
        physical[col] = t
        if col in TIMESTAMP_COLS:
            if t.startswith("timestamp[us") or t.startswith("timestamp[ms"):
                fields.append(StructField(col, TimestampType(), True))
            elif t.startswith("timestamp[ns"):
                fields.append(StructField(col, LongType(), True))   # converted after reading
                ns_cols.append(col)
            else:
                problems.append(f"{Path(path).name}: {col} is {t}, expected a timestamp")
        elif t in ALLOWED_PHYSICAL[col]:
            fields.append(StructField(col, ALLOWED_PHYSICAL[col][t], True))
        else:
            problems.append(f"{Path(path).name}: {col} is {t}, allowed {sorted(ALLOWED_PHYSICAL[col])}")
    return StructType(fields), ns_cols, physical, problems


def preflight(size):
    """Check each raw file can be read into TRIP_SCHEMA; print the types found."""
    files, _ = input_files(size)
    problems = []
    for f in files:
        _, ns_cols, physical, probs = file_read_plan(f)
        problems += probs
        ids = ", ".join(f"{c}={physical.get(c)}" for c in ["VendorID", "PULocationID", PICKUP])
        print(f"  {Path(f).name}: {ids}" + (f"  (nanosecond timestamps: {ns_cols})" if ns_cols else ""))
    if problems:
        raise ValueError("Schema preflight failed - extend ALLOWED_PHYSICAL in pipeline.py:\n  "
                         + "\n  ".join(problems))
    print(f"Preflight OK for {size}: {len(files)} files can be read into TRIP_SCHEMA")


def get_spark(app_name="dsc769-taxi-pipeline"):
    builder = (SparkSession.builder.appName(app_name)
               .master("local[*]")
               .config("spark.driver.memory", C.DRIVER_MEMORY)
               .config("spark.ui.showConsoleProgress", "false"))
    for k, v in C.COMMON_SPARK_CONF.items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def apply_config(spark, config_name):
    """Set the shared settings and the P1/P2 factor (runtime SQL confs)."""
    for k, v in C.COMMON_SPARK_CONF.items():
        spark.conf.set(k, v)
    for k, v in C.PIPELINE_CONFIGS[config_name].items():
        spark.conf.set(k, v)


def environment_info(spark):
    import pyspark
    info = {
        "recorded_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "python": platform.python_version(),
        "pyspark": pyspark.__version__,
        "spark": spark.version,
        "java": spark.sparkContext._jvm.System.getProperty("java.version"),
        "os": platform.platform(),
        "cpu_count": os.cpu_count(),
        "driver_memory": spark.sparkContext.getConf().get("spark.driver.memory", "default"),
        "master": spark.sparkContext.master,
    }
    try:
        import pyarrow
        info["pyarrow"] = pyarrow.__version__
    except ImportError:
        pass
    try:
        with open("/proc/cpuinfo") as f:
            info["cpu_model"] = next(l.split(":", 1)[1].strip() for l in f if l.startswith("model name"))
        with open("/proc/meminfo") as f:
            kb = int(next(l.split()[1] for l in f if l.startswith("MemTotal")))
            info["mem_total_gb"] = round(kb / 1024 / 1024, 1)
    except (OSError, StopIteration):
        pass
    keys = list(C.COMMON_SPARK_CONF) + ["spark.sql.shuffle.partitions",
                                        "spark.sql.adaptive.coalescePartitions.enabled",
                                        "spark.sql.files.maxPartitionBytes"]
    info["spark_sql_conf"] = {k: spark.conf.get(k, None) for k in keys}
    return info


def explain_text(df, mode="formatted"):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode=mode)
    return buf.getvalue()


def _write_json(obj, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, default=str))
    return path


# ===========================================================================
# 1. Ingest
# ===========================================================================
def read_trips(spark, files):
    """Read each monthly file with its explicit schema, cast to TRIP_SCHEMA, union."""
    parts = []
    for f in files:
        schema, ns_cols, _, problems = file_read_plan(f)
        if problems:
            raise ValueError("; ".join(problems) + " - run preflight()")
        if ns_cols:
            # Spark cannot read TIMESTAMP(NANOS) directly; read as long, convert.
            spark.conf.set("spark.sql.legacy.parquet.nanosAsLong", "true")
        df = spark.read.schema(schema).parquet(f)
        for c in ns_cols:
            df = df.withColumn(c, F.expr(f"timestamp_micros(div(`{c}`, 1000))"))
        parts.append(df.select(*[F.col(fld.name).cast(fld.dataType).alias(fld.name)
                                 for fld in TRIP_SCHEMA.fields]))
    return reduce(lambda a, b: a.unionByName(b), parts)


def read_zones(spark, zone_path):
    return spark.read.csv(zone_path, header=True, schema=ZONE_SCHEMA)


def valid_zones(zones):
    """Zones that can be forecast entities (drops 264 Unknown / 265 Outside NYC)."""
    return zones.filter(F.col("LocationID").isNotNull()
                        & ~F.col("LocationID").isin(C.EXCLUDED_ZONE_IDS))


# ===========================================================================
# 2. Clean and validate
# ===========================================================================
def flag_trips(trips, zones_ok, start, end):
    """Add trip_minutes and fail_reason (null = passes every rule).

    Rules run in CLEAN_RULES order and each record gets only its first
    failure, so the per-rule counts in the quality report add up exactly.
    """
    zone_key = zones_ok.select(F.col("LocationID").alias("PULocationID"),
                               F.lit(True).alias("_zone_ok"))
    t = trips.join(zone_key, "PULocationID", "left")
    t = t.withColumn("trip_minutes",
                     (F.col(DROPOFF).cast("long") - F.col(PICKUP).cast("long")) / 60.0)
    start_ts = F.lit(_ts(start)).cast("timestamp")
    end_ts = F.lit(_ts(end)).cast("timestamp")
    dist, mins = F.col("trip_distance"), F.col("trip_minutes")
    reason = (
        F.when(F.col(PICKUP).isNull() | F.col(DROPOFF).isNull() | F.col("PULocationID").isNull(),
               "missing_key_field")
        .when((F.col(PICKUP) < start_ts) | (F.col(PICKUP) >= end_ts), "pickup_outside_period")
        .when(F.col("_zone_ok").isNull(), "invalid_pickup_zone")
        .when((mins <= C.MIN_TRIP_MINUTES) | (mins > C.MAX_TRIP_MINUTES), "invalid_duration")
        .when(dist.isNull() | (dist <= C.MIN_TRIP_MILES) | (dist > C.MAX_TRIP_MILES), "invalid_distance")
        .when((F.col("fare_amount") < 0) | (F.col("total_amount") < 0), "negative_amount")
    )
    return t.withColumn("fail_reason", reason).drop("_zone_ok")


def clean_trips(flagged):
    """Keep rows that pass all rules, then drop exact duplicate records.

    DEDUP_KEYS are all the columns read, so dropDuplicates is deterministic.
    """
    return (flagged.filter(F.col("fail_reason").isNull())
            .drop("fail_reason")
            .dropDuplicates(C.DEDUP_KEYS))


# ===========================================================================
# 3. Grouped aggregation
# ===========================================================================
def aggregate_hourly(clean):
    """One row per (zone, hour that had at least one cleaned pickup)."""
    return (clean.withColumn("pickup_hour", F.date_trunc("hour", F.col(PICKUP)))
            .groupBy("PULocationID", "pickup_hour")
            .agg(F.count(F.lit(1)).alias("pickup_count"),
                 F.sum("trip_distance").alias("sum_trip_miles"),
                 F.sum("trip_minutes").alias("sum_trip_minutes"),
                 F.sum("fare_amount").alias("sum_fare")))


def city_coverage(hourly):
    """City-wide cleaned pickups per hour; hours absent here had no source records."""
    return hourly.groupBy("pickup_hour").agg(F.sum("pickup_count").alias("city_pickups"))


# ===========================================================================
# 4. Complete zone x hour panel + zone-attribute join
# ===========================================================================
def hour_grid(spark, start, end):
    last = end - timedelta(hours=1)
    return spark.sql(
        f"SELECT explode(sequence(to_timestamp('{_ts(start)}'), "
        f"to_timestamp('{_ts(last)}'), interval 1 hour)) AS pickup_hour")


def build_panel(spark, hourly, zones_ok, start, end):
    """Every valid zone x every hour in the period.

    pickup_count = 0     -> the source covered that hour but the zone had no pickups
    pickup_count = null  -> the source had no records for that hour (unknown)
    """
    zone_attr = zones_ok.select(F.col("LocationID").alias("PULocationID"),
                                "Borough", "service_zone")
    panel = (zone_attr.select("PULocationID").crossJoin(hour_grid(spark, start, end))
             .join(hourly, ["PULocationID", "pickup_hour"], "left")
             .join(city_coverage(hourly), "pickup_hour", "left")
             .join(zone_attr, "PULocationID", "left"))
    covered = F.coalesce(F.col("city_pickups"), F.lit(0)) >= C.MIN_CITY_TRIPS_PER_HOUR
    panel = panel.withColumn("source_covered", covered)
    panel = panel.withColumn(
        "pickup_count",
        F.when(covered, F.coalesce(F.col("pickup_count"), F.lit(0))).otherwise(F.lit(None).cast("long")))
    for c in ["sum_trip_miles", "sum_trip_minutes", "sum_fare"]:
        panel = panel.withColumn(
            c, F.when(covered, F.coalesce(F.col(c), F.lit(0.0))).otherwise(F.lit(None).cast("double")))
    return panel.drop("city_pickups")


# ===========================================================================
# 5. Window features and target
# ===========================================================================
def add_features(panel):
    """Ordered window per zone. Row = forecast origin hour h; target = hour h+1.

    All predictors use rows <= h only (lags look backwards, rolling frames end
    at the current row). Only the target uses lead().
    """
    w = Window.partitionBy("PULocationID").orderBy("pickup_hour")
    cnt = F.col("pickup_count")
    df = (panel
          .withColumn("hour_index", F.row_number().over(w) - 1)
          .withColumn("target_hour", F.lead("pickup_hour", 1).over(w))
          .withColumn("target_pickup_count", F.lead(cnt, 1).over(w)))

    # pickups_t_minus_k = pickups k hours before the target hour = lag(k-1) from h
    for k in C.TARGET_LAGS:
        expr = cnt if k == 1 else F.lag(cnt, k - 1).over(w)
        df = df.withColumn(f"pickups_t_minus_{k}", expr)

    for n in C.ROLLING_WINDOWS:
        wr = w.rowsBetween(-(n - 1), Window.currentRow)
        df = (df.withColumn(f"pickups_mean_{n}h", F.avg(cnt).over(wr))     # ignores unknown hours
                .withColumn(f"covered_hours_{n}h", F.count(cnt).over(wr)))

    # trip-weighted 24h averages built from the hourly sums (multiple records)
    w24 = w.rowsBetween(-23, Window.currentRow)
    trips24 = F.sum(cnt).over(w24)
    for out_col, sum_col in [("avg_trip_miles_24h", "sum_trip_miles"),
                             ("avg_trip_minutes_24h", "sum_trip_minutes"),
                             ("avg_fare_24h", "sum_fare")]:
        df = df.withColumn(out_col, F.when(trips24 > 0, F.sum(sum_col).over(w24) / trips24))

    dow = F.dayofweek("target_hour")            # 1 = Sunday ... 7 = Saturday
    return (df.withColumn("target_hour_of_day", F.hour("target_hour"))
              .withColumn("target_day_of_week", dow)
              .withColumn("target_is_weekend", dow.isin(1, 7).cast("int")))


# ===========================================================================
# 6. Prediction examples
# ===========================================================================
def select_examples(features):
    """Keep rows with a full lag history inside the period and a known target."""
    return (features
            .filter((F.col("hour_index") >= C.MIN_HISTORY_HOURS - 1)
                    & F.col("target_pickup_count").isNotNull())
            .withColumnRenamed("pickup_hour", "forecast_origin_hour")
            .withColumnRenamed("source_covered", "origin_hour_covered")
            .withColumn("example_id",
                        F.concat_ws("_", F.col("PULocationID").cast("string"),
                                    F.date_format("forecast_origin_hour", "yyyyMMddHH")))
            .select(*MODEL_INPUT_COLUMNS))


def build_model_input(spark, size):
    """Whole pipeline as lazy DataFrames. Returns every stage for checks/reuse."""
    files, zone_path = input_files(size)
    start, end = period_bounds(C.SIZES[size])
    trips = read_trips(spark, files)
    zones = read_zones(spark, zone_path)
    zones_ok = valid_zones(zones)
    flagged = flag_trips(trips, zones_ok, start, end)
    clean = clean_trips(flagged)
    hourly = aggregate_hourly(clean)
    panel = build_panel(spark, hourly, zones_ok, start, end)
    features = add_features(panel)
    model_input = select_examples(features)
    return {"trips": trips, "zones": zones, "zones_ok": zones_ok, "flagged": flagged,
            "clean": clean, "hourly": hourly, "panel": panel, "features": features,
            "model_input": model_input, "start": start, "end": end}


# ===========================================================================
# Runs
# ===========================================================================
def _stage_evidence(sc, group):
    """Completed stages of this run with their task counts (shuffle partitions show here)."""
    out = []
    try:
        tracker = sc.statusTracker()
        for job_id in sorted(tracker.getJobIdsForGroup(group)):
            job = tracker.getJobInfo(job_id)
            if job is None:
                continue
            for sid in job.stageIds:
                st = tracker.getStageInfo(sid)
                if st is not None:
                    out.append({"job": job_id, "stage": sid, "name": st.name,
                                "tasks": st.numTasks, "completed": st.numCompletedTasks,
                                "failed": st.numFailedTasks})
    except Exception as e:  # evidence is best-effort, never breaks a run
        out.append({"error": repr(e)})
    return out


def run_timed(spark, size, config_name, run_label, out_root=None, log=True):
    """One measured run.

    Timing boundary: starts just before the source files are read, ends when
    the full model input table has been written. Excluded: download, Spark
    startup, input statistics, output row count, correctness checks, modelling.
    Spark-persisted data is cleared and a fresh output folder is used.
    """
    apply_config(spark, config_name)
    spark.catalog.clearCache()
    out = Path(out_root or C.OUT_DIR / "runs") / size / config_name / run_label / "model_input"
    if out.exists():
        shutil.rmtree(out)
    stats = input_stats(size)
    sc = spark.sparkContext
    group = f"{size}-{config_name}-{run_label}-{int(time.time())}"
    sc.setJobGroup(group, f"timed run {size} {config_name} {run_label}")

    t0 = time.perf_counter()
    dfs = build_model_input(spark, size)
    dfs["model_input"].write.mode("overwrite").parquet(str(out))
    elapsed = time.perf_counter() - t0

    stages = _stage_evidence(sc, group)
    sc.setLocalProperty("spark.jobGroup.id", None)
    output_rows = spark.read.parquet(str(out)).count()      # outside timing
    rec = {
        "size": size, "config": config_name, "run": run_label,
        "finished_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "elapsed_s": round(elapsed, 3),
        "input_rows": stats["input_rows"], "input_bytes": stats["input_bytes"],
        "throughput_rows_per_s": round(stats["input_rows"] / elapsed, 1),
        "output_rows": output_rows, "output_path": str(out),
        "spark_conf": {k: spark.conf.get(k) for k in
                       list(C.COMMON_SPARK_CONF) + list(C.PIPELINE_CONFIGS[config_name])},
        "stages": stages,
    }
    if log:
        _write_json(rec, C.OUT_DIR / "logs" / "timed_runs" / f"{size}_{config_name}_{run_label}.json")
    print(f"[{size} {config_name} {run_label}] {elapsed:.2f} s, "
          f"{rec['throughput_rows_per_s']:,.0f} rows/s, {output_rows:,} examples")
    return rec


def quality_report(dfs, size):
    """Untimed data-quality evidence for the report (Section 3 and 4)."""
    zones, trips, flagged = dfs["zones"], dfs["trips"], dfs["flagged"]
    clean, hourly, panel, mi = dfs["clean"], dfs["hourly"], dfs["panel"], dfs["model_input"]
    start, end = dfs["start"], dfs["end"]
    q = {"size": size, "months": C.SIZES[size],
         "period_start": _ts(start), "period_end_exclusive": _ts(end),
         "input": input_stats(size)}

    # --- cleaning effects (sequential rules, first failure wins) ---
    raw_rows = trips.count()
    by_reason = {r["fail_reason"]: r["count"]
                 for r in flagged.groupBy("fail_reason").count().collect()}
    passed = by_reason.get(None, 0)
    clean_rows = clean.count()
    q["cleaning"] = {
        "raw_rows_read": raw_rows,
        "excluded_by_rule": [{"rule": r, "rows": by_reason.get(r, 0),
                              "pct_of_raw": round(100 * by_reason.get(r, 0) / raw_rows, 4)}
                             for r in CLEAN_RULES],
        "rows_passing_rules": passed,
        "exact_duplicates_removed": passed - clean_rows,
        "clean_rows": clean_rows,
        "thresholds": {"trip_minutes": [C.MIN_TRIP_MINUTES, C.MAX_TRIP_MINUTES],
                       "trip_miles": [C.MIN_TRIP_MILES, C.MAX_TRIP_MILES],
                       "excluded_zone_ids": C.EXCLUDED_ZONE_IDS},
    }

    # --- join key checks ---
    n_zone_rows = zones.count()
    n_zone_ids = zones.select("LocationID").distinct().count()
    unmatched = (trips.join(zones.select(F.col("LocationID").alias("PULocationID")),
                            "PULocationID", "left_anti")
                 .groupBy("PULocationID").count().collect())
    q["zone_lookup"] = {
        "rows": n_zone_rows, "distinct_LocationID": n_zone_ids,
        "key_unique": n_zone_rows == n_zone_ids,
        "valid_forecast_zones": dfs["zones_ok"].count(),
        "raw_trips_with_PULocationID_not_in_lookup": {str(r["PULocationID"]): r["count"] for r in unmatched},
    }

    # --- aggregation / panel checks ---
    n_hours = int((end - start).total_seconds() // 3600)
    n_zones = q["zone_lookup"]["valid_forecast_zones"]
    panel_rows = panel.count()
    pstats = panel.agg(
        F.sum(F.when(F.col("pickup_count") == 0, 1).otherwise(0)).alias("true_zero_rows"),
        F.sum(F.when(F.col("pickup_count").isNull(), 1).otherwise(0)).alias("unknown_rows"),
        F.sum("pickup_count").alias("pickups_in_panel")).first()
    uncovered = [r["pickup_hour"] for r in
                 panel.filter(~F.col("source_covered")).select("pickup_hour")
                 .distinct().orderBy("pickup_hour").collect()]
    q["aggregation"] = {
        "hourly_zone_rows_with_pickups": hourly.count(),
        "panel_rows": panel_rows,
        "expected_rows_zones_x_hours": n_zones * n_hours,
        "no_row_multiplication": panel_rows == n_zones * n_hours,
        "pickups_in_panel_equals_clean_rows": pstats["pickups_in_panel"] == clean_rows,
        "true_zero_zone_hours": pstats["true_zero_rows"],
        "unknown_zone_hours": pstats["unknown_rows"],
        "hours_without_source_coverage": [_ts(h) for h in uncovered],
    }

    # --- model input ---
    mi_rows = mi.count()
    tstats = mi.agg(
        F.countDistinct("example_id").alias("distinct_ids"),
        F.min("forecast_origin_hour").alias("first_origin"),
        F.max("forecast_origin_hour").alias("last_origin"),
        F.min("target_pickup_count").alias("min"),
        F.expr("percentile_approx(target_pickup_count, array(0.25, 0.5, 0.75, 0.9, 0.99))").alias("q"),
        F.max("target_pickup_count").alias("max"),
        F.avg("target_pickup_count").alias("mean"),
        F.avg((F.col("target_pickup_count") == 0).cast("double")).alias("share_zero")).first()
    missing = mi.agg(*[F.sum(F.col(c).isNull().cast("long")).alias(c)
                       for c in MODEL_INPUT_COLUMNS]).first().asDict()
    q["model_input"] = {
        "rows": mi_rows,
        "example_id_unique": tstats["distinct_ids"] == mi_rows,
        "zones": n_zones,
        "forecast_origin_range": [_ts(tstats["first_origin"]), _ts(tstats["last_origin"])],
        "target_distribution": {"min": tstats["min"],
                                "p25_p50_p75_p90_p99": tstats["q"],
                                "max": tstats["max"], "mean": round(tstats["mean"], 3),
                                "share_zero": round(tstats["share_zero"], 4)},
        "null_counts": {k: v for k, v in missing.items() if v},
        "dropped_panel_rows": {
            "before_full_lag_history": n_zones * min(C.MIN_HISTORY_HOURS - 1, n_hours),
            "other_(last_hour_or_unknown_target)": panel_rows - mi_rows
            - n_zones * min(C.MIN_HISTORY_HOURS - 1, n_hours)},
    }
    return q


def run_full(spark, size, config_name=None, save_cleaned=True):
    """Official (untimed) run: write all saved outputs and the quality report."""
    config_name = config_name or C.REFERENCE_CONFIG
    apply_config(spark, config_name)
    spark.catalog.clearCache()
    final = C.OUT_DIR / "final" / size
    dfs = build_model_input(spark, size)
    if save_cleaned:
        dfs["clean"].write.mode("overwrite").parquet(str(final / "cleaned_trips"))
        dfs["hourly"].write.mode("overwrite").parquet(str(final / "hourly_zone_pickups"))
    mi_path = final / config_name / "model_input"
    dfs["model_input"].write.mode("overwrite").parquet(str(mi_path))
    q = quality_report(dfs, size)
    q["config"] = config_name
    q["outputs"] = {"model_input": str(mi_path),
                    "cleaned_trips": str(final / "cleaned_trips") if save_cleaned else None,
                    "hourly_zone_pickups": str(final / "hourly_zone_pickups") if save_cleaned else None}
    p = _write_json(q, C.OUT_DIR / "logs" / f"quality_{size}.json")
    print(f"Full run {size} ({config_name}) done: {q['model_input']['rows']:,} examples. "
          f"Quality report: {p}")
    return q


def save_plans(spark, size):
    """Formatted physical plans for every config (execution-plan evidence)."""
    paths = {}
    for name in C.PIPELINE_CONFIGS:
        apply_config(spark, name)
        plan = explain_text(build_model_input(spark, size)["model_input"])
        p = C.OUT_DIR / "logs" / "plans" / f"plan_{size}_{name}.txt"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(plan)
        paths[name] = str(p)
        n = plan.count("Exchange hashpartitioning")
        print(f"{name}: plan saved to {p} ({n} hash-partition exchanges)")
    return paths


# ===========================================================================
# CLI
# ===========================================================================
def main():
    ap = argparse.ArgumentParser(description="DSC769 NYC taxi PySpark pipeline")
    ap.add_argument("--mode", choices=["preflight", "env", "full", "timed", "plans"], required=True)
    ap.add_argument("--size", choices=list(C.SIZES), default="S1")
    ap.add_argument("--config", choices=list(C.PIPELINE_CONFIGS), default=C.REFERENCE_CONFIG)
    ap.add_argument("--run", default="r1", help="run label for timed mode, e.g. warmup, r1, r2, r3")
    args = ap.parse_args()

    if args.mode == "preflight":
        preflight(args.size)
        return
    spark = get_spark()
    try:
        if args.mode == "env":
            info = environment_info(spark)
            _write_json(info, C.OUT_DIR / "logs" / "environment.json")
            print(json.dumps(info, indent=2))
        elif args.mode == "full":
            run_full(spark, args.size, args.config)
        elif args.mode == "timed":
            run_timed(spark, args.size, args.config, args.run)
        elif args.mode == "plans":
            save_plans(spark, args.size)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
