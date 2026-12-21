"""
DSC769 group project - correctness checks (all UNTIMED, run outside the benchmark)

  unit_checks(spark)                 small invented records with hand-worked expected values,
                                     run through the real pipeline functions
  feature_trace_check(spark, size)   every lag feature and target in the saved model input
                                     re-derived independently from the hourly table
  rerun_check(spark, size)           same inputs run twice into the same folder: identical,
                                     nothing appended or duplicated
  compare_outputs(spark, a, b)       full-output equivalence of two model-input tables
                                     (keys, multiplicities, targets, every feature value)
  split_check(split_df)              train / validation / test overlap and time-order check
                                     (for the modelling member's split table)

Every function returns a dict (or a list of dicts) and the notebook saves them as
JSON/CSV under outputs/logs/checks/ for the report.
"""
import json
import shutil
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, FloatType

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as C  # noqa: E402
import pipeline as P  # noqa: E402

CHECK_DIR = C.OUT_DIR / "logs" / "checks"


def save(obj, name):
    CHECK_DIR.mkdir(parents=True, exist_ok=True)
    path = CHECK_DIR / name
    path.write_text(json.dumps(obj, indent=2, default=str))
    return path


def _row(group, check, expected, actual, tol=1e-9):
    if isinstance(expected, float) and actual is not None:
        ok = abs(expected - actual) <= tol
    else:
        ok = expected == actual
    return {"group": group, "check": check, "expected": expected, "actual": actual, "pass": bool(ok)}


# ===========================================================================
# 1. Hand-checked examples on invented records
# ===========================================================================
TOY_START = datetime(2023, 1, 1, 0, 0)
TOY_END = datetime(2023, 1, 1, 4, 0)       # 4 hours: 00, 01, 02, 03

# (id, VendorID, pickup, dropoff, trip_distance, PULocationID, DOLocationID, fare, total)
TOY_TRIPS = [
    ("A",  1, "2023-01-01 00:05:00", "2023-01-01 00:15:00", 2.0, 1, 2, 10.0, 12.0),
    ("B",  1, "2023-01-01 00:20:00", "2023-01-01 00:40:00", 4.0, 1, 2, 20.0, 24.0),
    ("B2", 1, "2023-01-01 00:20:00", "2023-01-01 00:40:00", 4.0, 1, 2, 20.0, 24.0),  # exact duplicate of B
    ("C",  2, "2023-01-01 01:10:00", "2023-01-01 01:16:00", 1.0, 1, 2,  8.0,  9.0),
    ("D",  2, "2023-01-01 01:20:00", "2023-01-01 01:25:00", 0.0, 1, 2,  5.0,  6.0),  # distance 0
    ("E",  2, "2023-01-01 01:30:00", "2023-01-01 01:40:00", 1.5, 1, 2, -7.0, -8.0),  # negative fare
    ("F",  2, "2023-01-01 01:35:00", "2023-01-01 08:00:00", 3.0, 1, 2, 30.0, 33.0),  # > 6 hours
    ("G",  1, "2023-01-01 01:40:00", "2023-01-01 01:50:00", 2.0, 264, 2, 9.0, 10.0),  # unknown zone
    ("H",  1, "2022-12-31 23:50:00", "2023-01-01 00:05:00", 2.0, 1, 2, 9.0, 10.0),   # before period
    ("I",  1, None,                  "2023-01-01 01:55:00", 2.0, 1, 2, 9.0, 10.0),   # missing pickup
    ("J",  1, "2023-01-01 01:45:00", "2023-01-01 01:55:00", 3.0, 2, 1, 12.0, 14.0),
    # hour 02: no records anywhere -> no source coverage
    ("K",  1, "2023-01-01 03:05:00", "2023-01-01 03:20:00", 2.5, 1, 2, 11.0, 13.0),
    ("L",  2, "2023-01-01 03:30:00", "2023-01-01 03:45:00", 3.5, 1, 2, 15.0, 17.0),
]
TOY_ZONES = [(1, "Manhattan", "Zone One", "Yellow Zone"),
             (2, "Queens", "Zone Two", "Boro Zone"),
             (264, "Unknown", "NV", "N/A")]


def toy_frames(spark):
    rows = [r[1:] for r in TOY_TRIPS]
    raw = spark.createDataFrame(rows, "VendorID int, pu string, do string, trip_distance double, "
                                      "PULocationID int, DOLocationID int, fare_amount double, "
                                      "total_amount double")
    trips = raw.select(
        "VendorID",
        F.to_timestamp("pu").alias(P.PICKUP),
        F.to_timestamp("do").alias(P.DROPOFF),
        "trip_distance", "PULocationID", "DOLocationID", "fare_amount", "total_amount")
    trips = trips.select(*[F.col(f.name).cast(f.dataType) for f in P.TRIP_SCHEMA.fields])
    zones = spark.createDataFrame(TOY_ZONES, P.ZONE_SCHEMA)
    return trips, zones


def unit_checks(spark):
    """Run the real stage functions on the toy data and compare with hand-worked values."""
    P.apply_config(spark, C.REFERENCE_CONFIG)
    trips, zones = toy_frames(spark)
    zones_ok = P.valid_zones(zones)
    flagged = P.flag_trips(trips, zones_ok, TOY_START, TOY_END)
    clean = P.clean_trips(flagged)
    hourly = P.aggregate_hourly(clean)
    panel = P.build_panel(spark, hourly, zones_ok, TOY_START, TOY_END)
    feats = P.add_features(panel)
    out = []

    # --- cleaning: each invented defect is caught by the intended rule ---
    reasons = {r["fail_reason"]: r["count"] for r in flagged.groupBy("fail_reason").count().collect()}
    expected_reasons = {"missing_key_field": 1, "pickup_outside_period": 1, "invalid_pickup_zone": 1,
                        "invalid_duration": 1, "invalid_distance": 1, "negative_amount": 1}
    for rule, n in expected_reasons.items():
        out.append(_row("cleaning", f"rows excluded by {rule}", n, reasons.get(rule, 0)))
    out.append(_row("cleaning", "rows passing all rules (A,B,B2,C,J,K,L)", 7, reasons.get(None, 0)))
    out.append(_row("cleaning", "rows after removing exact duplicate B2", 6, clean.count()))

    # --- aggregation ---
    h = {(r["PULocationID"], r["pickup_hour"].hour): r for r in hourly.collect()}
    out.append(_row("aggregation", "zone-hours with pickups", 4, len(h)))
    out.append(_row("aggregation", "zone 1 hour 00 pickup_count (A,B)", 2, h[(1, 0)]["pickup_count"]))
    out.append(_row("aggregation", "zone 1 hour 00 sum_trip_miles (2.0+4.0)", 6.0, h[(1, 0)]["sum_trip_miles"]))
    out.append(_row("aggregation", "zone 1 hour 00 sum_trip_minutes (10+20)", 30.0, h[(1, 0)]["sum_trip_minutes"]))
    out.append(_row("aggregation", "zone 1 hour 00 sum_fare (10+20)", 30.0, h[(1, 0)]["sum_fare"]))
    out.append(_row("aggregation", "zone 1 hour 01 pickup_count (C only)", 1, h[(1, 1)]["pickup_count"]))
    out.append(_row("aggregation", "zone 2 hour 01 pickup_count (J)", 1, h[(2, 1)]["pickup_count"]))
    out.append(_row("aggregation", "zone 1 hour 03 pickup_count (K,L)", 2, h[(1, 3)]["pickup_count"]))

    # --- join / panel: complete grid, true zero vs unknown ---
    pn = {(r["PULocationID"], r["pickup_hour"].hour): r for r in panel.collect()}
    out.append(_row("join", "panel rows = 2 valid zones x 4 hours", 8, len(pn)))
    out.append(_row("join", "zone 264 excluded from panel", False, any(k[0] == 264 for k in pn)))
    out.append(_row("join", "zone 2 hour 00 = 0 (covered, no pickups)", 0, pn[(2, 0)]["pickup_count"]))
    out.append(_row("join", "zone 1 hour 02 = null (no source records)", None, pn[(1, 2)]["pickup_count"]))
    out.append(_row("join", "hour 02 marked not covered", False, pn[(1, 2)]["source_covered"]))
    out.append(_row("join", "zone 2 Borough from lookup", "Queens", pn[(2, 0)]["Borough"]))

    # --- window: lags, rolling means, weighted averages, target ---
    ft = {(r["PULocationID"], r["pickup_hour"].hour): r for r in feats.collect()}
    out.append(_row("window", "zone 1 h=00 target = count at 01", 1, ft[(1, 0)]["target_pickup_count"]))
    out.append(_row("window", "zone 1 h=01 target = null (hour 02 unknown)", None, ft[(1, 1)]["target_pickup_count"]))
    out.append(_row("window", "zone 1 h=03 target = null (last hour)", None, ft[(1, 3)]["target_pickup_count"]))
    out.append(_row("window", "zone 1 h=01 pickups_t_minus_1 = count at 01", 1, ft[(1, 1)]["pickups_t_minus_1"]))
    out.append(_row("window", "zone 1 h=01 pickups_t_minus_2 = count at 00", 2, ft[(1, 1)]["pickups_t_minus_2"]))
    out.append(_row("window", "zone 1 h=01 pickups_t_minus_3 = null (before start)", None, ft[(1, 1)]["pickups_t_minus_3"]))
    out.append(_row("window", "zone 1 h=03 pickups_t_minus_2 = null (hour 02 unknown)", None, ft[(1, 3)]["pickups_t_minus_2"]))
    out.append(_row("window", "zone 1 h=03 pickups_mean_3h = mean(1, 2), unknown skipped", 1.5, ft[(1, 3)]["pickups_mean_3h"]))
    out.append(_row("window", "zone 1 h=03 covered_hours_3h", 2, ft[(1, 3)]["covered_hours_3h"]))
    out.append(_row("window", "zone 2 h=03 pickups_mean_3h = mean(1, 0)", 0.5, ft[(2, 3)]["pickups_mean_3h"]))
    out.append(_row("window", "zone 1 h=01 avg_trip_miles_24h = (6+1)/3", 7.0 / 3, ft[(1, 1)]["avg_trip_miles_24h"]))
    out.append(_row("window", "zone 1 h=01 avg_fare_24h = (30+8)/3", 38.0 / 3, ft[(1, 1)]["avg_fare_24h"]))
    out.append(_row("window", "zone 2 h=00 avg_trip_miles_24h = null (no trips yet)", None, ft[(2, 0)]["avg_trip_miles_24h"]))
    out.append(_row("window", "zone 2 h=00 hour_index", 0, ft[(2, 0)]["hour_index"]))
    out.append(_row("window", "target 2023-01-01 01:00 is a Sunday (dayofweek 1)", 1, ft[(1, 0)]["target_day_of_week"]))
    return out


# ===========================================================================
# 2. Full-output equivalence
# ===========================================================================
def compare_outputs(spark, path_a, path_b, key="example_id", rtol=1e-9, atol=1e-9):
    """Compare two model-input tables row by row and value by value.

    Integer, string, timestamp and boolean columns must match exactly (null = null).
    Floating-point columns may differ by at most atol + rtol * max(|a|, |b|), because
    sums over a different number of partitions can round differently.
    """
    a, b = spark.read.parquet(str(path_a)), spark.read.parquet(str(path_b))
    res = {"a": str(path_a), "b": str(path_b), "key": key, "rtol": rtol, "atol": atol}
    sa = {f.name: f.dataType.simpleString() for f in a.schema.fields}
    sb = {f.name: f.dataType.simpleString() for f in b.schema.fields}
    res["same_schema"] = sa == sb
    res["rows_a"], res["rows_b"] = a.count(), b.count()
    res["duplicate_keys_a"] = a.groupBy(key).count().filter("count > 1").count()
    res["duplicate_keys_b"] = b.groupBy(key).count().filter("count > 1").count()
    res["keys_only_in_a"] = a.join(b.select(key), key, "left_anti").count()
    res["keys_only_in_b"] = b.join(a.select(key), key, "left_anti").count()

    cols = [c for c in a.columns if c != key and c in sb]
    float_cols = {f.name for f in a.schema.fields if isinstance(f.dataType, (DoubleType, FloatType))}
    j = a.select(key, *[F.col(c).alias(f"a__{c}") for c in cols]).join(
        b.select(key, *[F.col(c).alias(f"b__{c}") for c in cols]), key, "inner")
    exprs = []
    for c in cols:
        x, y = F.col(f"a__{c}"), F.col(f"b__{c}")
        if c in float_cols:
            tol = F.lit(atol) + F.lit(rtol) * F.greatest(F.abs(x), F.abs(y))
            bad = (F.when(x.isNull() & y.isNull(), False)
                   .when(x.isNull() | y.isNull(), True)
                   .otherwise(F.abs(x - y) > tol))
        else:
            bad = ~x.eqNullSafe(y)
        exprs.append(F.sum(bad.cast("long")).alias(c))
    mism = j.agg(*exprs).first().asDict() if exprs else {}
    res["mismatches_by_column"] = {k: int(v or 0) for k, v in mism.items()}
    res["float_columns_with_tolerance"] = sorted(float_cols & set(cols))
    res["equivalent"] = (res["same_schema"] and res["rows_a"] == res["rows_b"]
                         and res["duplicate_keys_a"] == 0 and res["duplicate_keys_b"] == 0
                         and res["keys_only_in_a"] == 0 and res["keys_only_in_b"] == 0
                         and all(v == 0 for v in res["mismatches_by_column"].values()))
    return res


# ===========================================================================
# 3. Rerun check
# ===========================================================================
def rerun_check(spark, size, config_name=None):
    """Run the same pipeline twice into the same folder and compare."""
    config_name = config_name or C.REFERENCE_CONFIG
    base = C.OUT_DIR / "checks" / "rerun" / size
    target, first_copy = base / "model_input", base / "model_input_first_run"
    for p in (target, first_copy):
        if p.exists():
            shutil.rmtree(p)
    P.apply_config(spark, config_name)
    rows = []
    for i in (1, 2):
        spark.catalog.clearCache()
        P.build_model_input(spark, size)["model_input"].write.mode("overwrite").parquet(str(target))
        rows.append(spark.read.parquet(str(target)).count())
        if i == 1:
            shutil.copytree(target, first_copy)
    cmp = compare_outputs(spark, first_copy, target)
    return {"size": size, "config": config_name, "rows_run1": rows[0], "rows_run2": rows[1],
            "not_appended": rows[0] == rows[1], "identical": cmp["equivalent"], "comparison": cmp}


# ===========================================================================
# 4. Feature trace: re-derive every lag and target from the hourly table
# ===========================================================================
def feature_trace_check(spark, size, model_input_path=None, hourly_path=None):
    """Independent re-derivation of pickups_t_minus_k and the target for EVERY example.

    Expected value at (zone, hour): null if the hour had no source records city-wide,
    else the hourly table's count (0 when the zone has no row for that hour).
    """
    final = C.OUT_DIR / "final" / size
    mi = spark.read.parquet(str(model_input_path or final / C.REFERENCE_CONFIG / "model_input"))
    hourly = spark.read.parquet(str(hourly_path or final / "hourly_zone_pickups"))
    covered = (hourly.groupBy("pickup_hour").agg(F.sum("pickup_count").alias("city"))
               .filter(F.col("city") >= C.MIN_CITY_TRIPS_PER_HOUR)
               .select(F.col("pickup_hour").alias("h"), F.lit(True).alias("covered")))
    hc = hourly.select(F.col("PULocationID"), F.col("pickup_hour").alias("h"),
                       F.col("pickup_count").alias("cnt"))

    checks = [(f"pickups_t_minus_{k}", k) for k in C.TARGET_LAGS] + [("target_pickup_count", 0)]
    out = {"size": size, "examples_checked": mi.count(), "mismatches": {}}
    for col, k in checks:
        e = (mi.select("example_id", "PULocationID", F.col(col).alias("feature"),
                       (F.col("target_hour") - F.expr(f"INTERVAL {k} HOURS")).alias("h"))
             .join(covered, "h", "left")
             .join(hc, ["PULocationID", "h"], "left")
             .withColumn("expected", F.when(F.col("covered"), F.coalesce("cnt", F.lit(0)))))
        out["mismatches"][col] = e.filter(~F.col("feature").eqNullSafe(F.col("expected"))).count()
    # one worked example for the report
    ex = mi.filter(F.col("target_pickup_count") > 0).orderBy("PULocationID", "forecast_origin_hour").first()
    out["worked_example"] = {c: ex[c] for c in ["example_id", "PULocationID", "forecast_origin_hour",
                                                 "target_hour"] + P.LAG_COLS + ["target_pickup_count"]}
    out["all_match"] = all(v == 0 for v in out["mismatches"].values())
    return out


# ===========================================================================
# 5. Split check (for the modelling member)
# ===========================================================================
def split_check(split_df, key="example_id", split_col="split", time_col="target_hour",
                origin_col="forecast_origin_hour", order=("train", "validation", "test")):
    """split_df: one row per example with key, split name, origin and target hour.

    Checks: every example in exactly one split; chronological order; no target hour of
    an earlier split falls after the first forecast origin of the next split.
    """
    res = {"rows": split_df.count(),
           "distinct_examples": split_df.select(key).distinct().count()}
    res["each_example_in_one_split"] = (
        split_df.groupBy(key).agg(F.countDistinct(split_col).alias("n")).filter("n > 1").count() == 0
        and res["rows"] == res["distinct_examples"])
    ranges = {r[split_col]: r for r in split_df.groupBy(split_col).agg(
        F.count(F.lit(1)).alias("rows"), F.min(origin_col).alias("first_origin"),
        F.max(origin_col).alias("last_origin"), F.max(time_col).alias("last_target")).collect()}
    res["splits"] = {s: {"rows": r["rows"], "first_origin": r["first_origin"],
                         "last_origin": r["last_origin"], "last_target": r["last_target"]}
                     for s, r in ranges.items()}
    ok = True
    for earlier, later in zip(order, order[1:]):
        if earlier in ranges and later in ranges:
            # the earlier split's last target hour must not be later than the next split's first origin
            ok = ok and ranges[earlier]["last_target"] <= ranges[later]["first_origin"]
    res["chronological_no_target_overlap"] = ok
    res["pass"] = res["each_example_in_one_split"] and ok
    return res
