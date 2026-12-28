"""
DSC769 group project - data profile (member A, untimed)

Describes the raw and prepared data for report Section 3 (Dataset):
  raw_profile(spark, size)      per monthly file: rows, bytes, date range, rows outside
                                the file's month, nulls per column, value percentiles
  prepared_profile(spark, size) cleaned trips per month, zone-hour count distribution,
                                busiest zones, trips per borough
  charts                        daily pickups, hour-of-day profile (weekday vs weekend),
                                zone-hour count distribution, busiest zones
Outputs go to outputs/logs/profile/.
"""
import json
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as C  # noqa: E402
import pipeline as P  # noqa: E402

PROFILE_DIR = C.OUT_DIR / "logs" / "profile"
BLUE, ORANGE = "#257de0", "#f47230"          # validated default categorical slots 1 and 2
INK, INK_2, GRID = "#1f1f1f", "#5c5c5c", "#e6e6e6"


def _save_json(obj, name):
    PROFILE_DIR.mkdir(parents=True, exist_ok=True)
    p = PROFILE_DIR / name
    p.write_text(json.dumps(obj, indent=2, default=str))
    return p


def _save_csv(df, name):
    PROFILE_DIR.mkdir(parents=True, exist_ok=True)
    df.to_csv(PROFILE_DIR / name, index=False)


# ===========================================================================
# Raw files
# ===========================================================================
def raw_profile(spark, size="S2"):
    """One row per monthly file, computed on the raw records (before cleaning)."""
    import pandas as pd
    files, _ = P.input_files(size)
    rows = []
    for f in files:
        month = Path(f).stem.split("_")[-1]                       # e.g. 2023-01
        start = datetime.strptime(month + "-01", "%Y-%m-%d")
        end = datetime(start.year + (start.month == 12), start.month % 12 + 1, 1)
        t = P.read_trips(spark, [f]).withColumn(
            "minutes", (F.col(P.DROPOFF).cast("long") - F.col(P.PICKUP).cast("long")) / 60.0)
        in_month = (F.col(P.PICKUP) >= F.lit(P._ts(start)).cast("timestamp")) & \
                   (F.col(P.PICKUP) < F.lit(P._ts(end)).cast("timestamp"))
        aggs = [F.count(F.lit(1)).alias("rows"),
                F.min(P.PICKUP).alias("first_pickup"), F.max(P.PICKUP).alias("last_pickup"),
                F.sum((~in_month).cast("long")).alias("pickups_outside_month"),
                F.countDistinct("PULocationID").alias("distinct_pickup_zones"),
                F.sum((F.col("trip_distance") <= 0).cast("long")).alias("distance_le_0"),
                F.sum((F.col("fare_amount") < 0).cast("long")).alias("negative_fare"),
                F.sum((F.col("minutes") <= 0).cast("long")).alias("duration_le_0"),
                F.sum((F.col("minutes") > C.MAX_TRIP_MINUTES).cast("long")).alias("duration_over_6h")]
        aggs += [F.sum(F.col(c).isNull().cast("long")).alias(f"null_{c}") for c in P.TRIP_COLUMNS]
        for c in ["trip_distance", "fare_amount", "minutes"]:
            aggs.append(F.expr(f"percentile_approx({c}, array(0.01, 0.5, 0.99))").alias(f"p01_p50_p99_{c}"))
        r = t.agg(*aggs).first().asDict()
        r = {"month": month, "file": Path(f).name, "bytes": Path(f).stat().st_size, **r}
        rows.append(r)
        print(f"{month}: {r['rows']:,} rows")
    df = pd.DataFrame(rows)
    _save_csv(df, f"raw_profile_{size}.csv")
    return df


# ===========================================================================
# Prepared data
# ===========================================================================
def prepared_profile(spark, size="S2"):
    """Tables from the official run's cleaned trips and hourly table."""
    final = C.OUT_DIR / "final" / size
    clean = spark.read.parquet(str(final / "cleaned_trips"))
    hourly = spark.read.parquet(str(final / "hourly_zone_pickups"))
    panel_rows = spark.read.parquet(str(final / C.REFERENCE_CONFIG / "model_input"))
    zones = P.read_zones(spark, P.input_files(size)[1])

    monthly = (clean.groupBy(F.date_format(P.PICKUP, "yyyy-MM").alias("month"))
               .agg(F.count(F.lit(1)).alias("clean_trips")).orderBy("month").toPandas())

    # zone-hour count distribution in the model input target (complete grid, true zeros kept)
    bucket = (F.when(F.col("target_pickup_count") == 0, "0")
               .when(F.col("target_pickup_count") <= 5, "1-5")
               .when(F.col("target_pickup_count") <= 20, "6-20")
               .when(F.col("target_pickup_count") <= 50, "21-50")
               .when(F.col("target_pickup_count") <= 100, "51-100")
               .otherwise("over 100"))
    order = {"0": 0, "1-5": 1, "6-20": 2, "21-50": 3, "51-100": 4, "over 100": 5}
    dist = panel_rows.groupBy(bucket.alias("pickups_in_hour")).count().toPandas()
    dist["order"] = dist["pickups_in_hour"].map(order)
    dist = dist.sort_values("order").drop(columns="order").reset_index(drop=True)
    dist["share_pct"] = (100 * dist["count"] / dist["count"].sum()).round(2)

    by_zone = (hourly.groupBy("PULocationID").agg(F.sum("pickup_count").alias("trips"))
               .join(zones.select(F.col("LocationID").alias("PULocationID"), "Zone", "Borough"),
                     "PULocationID", "left"))
    top_zones = by_zone.orderBy(F.desc("trips")).limit(10).toPandas()
    total = by_zone.agg(F.sum("trips")).first()[0]
    top_zones["share_pct"] = (100 * top_zones["trips"] / total).round(2)
    borough = (by_zone.groupBy("Borough").agg(F.sum("trips").alias("trips"))
               .orderBy(F.desc("trips")).toPandas())
    borough["share_pct"] = (100 * borough["trips"] / total).round(2)
    zones_with_trips = by_zone.filter("trips > 0").count()

    daily = (hourly.groupBy(F.to_date("pickup_hour").alias("date"))
             .agg(F.sum("pickup_count").alias("pickups")).orderBy("date").toPandas())
    hod = (hourly.groupBy(F.to_date("pickup_hour").alias("date"), F.hour("pickup_hour").alias("hour"))
           .agg(F.sum("pickup_count").alias("pickups"))
           .withColumn("day_type", F.when(F.dayofweek("date").isin(1, 7), "Weekend").otherwise("Weekday"))
           .groupBy("day_type", "hour").agg(F.avg("pickups").alias("avg_city_pickups"))
           .orderBy("day_type", "hour").toPandas())

    out = {"monthly_clean_trips": monthly, "zone_hour_distribution": dist, "top_zones": top_zones,
           "trips_by_borough": borough, "daily_pickups": daily, "hour_of_day_profile": hod}
    for k, v in out.items():
        _save_csv(v, f"{k}_{size}.csv")
    _save_json({"size": size, "zones_with_at_least_one_trip": zones_with_trips,
                "top10_zone_share_pct": round(float(top_zones["share_pct"].sum()), 2)},
               f"prepared_summary_{size}.json")
    return out


# ===========================================================================
# Charts
# ===========================================================================
def _style(ax, grid_axis="y"):
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(colors=INK_2, length=0)
    getattr(ax, f"{grid_axis}axis").grid(True, color=GRID, linewidth=1)
    ax.set_axisbelow(True)


def plot_daily(daily, size="S2", path=None):
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(9, 3.6), dpi=150)
    ax.plot(daily["date"], daily["pickups"], color=BLUE, linewidth=1.8)
    ax.set_ylim(0, daily["pickups"].max() * 1.15)
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v / 1e3:,.0f}k"))
    ax.set_ylabel("Cleaned pickups per day", color=INK_2)
    ax.set_title(f"Daily yellow-taxi pickups, {C.SIZES[size][0]} to {C.SIZES[size][-1]}",
                 fontsize=10, color=INK, loc="left")
    _style(ax)
    fig.autofmt_xdate()
    fig.tight_layout()
    path = path or PROFILE_DIR / f"daily_pickups_{size}.png"
    fig.savefig(path)
    return fig, path


def plot_hour_of_day(hod, size="S2", path=None):
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(7.5, 3.8), dpi=150)
    ends = {}
    for day_type, col in [("Weekday", BLUE), ("Weekend", ORANGE)]:
        d = hod[hod["day_type"] == day_type]
        ax.plot(d["hour"], d["avg_city_pickups"], color=col, linewidth=2, marker="o", markersize=3.5)
        ends[day_type] = float(d["avg_city_pickups"].iloc[-1])
    gap = 0.06 * hod["avg_city_pickups"].max()
    if abs(ends["Weekday"] - ends["Weekend"]) < gap:      # keep end labels apart
        mid, up = sum(ends.values()) / 2, ends["Weekday"] >= ends["Weekend"]
        ends = {"Weekday": mid + (gap / 2 if up else -gap / 2), "Weekend": mid - (gap / 2 if up else -gap / 2)}
    for day_type, y in ends.items():
        ax.text(23.4, y, day_type, color=INK, fontsize=9, va="center")
    ax.set_xlim(-0.5, 26.5)
    ax.set_xticks(range(0, 24, 3))
    ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)], color=INK)
    ax.set_ylim(0, hod["avg_city_pickups"].max() * 1.15)
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.set_ylabel("Average city-wide pickups in the hour", color=INK_2)
    ax.set_title("Average city-wide pickups by hour of day, weekdays vs weekends", fontsize=10, color=INK, loc="left")
    _style(ax)
    fig.tight_layout()
    path = path or PROFILE_DIR / f"hour_of_day_{size}.png"
    fig.savefig(path)
    return fig, path


def plot_zone_hour_distribution(dist, size="S2", path=None):
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(7, 3.6), dpi=150)
    ax.bar(dist["pickups_in_hour"], dist["share_pct"], color=BLUE, width=0.62)
    for x, v in zip(dist["pickups_in_hour"], dist["share_pct"]):
        ax.text(x, v + 0.8, f"{v:.1f}%", ha="center", va="bottom", fontsize=9, color=INK)
    ax.set_ylim(0, dist["share_pct"].max() * 1.2)
    ax.set_xlabel("Pickups in the target zone-hour", color=INK_2)
    ax.set_ylabel("Share of examples (%)", color=INK_2)
    ax.set_title("How many pickups a zone-hour has (target of every example)", fontsize=10, color=INK, loc="left")
    _style(ax)
    fig.tight_layout()
    path = path or PROFILE_DIR / f"zone_hour_distribution_{size}.png"
    fig.savefig(path)
    return fig, path


def plot_top_zones(top, size="S2", path=None):
    import matplotlib.pyplot as plt
    t = top.iloc[::-1]
    fig, ax = plt.subplots(figsize=(7.5, 4.2), dpi=150)
    labels = [f"{z} ({int(i)})" for z, i in zip(t["Zone"], t["PULocationID"])]
    ax.barh(labels, t["trips"], color=BLUE, height=0.62)
    for y, (v, s) in enumerate(zip(t["trips"], t["share_pct"])):
        ax.text(v * 1.01, y, f"{v / 1e3:,.0f}k  ({s:.1f}%)", va="center", fontsize=8.5, color=INK)
    ax.set_xlim(0, t["trips"].max() * 1.3)
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v / 1e3:,.0f}k"))
    ax.tick_params(axis="y", labelcolor=INK)
    ax.set_xlabel("Cleaned pickups", color=INK_2)
    ax.set_title("Ten busiest pickup zones (share of all pickups)", fontsize=10, color=INK, loc="left")
    _style(ax, grid_axis="x")
    fig.tight_layout()
    path = path or PROFILE_DIR / f"top_zones_{size}.png"
    fig.savefig(path)
    return fig, path
