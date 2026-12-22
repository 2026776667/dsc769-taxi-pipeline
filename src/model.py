"""
DSC769 group project - model experiment (member D)

Question: does a trained model beat a simple baseline at predicting next-hour
pickups per zone, and how does one model setting (random-forest maxDepth) change
the results?

  1. Read the saved model input (S2, reference config) - the pipeline's output file.
  2. Chronological split by target hour: train Jan-Apr, validation May, test Jun 2023.
  3. Baseline: same hour last week (pickups_t_minus_168), falling back to t-24, t-1,
     then the training mean when a lag is unknown. No fitting on validation/test.
  4. Trained model: Spark ML random forest. Feature casting, median imputation and
     category indexing are stages of one Pipeline fitted on TRAINING rows only.
  5. Each maxDepth value is fitted on train and scored on validation; the lowest
     validation MAE picks the setting. Only that model is scored on test, once.
  6. Training time, prediction time, MAE, RMSE; error analysis on test;
     save -> reload -> score one held-out case; feature importances; charts.
"""
import json
import shutil
import sys
import time
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, SQLTransformer, StringIndexer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as C  # noqa: E402
import pipeline as P  # noqa: E402

MODEL_DIR = C.OUT_DIR / "models"
LOG_DIR = C.OUT_DIR / "logs" / "model"

NUM_FEATURES = (P.LAG_COLS + P.ROLL_COLS + P.COVER_COLS
                + ["avg_trip_miles_24h", "avg_trip_minutes_24h", "avg_fare_24h",
                   "target_hour_of_day", "target_day_of_week", "target_is_weekend"])
CAT_FEATURES = ["Borough", "service_zone"]
DERIVED = ["had_trips_24h"]      # 1 if the zone had any trip in the 24 h ending at h

# Chart colours: validated default categorical slots 1 (blue) and 2 (orange)
MODEL_COLOR, BASE_COLOR, ACTUAL_COLOR = "#257de0", "#f47230", "#1f1f1f"
INK, INK_2, GRID = "#1f1f1f", "#5c5c5c", "#e6e6e6"


def _save(obj, name):
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    p = LOG_DIR / name
    p.write_text(json.dumps(obj, indent=2, default=str))
    return p


# ===========================================================================
# Data and split
# ===========================================================================
def load_model_input(spark, size=None):
    size = size or C.MODEL_SIZE
    path = C.OUT_DIR / "final" / size / C.REFERENCE_CONFIG / "model_input"
    if not path.exists():
        raise FileNotFoundError(f"{path} not found - run P.run_full(spark, '{size}') first")
    return spark.read.parquet(str(path))


def assign_splits(df):
    t = F.col("target_hour")
    split = None
    for name, (start, end) in C.SPLIT_BOUNDS.items():
        cond = (t >= F.lit(start).cast("timestamp")) & (t < F.lit(end).cast("timestamp"))
        split = F.when(cond, name) if split is None else split.when(cond, name)
    return (df.withColumn("split", split)
              .filter(F.col("split").isNotNull())
              .withColumn("label", F.col("target_pickup_count").cast("double")))


def add_baseline(df, train_mean):
    """Same hour last week; if unknown, same hour yesterday, last hour, then training mean."""
    return df.withColumn("baseline_pred", F.coalesce(
        F.col("pickups_t_minus_168").cast("double"), F.col("pickups_t_minus_24").cast("double"),
        F.col("pickups_t_minus_1").cast("double"), F.lit(float(train_mean))))


# ===========================================================================
# Model pipeline (everything that learns from data is fitted on train only)
# ===========================================================================
def build_pipeline(max_depth):
    casts = [f"CAST(`{c}` AS DOUBLE) AS f_{c}" for c in NUM_FEATURES]
    casts.append("CAST(avg_trip_miles_24h IS NOT NULL AS DOUBLE) AS f_had_trips_24h")
    prep = SQLTransformer(statement="SELECT *, " + ", ".join(casts) + " FROM __THIS__")
    f_cols = [f"f_{c}" for c in NUM_FEATURES + DERIVED]
    i_cols = [f"i_{c}" for c in NUM_FEATURES + DERIVED]
    imputer = Imputer(inputCols=f_cols, outputCols=i_cols, strategy="median")
    indexer = StringIndexer(inputCols=CAT_FEATURES, outputCols=[f"{c}_idx" for c in CAT_FEATURES],
                            handleInvalid="keep")
    assembler = VectorAssembler(inputCols=i_cols + [f"{c}_idx" for c in CAT_FEATURES],
                                outputCol="features")
    rf = RandomForestRegressor(featuresCol="features", labelCol="label", predictionCol="prediction",
                               numTrees=C.RF_NUM_TREES, maxDepth=max_depth,
                               subsamplingRate=C.RF_SUBSAMPLING_RATE,
                               featureSubsetStrategy=C.RF_FEATURE_SUBSET, seed=C.RANDOM_SEED)
    return Pipeline(stages=[prep, imputer, indexer, assembler, rf])


def feature_names():
    return [c for c in NUM_FEATURES + DERIVED] + [f"{c} (category)" for c in CAT_FEATURES]


# ===========================================================================
# Metrics
# ===========================================================================
def metrics(df, pred_col, label="label"):
    err = F.col(pred_col) - F.col(label)
    r = df.agg(F.avg(F.abs(err)).alias("mae"),
               F.sqrt(F.avg(err * err)).alias("rmse"),
               F.count(F.lit(1)).alias("rows")).first()
    return {"mae": float(r["mae"]), "rmse": float(r["rmse"]), "rows": int(r["rows"])}


def _timed_predict(model, df):
    """Transform and force the full prediction pass; returns (predictions, seconds, metrics)."""
    t0 = time.perf_counter()
    pred = model.transform(df)
    m = metrics(pred, "prediction")          # action: every row is predicted
    return pred, time.perf_counter() - t0, m


# ===========================================================================
# The experiment
# ===========================================================================
def run_experiment(spark, size=None, depths=None):
    import checks as K
    size = size or C.MODEL_SIZE
    depths = depths or C.RF_MAX_DEPTH_VALUES
    data = assign_splits(load_model_input(spark, size)).persist()
    train = data.filter("split = 'train'").persist()
    val = data.filter("split = 'validation'").persist()
    test = data.filter("split = 'test'").persist()

    out = {"size": size, "split_bounds_by_target_hour": C.SPLIT_BOUNDS,
           "features": feature_names(), "rf_fixed": {"numTrees": C.RF_NUM_TREES,
           "subsamplingRate": C.RF_SUBSAMPLING_RATE, "featureSubsetStrategy": C.RF_FEATURE_SUBSET,
           "seed": C.RANDOM_SEED}, "setting_compared": {"maxDepth": depths},
           "selection": f"lowest validation {C.SELECTION_METRIC.upper()}"}

    # --- split check (leakage) ---
    out["split_check"] = K.split_check(
        data.select("example_id", "split", "forecast_origin_hour", "target_hour"))
    train_mean = train.agg(F.avg("label")).first()[0]
    out["train_mean_target"] = train_mean
    out["target_by_split"] = {r["split"]: {"rows": r["rows"], "mean": r["mean"], "max": r["max"]}
                              for r in data.groupBy("split").agg(
                                  F.count(F.lit(1)).alias("rows"), F.avg("label").alias("mean"),
                                  F.max("label").alias("max")).collect()}

    results = []
    # --- baseline (nothing fitted except the training mean used as last fallback) ---
    for name, part in [("validation", val), ("test", test)]:
        t0 = time.perf_counter()
        m = metrics(add_baseline(part, train_mean), "baseline_pred")
        results.append({"model": "Baseline: same hour last week", "max_depth": None, "split": name,
                        **m, "train_s": 0.0, "predict_s": round(time.perf_counter() - t0, 2)})

    # --- candidates: fit on train, score on train and validation ---
    fitted = {}
    for d in depths:
        print(f"Training random forest maxDepth={d} ...")
        t0 = time.perf_counter()
        model = build_pipeline(d).fit(train)
        train_s = time.perf_counter() - t0
        fitted[d] = model
        _, _, m_tr = _timed_predict(model, train)
        _, pred_s, m_va = _timed_predict(model, val)
        results.append({"model": f"Random forest (maxDepth={d})", "max_depth": d, "split": "train",
                        **m_tr, "train_s": round(train_s, 2), "predict_s": None})
        results.append({"model": f"Random forest (maxDepth={d})", "max_depth": d, "split": "validation",
                        **m_va, "train_s": round(train_s, 2), "predict_s": round(pred_s, 2)})
        print(f"   train {train_s:.0f} s | validation MAE {m_va['mae']:.3f}, RMSE {m_va['rmse']:.3f}")

    val_rows = [r for r in results if r["split"] == "validation" and r["max_depth"] is not None]
    best_depth = min(val_rows, key=lambda r: r[C.SELECTION_METRIC])["max_depth"]
    best = fitted[best_depth]
    out["chosen_max_depth"] = best_depth

    # --- the single test evaluation of the chosen model ---
    pred_test, pred_s, m_te = _timed_predict(best, test)
    train_s = next(r["train_s"] for r in val_rows if r["max_depth"] == best_depth)
    results.append({"model": f"Random forest (maxDepth={best_depth})", "max_depth": best_depth,
                    "split": "test", **m_te, "train_s": train_s, "predict_s": round(pred_s, 2)})
    out["results"] = results

    # --- saved test predictions for error analysis ---
    pred_path = C.OUT_DIR / "final" / size / "test_predictions"
    (add_baseline(pred_test, train_mean)
     .select("example_id", "PULocationID", "Borough", "service_zone", "forecast_origin_hour",
             "target_hour", "target_hour_of_day", "target_day_of_week", "label",
             "baseline_pred", "prediction")
     .write.mode("overwrite").parquet(str(pred_path)))
    out["test_predictions_path"] = str(pred_path)

    # --- zone volume groups from TRAINING rows (used in the error analysis) ---
    zone_means = train.groupBy("PULocationID").agg(F.avg("label").alias("train_mean_per_hour"))
    zm_path = C.OUT_DIR / "final" / size / "zone_train_means"
    zone_means.write.mode("overwrite").parquet(str(zm_path))

    # --- feature importances ---
    rf_model = best.stages[-1]
    imp = rf_model.featureImportances.toArray().tolist()
    out["feature_importances"] = sorted(zip(feature_names(), imp), key=lambda x: -x[1])

    # --- save, reload, score one held-out case ---
    out["saved_model"] = save_and_reload(spark, best, test, best_depth)

    for d in (data, train, val, test):
        d.unpersist()
    _save(out, "model_experiment.json")
    return out


def save_and_reload(spark, model, test, depth):
    path = MODEL_DIR / f"rf_maxdepth_{depth}"
    if path.exists():
        shutil.rmtree(path)
    model.write().overwrite().save(str(path))
    reloaded = PipelineModel.load(str(path))
    case = (test.filter(F.col("PULocationID") == 161).orderBy("target_hour")
            .limit(1))                                       # Midtown Center, first test hour
    if case.count() == 0:
        case = test.orderBy("example_id").limit(1)
    a = model.transform(case).select("example_id", "target_hour", "label", "prediction").first()
    b = reloaded.transform(case).select("prediction").first()
    return {"path": str(path), "held_out_case": a["example_id"], "target_hour": a["target_hour"],
            "actual_pickups": a["label"], "prediction_before_save": a["prediction"],
            "prediction_after_reload": b["prediction"],
            "identical": abs(a["prediction"] - b["prediction"]) < 1e-9}


# ===========================================================================
# Error analysis (test set, chosen model vs baseline)
# ===========================================================================
def error_analysis(spark, size=None):
    """Pandas tables: by hour of day, by zone volume, by date, and the largest errors."""
    size = size or C.MODEL_SIZE
    base = C.OUT_DIR / "final" / size
    pred = spark.read.parquet(str(base / "test_predictions"))
    zm = spark.read.parquet(str(base / "zone_train_means"))
    zones = P.read_zones(spark, P.input_files(size)[1]).select(
        F.col("LocationID").alias("PULocationID"), "Zone")
    ae_m = F.abs(F.col("prediction") - F.col("label"))
    ae_b = F.abs(F.col("baseline_pred") - F.col("label"))
    aggs = [F.count(F.lit(1)).alias("rows"), F.avg("label").alias("mean_actual"),
            F.avg(ae_m).alias("mae_model"), F.avg(ae_b).alias("mae_baseline")]

    by_hour = pred.groupBy("target_hour_of_day").agg(*aggs).orderBy("target_hour_of_day").toPandas()
    vol = (F.when(F.col("train_mean_per_hour") < 1, "1 quiet (<1 per hour)")
            .when(F.col("train_mean_per_hour") < 20, "2 medium (1-20 per hour)")
            .otherwise("3 busy (20+ per hour)"))
    by_volume = (pred.join(zm, "PULocationID", "left").withColumn("zone_volume", vol)
                 .groupBy("zone_volume").agg(*aggs, F.countDistinct("PULocationID").alias("zones"))
                 .orderBy("zone_volume").toPandas())
    by_volume["zone_volume"] = by_volume["zone_volume"].str[2:]
    by_date = (pred.withColumn("date", F.to_date("target_hour")).groupBy("date").agg(*aggs)
               .orderBy("date").toPandas())
    largest = (pred.join(zones, "PULocationID", "left")
               .withColumn("abs_error", ae_m).orderBy(F.desc("abs_error")).limit(15)
               .select("PULocationID", "Zone", "Borough", "target_hour", "label", "prediction",
                       "baseline_pred", "abs_error").toPandas())
    for df in (by_hour, by_volume, by_date):
        df["model_better_by"] = df["mae_baseline"] - df["mae_model"]
    tables = {"by_hour": by_hour, "by_zone_volume": by_volume, "by_date": by_date,
              "largest_errors": largest}
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    for k, v in tables.items():
        v.round(4).to_csv(LOG_DIR / f"errors_{k}.csv", index=False)
    return tables


def results_table(out):
    import pandas as pd
    df = pd.DataFrame(out["results"])[["model", "split", "rows", "mae", "rmse", "train_s", "predict_s"]]
    order = {"train": 0, "validation": 1, "test": 2}
    return df.sort_values(["split", "model"], key=lambda s: s.map(order) if s.name == "split" else s) \
             .reset_index(drop=True).round(3)


# ===========================================================================
# Charts (static PNGs for report and slides)
# ===========================================================================
def _style(ax):
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(colors=INK_2, length=0)
    ax.yaxis.grid(True, color=GRID, linewidth=1)
    ax.set_axisbelow(True)


def plot_test_metrics(out, path=None):
    """Test MAE and RMSE: baseline vs chosen random forest."""
    import matplotlib.pyplot as plt
    test = [r for r in out["results"] if r["split"] == "test"]
    base = next(r for r in test if r["max_depth"] is None)
    model = next(r for r in test if r["max_depth"] is not None)
    fig, ax = plt.subplots(figsize=(6.5, 4.0), dpi=150)
    w = 0.34
    for i, (name, r, col) in enumerate([("Baseline (same hour last week)", base, BASE_COLOR),
                                        (f"Random forest (maxDepth={model['max_depth']})", model, MODEL_COLOR)]):
        xs = [k + (i - 0.5) * (w + 0.04) for k in range(2)]
        vals = [r["mae"], r["rmse"]]
        ax.bar(xs, vals, w, color=col, label=name)
        for x, v in zip(xs, vals):
            ax.text(x, v * 1.02, f"{v:.2f}", ha="center", va="bottom", fontsize=9, color=INK)
    ax.set_xticks([0, 1])
    ax.set_xticklabels(["MAE", "RMSE"], color=INK)
    ax.set_ylim(0, max(base["rmse"], model["rmse"]) * 1.35)
    ax.set_ylabel("Error (pickups per zone-hour), lower is better", color=INK_2)
    ax.set_title("Test set (June 2023): prediction error", fontsize=10, color=INK, loc="left")
    _style(ax)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout()
    path = path or LOG_DIR / "test_metrics.png"
    fig.savefig(path)
    return fig, path


def plot_error_by_hour(by_hour, path=None):
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(7.5, 4.0), dpi=150)
    x = by_hour["target_hour_of_day"]
    ax.plot(x, by_hour["mae_baseline"], color=BASE_COLOR, linewidth=2, marker="o", markersize=4)
    ax.plot(x, by_hour["mae_model"], color=MODEL_COLOR, linewidth=2, marker="o", markersize=4)
    last = by_hour.iloc[-1]
    yb, ym = float(last["mae_baseline"]), float(last["mae_model"])
    gap = 0.06 * by_hour[["mae_baseline", "mae_model"]].max().max()
    if abs(yb - ym) < gap:                               # keep end labels from overlapping
        mid = (yb + ym) / 2
        yb, ym = (mid + gap / 2, mid - gap / 2) if yb >= ym else (mid - gap / 2, mid + gap / 2)
    ax.text(23.4, yb, "Baseline", color=INK, fontsize=9, va="center")
    ax.text(23.4, ym, "Random forest", color=INK, fontsize=9, va="center")
    ax.set_xlim(-0.5, 26.5)
    ax.set_xticks(range(0, 24, 3))
    ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)], color=INK)
    ax.set_ylim(0, by_hour[["mae_baseline", "mae_model"]].max().max() * 1.2)
    ax.set_ylabel("MAE (pickups per zone-hour)", color=INK_2)
    ax.set_xlabel("Target hour of day", color=INK_2)
    ax.set_title("Where errors happen: test MAE by hour of day", fontsize=10, color=INK, loc="left")
    _style(ax)
    fig.tight_layout()
    path = path or LOG_DIR / "error_by_hour.png"
    fig.savefig(path)
    return fig, path


def plot_zone_week(spark, zone_id=161, days=7, size=None, path=None):
    """Actual vs predicted for one zone over the first days of the test month."""
    import matplotlib.pyplot as plt
    size = size or C.MODEL_SIZE
    pred = spark.read.parquet(str(C.OUT_DIR / "final" / size / "test_predictions"))
    start = F.lit(C.SPLIT_BOUNDS["test"][0]).cast("timestamp")
    pdf = (pred.filter((F.col("PULocationID") == zone_id)
                       & (F.col("target_hour") < start + F.expr(f"INTERVAL {days} DAYS")))
           .orderBy("target_hour").toPandas())
    fig, ax = plt.subplots(figsize=(9, 3.8), dpi=150)
    ax.plot(pdf["target_hour"], pdf["label"], color=ACTUAL_COLOR, linewidth=2, label="Actual")
    ax.plot(pdf["target_hour"], pdf["prediction"], color=MODEL_COLOR, linewidth=2, label="Random forest")
    ax.plot(pdf["target_hour"], pdf["baseline_pred"], color=BASE_COLOR, linewidth=2,
            linestyle=(0, (4, 3)), label="Baseline")
    ax.set_ylim(0, max(pdf[["label", "prediction", "baseline_pred"]].max().max(), 1) * 1.25)
    ax.set_ylabel("Pickups in the hour", color=INK_2)
    ax.set_title(f"Zone {zone_id}: actual vs predicted, first {days} days of the test month",
                 fontsize=10, color=INK, loc="left")
    _style(ax)
    ax.legend(frameon=False, loc="upper left", ncol=3)
    fig.autofmt_xdate()
    fig.tight_layout()
    path = path or LOG_DIR / f"zone_{zone_id}_week.png"
    fig.savefig(path)
    return fig, path
