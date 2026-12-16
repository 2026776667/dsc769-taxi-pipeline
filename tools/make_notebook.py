"""Builds notebooks/01_pipeline_colab.ipynb (run once; the notebook is the deliverable)."""
import json
import sys
from pathlib import Path

cells = []


def md(text):
    cells.append({"cell_type": "markdown", "metadata": {}, "source": text.strip("\n")})


def code(text):
    cells.append({"cell_type": "code", "metadata": {}, "execution_count": None,
                  "outputs": [], "source": text.strip("\n")})


md("""
# DSC769 Group Project — PySpark pipeline (NYC Yellow Taxi)

**Task:** at the end of hour *h*, predict the number of yellow-taxi pickups in each NYC taxi zone during hour *h+1*.

This notebook runs the pipeline in `src/pipeline.py`. Settings and rules live in `src/config.py`.

Run the cells top to bottom. Use **Runtime → Run all** after a fresh runtime.

Outputs are written to the Colab local disk (`/content/dsc769`) because writing to Google Drive is slow and would distort the timings. The last cell copies logs and final outputs to Drive.
""")

md("## 1. Setup")
code("""
import os, sys, json

REPO_URL = "https://github.com/<your-group>/<your-repo>.git"   # <-- change to your group repo
REPO_DIR = "/content/dsc769-taxi-pipeline"
os.environ["DSC769_BASE"] = "/content/dsc769"                    # local disk for data + outputs

if not os.path.exists(REPO_DIR):
    !git clone -q {REPO_URL} {REPO_DIR}
# If you are not using GitHub yet: upload the src/ folder to REPO_DIR/src instead.

sys.path.insert(0, f"{REPO_DIR}/src")
""")
code("""
# PySpark and PyArrow are normally preinstalled on Colab; this only installs them if missing.
try:
    import pyspark, pyarrow
except ImportError:
    !pip -q install pyspark pyarrow
import pyspark
print("PySpark", pyspark.__version__)
""")
code("""
import importlib
import config as C
import pipeline as P
importlib.reload(C); importlib.reload(P)
print("Sizes:", C.SIZES)
print("Configs:", C.PIPELINE_CONFIGS)
""")

md("## 2. Download raw data (unchanged copies + manifest)")
code("""
!python {REPO_DIR}/src/download_data.py
print(open(C.RAW_DIR / "download_manifest.json").read()[:1500])
""")

md("## 3. Schema preflight\nChecks the raw parquet column types match the explicit schema before Spark reads them.")
code("""
for size in C.SIZES:
    P.preflight(size)
""")

md("## 4. Start Spark and record the environment")
code("""
spark = P.get_spark()
env = P.environment_info(spark)
P._write_json(env, C.OUT_DIR / "logs" / "environment.json")
print(json.dumps(env, indent=2))
""")

md("""
## 5. Official full runs (untimed)
Writes the cleaned trips, the hourly zone table, the model input table and a quality report for each size, using the reference config P1.
""")
code("""
quality = {}
for size in C.SIZES:
    quality[size] = P.run_full(spark, size)
""")
code("""
# Quality summary for the report (Section 3: dataset and preparation)
for size, q in quality.items():
    print(f"===== {size}: {q['months'][0]} to {q['months'][-1]} =====")
    print("Raw rows:", f"{q['cleaning']['raw_rows_read']:,}", "| clean rows:", f"{q['cleaning']['clean_rows']:,}")
    for r in q["cleaning"]["excluded_by_rule"]:
        print(f"  excluded by {r['rule']:<24}{r['rows']:>10,}  ({r['pct_of_raw']}%)")
    print(f"  exact duplicates removed      {q['cleaning']['exact_duplicates_removed']:>10,}")
    print("Zone lookup key unique:", q["zone_lookup"]["key_unique"])
    a = q["aggregation"]
    print("Panel rows == zones x hours:", a["no_row_multiplication"],
          "| pickups preserved:", a["pickups_in_panel_equals_clean_rows"])
    print("Hours without source coverage:", a["hours_without_source_coverage"])
    m = q["model_input"]
    print("Model input rows:", f"{m['rows']:,}", "| ids unique:", m["example_id_unique"])
    print("Target distribution:", m["target_distribution"])
    print("Null counts:", m["null_counts"])
""")

md("## 6. Look at the saved model input")
code("""
mi = spark.read.parquet(quality["S1"]["outputs"]["model_input"])
mi.printSchema()
mi.orderBy("PULocationID", "forecast_origin_hour").show(5, truncate=False)
""")

md("""
### Trace one example back to earlier records
Check that a lag feature equals the pickup count saved in the hourly table at the right earlier hour, and that the target equals the next hour's count.
""")
code("""
from pyspark.sql import functions as F
from datetime import timedelta

hourly = spark.read.parquet(quality["S1"]["outputs"]["hourly_zone_pickups"])
ex = (mi.filter((F.col("PULocationID") == 161) & (F.col("target_pickup_count") > 0))
        .orderBy("forecast_origin_hour").first())          # zone 161 = Midtown Center
print("Example:", ex["example_id"], "| origin hour:", ex["forecast_origin_hour"], "| target hour:", ex["target_hour"])

def hourly_count(zone, hour):
    r = hourly.filter((F.col("PULocationID") == zone) & (F.col("pickup_hour") == hour)).first()
    return 0 if r is None else r["pickup_count"]     # no row = covered hour with zero pickups

for k in C.TARGET_LAGS:
    hour = ex["target_hour"] - timedelta(hours=k)
    print(f"pickups_t_minus_{k:<4} feature = {str(ex[f'pickups_t_minus_{k}']):>5}   hourly table at {hour} = {hourly_count(161, hour)}")
print(f"target_pickup_count   = {ex['target_pickup_count']:>5}   hourly table at {ex['target_hour']} = {hourly_count(161, ex['target_hour'])}")
""")

md("""
## 7. Execution-plan evidence for P1 vs P2
Saves the formatted physical plan for each config. The `Exchange hashpartitioning(..., N)` lines should show 200 for P1 and 8 for P2.
""")
code("""
plan_paths = P.save_plans(spark, "S1")
for name, path in plan_paths.items():
    lines = [l.strip() for l in open(path) if "Exchange" in l and "hashpartitioning" in l]
    print(f"--- {name} ---")
    print("\\n".join(lines[:8]))
""")

md("""
## 8. Pilot timing (one run per config)
A quick check that timings are stable before the full 12-run benchmark. The full benchmark (warm-up + 3 alternating rounds per size) is run by the benchmarking member using `P.run_timed`.
""")
code("""
pilot = []
for cfg in ["P1", "P2"]:
    P.run_timed(spark, "S1", cfg, "pilot_warmup")            # unmeasured warm-up
    pilot.append(P.run_timed(spark, "S1", cfg, "pilot"))
for r in pilot:
    tasks = [s["tasks"] for s in r["stages"] if "tasks" in s]
    print(r["config"], r["elapsed_s"], "s | stage task counts:", tasks)
""")

md("## 9. Copy logs and final outputs to Google Drive")
code("""
from google.colab import drive
drive.mount("/content/drive")
DRIVE_DIR = "/content/drive/MyDrive/DSC769_project/outputs"   # <-- your group folder
!mkdir -p "{DRIVE_DIR}"
!cp -r {C.OUT_DIR}/logs "{DRIVE_DIR}/"
!cp -r {C.OUT_DIR}/final "{DRIVE_DIR}/"
print("Copied to", DRIVE_DIR)
""")
code("""
spark.stop()
""")

nb = {
    "cells": cells,
    "metadata": {
        "colab": {"provenance": []},
        "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
        "language_info": {"name": "python"},
    },
    "nbformat": 4,
    "nbformat_minor": 0,
}
# notebook "source" is conventionally a list of lines
for c in nb["cells"]:
    lines = c["source"].split("\n")
    c["source"] = [l + "\n" for l in lines[:-1]] + [lines[-1]]

out = Path(sys.argv[1] if len(sys.argv) > 1 else "notebooks/01_pipeline_colab.ipynb")
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(nb, indent=1))
print("wrote", out)
