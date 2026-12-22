"""
DSC769 group project - pipeline configuration.

Every data-selection rule, cleaning threshold and Spark setting used by the
pipeline lives here, so the report can point to one place and reruns are
reproducible. Change values here, not inside pipeline.py.
"""
import os
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths (Colab default; override with the DSC769_BASE environment variable,
# e.g. a Google Drive folder so outputs survive a runtime reset)
# ---------------------------------------------------------------------------
BASE_DIR = Path(os.environ.get("DSC769_BASE", "/content/dsc769"))
RAW_DIR = BASE_DIR / "data" / "raw"          # unchanged downloaded files
OUT_DIR = BASE_DIR / "outputs"               # everything the pipeline writes

# ---------------------------------------------------------------------------
# Source data: NYC TLC Yellow Taxi trip records + taxi zone lookup
# https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
# ---------------------------------------------------------------------------
TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
ZONE_FILE = "taxi_zone_lookup.csv"

# Two genuine input sizes for the pipeline experiment. S2 covers twice the
# months of S1 (no duplicated rows). Whole months keep every zone's hourly
# history complete.
# S1 reuses the Jan-Mar 2023 Yellow Taxi data from Athirah's Assignments 1
# and 2; S2 extends it with Apr-Jun 2023.
SIZES = {
    "S1": ["2023-01", "2023-02", "2023-03"],
    "S2": ["2023-01", "2023-02", "2023-03", "2023-04", "2023-05", "2023-06"],
}

# ---------------------------------------------------------------------------
# Prediction task
#   One example = (pickup zone, forecast origin hour h).
#   At the end of hour h we predict the number of recorded yellow-taxi
#   pickups in that zone during hour h+1 (the target hour T).
#   Only hours <= h are used for features.
# ---------------------------------------------------------------------------
EXCLUDED_ZONE_IDS = [264, 265]   # 264 "Unknown", 265 "Outside of NYC" in the lookup

# Lagged pickup counts, expressed as "hours before the target hour T".
# T-1 is the hour just completed; T-24 is the same hour yesterday;
# T-168 is the same hour last week.
TARGET_LAGS = [1, 2, 3, 24, 168]

# Rolling windows (in hours) ending at the forecast origin hour h.
ROLLING_WINDOWS = [3, 24]

# Rows need this many earlier hours inside the period before they become
# examples (so the T-168 lag can exist).
MIN_HISTORY_HOURS = max(TARGET_LAGS)

# A city-wide hour with fewer cleaned trips than this is treated as having no
# source coverage (pickup counts become unknown/null instead of 0).
# The DST "spring forward" hour (2023-03-12 02:00) has no records at all.
MIN_CITY_TRIPS_PER_HOUR = 1

# ---------------------------------------------------------------------------
# Cleaning and validity rules (applied in this order; first failure wins)
# ---------------------------------------------------------------------------
MIN_TRIP_MINUTES = 0.0      # duration must be > this
MAX_TRIP_MINUTES = 360.0    # and <= this (6 hours)
MIN_TRIP_MILES = 0.0        # distance must be > this
MAX_TRIP_MILES = 100.0      # and <= this
# fare_amount and total_amount must be >= 0 (negative rows are reversals)

# Columns that identify an exact duplicate trip record.
DEDUP_KEYS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "PULocationID", "DOLocationID", "trip_distance", "fare_amount", "total_amount",
]

# ---------------------------------------------------------------------------
# Spark settings
# ---------------------------------------------------------------------------
DRIVER_MEMORY = "8g"   # Colab free tier has ~12 GB RAM

# Settings shared by P1 and P2. AQE is switched off in BOTH so that it cannot
# silently re-coalesce partitions and hide the factor under test.
COMMON_SPARK_CONF = {
    "spark.sql.session.timeZone": "UTC",     # keep TLC local wall-clock times as stored
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.autoBroadcastJoinThreshold": str(10 * 1024 * 1024),  # Spark default
}

# Pipeline experiment: one factor changes between P1 and P2.
# Factor: number of shuffle partitions used by the aggregation, joins and
# the per-zone window. Hypothesis: on a 2-core Colab runtime, 200 partitions
# (Spark default) create many tiny tasks; 8 partitions cut scheduling
# overhead, so P2 should be faster while producing identical output.
PIPELINE_CONFIGS = {
    "P1": {"spark.sql.shuffle.partitions": "200"},
    "P2": {"spark.sql.shuffle.partitions": "8"},
}
REFERENCE_CONFIG = "P1"

# ---------------------------------------------------------------------------
# Model experiment 
# ---------------------------------------------------------------------------
MODEL_SIZE = "S2"            # model input used for modelling (Jan-Jun 2023)

# Chronological split by TARGET hour, [start, end). Validation and test rows may use
# earlier hours as lag features (that history is known at prediction time), but no
# target of an earlier split falls after the first forecast origin of the next.
SPLIT_BOUNDS = {
    "train":      ("2023-01-01 00:00:00", "2023-05-01 00:00:00"),   # Jan-Apr
    "validation": ("2023-05-01 00:00:00", "2023-06-01 00:00:00"),   # May
    "test":       ("2023-06-01 00:00:00", "2023-07-01 00:00:00"),   # Jun
}

# Trained model: Spark ML random forest. The setting compared is maxDepth.
RF_MAX_DEPTH_VALUES = [6, 12]
RF_NUM_TREES = 40
RF_SUBSAMPLING_RATE = 0.8
RF_FEATURE_SUBSET = "onethird"
RANDOM_SEED = 42
SELECTION_METRIC = "mae"     # lowest validation MAE picks the setting
