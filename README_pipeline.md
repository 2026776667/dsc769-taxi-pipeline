# DSC769 Group Project — PySpark Pipeline (NYC Yellow Taxi)

**Prediction task:** at the end of hour *h*, predict the number of recorded yellow-taxi pickups in each NYC taxi zone during hour *h+1*.

| Item | Definition |
|---|---|
| Entity | Pickup taxi zone (`PULocationID`, 263 zones; 264 "Unknown" and 265 "Outside of NYC" excluded) |
| Prediction time | End of forecast origin hour *h* (`forecast_origin_hour`) |
| Target | `target_pickup_count`: cleaned yellow-taxi pickups in the zone during hour *h+1* (`target_hour`) |
| Unit | Trips per zone-hour |
| Horizon | 1 hour ahead |
| Inputs available at prediction time | Only zone-hours ≤ *h*, plus zone attributes and the calendar position of the target hour |

## Files

```
src/config.py           all selection rules, thresholds, sizes and Spark settings
src/download_data.py    downloads raw files once and writes data/raw/download_manifest.json
src/pipeline.py         the PySpark pipeline: ingest, clean, aggregate, join, window, write
notebooks/01_pipeline_colab.ipynb   runs everything in Colab, step by step
tools/make_notebook.py  regenerates the notebook (only needed if you edit it as code)
```

## Data

| Source | Files | Licence / access |
|---|---|---|
| NYC TLC Trip Record Data — Yellow Taxi | `yellow_tripdata_2023-01.parquet` … `2023-06.parquet` | Public NYC Open Data. Cite the TLC trip record page and the retrieval date from the manifest |
| NYC TLC Taxi Zone Lookup | `taxi_zone_lookup.csv` | Same source |

- **S1** = Jan–Mar 2023 (3 months), the same months Athirah used in Assignments 1 and 2. **S2** = Jan–Jun 2023 (6 months, twice S1), extending her data with Apr–Jun. Both are whole consecutive months, so every zone keeps an unbroken hourly history. No rows are duplicated.
- The raw files are never modified. `download_manifest.json` records the URL, retrieval time, size and SHA-256 for each file.

## How to run (Colab)

1. Push this folder to the group GitHub repo and set `REPO_URL` in the first notebook cell.
2. Open `notebooks/01_pipeline_colab.ipynb` in Colab, then use **Runtime → Run all**.
3. The notebook downloads the data, runs the schema preflight, records the environment, does both official runs, saves the execution plans and does one pilot timing. It then copies logs and outputs to Drive.

Command-line equivalent (from the repo root):

```bash
python src/download_data.py
python src/pipeline.py --mode preflight --size S1
python src/pipeline.py --mode env
python src/pipeline.py --mode full  --size S1      # repeat for S2
python src/pipeline.py --mode plans --size S1
python src/pipeline.py --mode timed --size S1 --config P1 --run r1
```

Reruns are safe. Every output folder is overwritten, never appended to, and each timed run writes to its own folder.

## Outputs (`/content/dsc769/outputs`)

```
final/<size>/cleaned_trips/            cleaned trip records (parquet)
final/<size>/hourly_zone_pickups/      zone x hour aggregates (hours with >= 1 pickup)
final/<size>/P1/model_input/           ONE ROW PER PREDICTION EXAMPLE -> used by the model
logs/quality_<size>.json               cleaning counts, join checks, coverage, target distribution, nulls
logs/environment.json                  Python / Spark / Java / CPU / memory / Spark settings
logs/plans/plan_<size>_<P1|P2>.txt     formatted physical plans (execution-plan evidence)
logs/timed_runs/<size>_<cfg>_<run>.json   one file per timed run: time, throughput, rows, stage task counts
runs/<size>/<cfg>/<run>/model_input/   output of each timed run (for full-output equivalence checks)
```

### Model input columns

| Column | Meaning |
|---|---|
| `example_id` | `<zone>_<yyyyMMddHH of origin hour>`, unique |
| `PULocationID`, `Borough`, `service_zone` | Zone and zone attributes (from the lookup join) |
| `forecast_origin_hour`, `target_hour`, `hour_index` | Time fields. `hour_index` = hours since period start. Use these for the chronological split |
| `target_hour_of_day`, `target_day_of_week` (1 = Sun), `target_is_weekend` | Calendar position of the target hour (known in advance) |
| `origin_hour_covered` | Whether the source had any records in hour *h* |
| `pickups_t_minus_1` … `pickups_t_minus_168` | Pickups 1, 2, 3, 24 and 168 hours before the target hour |
| `pickups_mean_3h`, `pickups_mean_24h` | Mean hourly pickups over the 3 / 24 hours ending at *h* |
| `covered_hours_3h`, `covered_hours_24h` | How many of those hours had source coverage |
| `avg_trip_miles_24h`, `avg_trip_minutes_24h`, `avg_fare_24h` | Trip-weighted averages over the 24 hours ending at *h*. Null if the zone had no trips |
| `target_pickup_count` | Target |

## Design decisions

**Cleaning rules.** Rules are applied in this order, and each record is counted only under its first failure:
1. Missing pickup time, dropoff time or pickup zone
2. Pickup outside the selected months (the TLC files contain stray dates)
3. Pickup zone not in the lookup, or zone 264/265
4. Trip duration ≤ 0 or > 6 hours
5. Distance ≤ 0 or > 100 miles
6. Negative fare or total (these are reversal records)

After the rules, exact duplicate records are removed. Every threshold is in `config.py`. The report must justify these using the counts in `quality_<size>.json`.

**True zero vs unknown.** The panel covers every zone × every hour.
- If the source has records for that hour city-wide but none in the zone, `pickup_count` = **0**.
- If the source has *no* records for that hour at all, `pickup_count` = **null** (unknown).
- An example of the null case: the daylight-saving hour 2023-03-12 02:00 doesn't exist in NYC local time, so it has no records and should appear under `hours_without_source_coverage`.

Timestamps are kept as stored, which is NYC local wall-clock time. The Spark session time zone is set to UTC so that Spark does not shift them.

**Examples kept.** A row becomes an example only if it has 167 earlier hours inside the period, so the T-168 lag exists, and its target hour is covered. Lag features can still be null when an earlier hour had no coverage. The modelling member should impute these using training data only.

**No leakage in features.** Every predictor uses rows ≤ *h*: lags look backwards, and rolling frames end at the current row. Only the target uses `lead()`.

## Explicit schema and TLC type changes

TLC has changed some physical column types between years. For example, ID columns are 64-bit in some files and 32-bit in others, and a few files store timestamps in nanoseconds. To cope with this, `read_trips` reads each monthly file with its own explicit schema, which it builds from the file's actual types (checked against `ALLOWED_PHYSICAL`). It then casts every file to the one canonical `TRIP_SCHEMA` and unions them. Nanosecond timestamps are read as numbers and converted. The preflight prints each file's types, and you can use that output in the report.

## Link to Assignments 1 and 2 (for report Section 2)

**Reused:** Athirah's Jan–Mar 2023 NYC Yellow Taxi data and the taxi zone lookup she joined in her Q2. S1 uses exactly these months.

**New in this project:**
- Apr–Jun 2023 added as S2
- The full cleaning, aggregation, window and feature pipeline in PySpark
- The prediction task
- The P1/P2 experiment

**Evidence from her results that justifies pipeline design choices.** Assignment 1 ran on Hive and Assignment 2 compared Hive with Spark SQL. Each run was repeated 3 times, and the figures below are her averages and medians.

| Finding from Athirah's results | Design choice it supports |
|---|---|
| **A1:** columnar storage read only about 1.4–2.5% of the bytes that text storage read. Q1 read 14.8 MB with Parquet and 17.3 MB with ORC, against 1,063 MB with textfile. CPU time fell by 58–88%. | Read the TLC Parquet files directly (no CSV conversion), load only the 8 needed columns, and write every output as Parquet. |
| **A2:** Spark SQL beat Hive in all 10 configurations, with median speedups of 1.8× to 6.1×. | Run the whole pipeline in PySpark rather than Hive. |
| **A2:** Spark run times varied a lot between repeats of the same query, for example 2.7–15.4 s (Parquet Q1) and 3.3–14.4 s (partitioned ORC Q2). | Use an unmeasured warm-up run, alternate the P1/P2 order, and report the median plus min/max of 3 runs. |
| **A2:** her Q2 joined the trips with the zone lookup and returned correct results in Spark. | Use the same `LocationID` key to join Borough and service zone in stage 4, after checking the key is unique. |

Keep these numbers as reasons for design choices only. Don't compare them with this project's timings, because they come from different machines (the Hadoop cluster vs Colab) and different queries.

## Requirement mapping (copy into report Section 3)

| Required operation | Input fields / keys | Output | Use in prediction |
|---|---|---|---|
| Cleaning and validation | Explicit schema. `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `PULocationID`, `trip_distance`, `fare_amount`, `total_amount`, plus the 8 dedup columns | `cleaned_trips`, per-rule counts in the quality report | Only valid trips are counted in the target and features |
| Grouped aggregation | `PULocationID` + `date_trunc('hour', pickup)` | `pickup_count`, `sum_trip_miles`, `sum_trip_minutes`, `sum_fare` per zone-hour | Target, lag and rolling features, 24h average miles, minutes and fare |
| Join | Hourly aggregates ⟕ zone × hour grid on (`PULocationID`, `pickup_hour`); zone lookup on `LocationID` | Complete panel with `Borough`, `service_zone`, zero vs unknown | Zone attributes as predictors; correct zeros for lags |
| Window calculation | Partition `PULocationID`, order `pickup_hour`, rows frame | Lags 1/2/3/24/168, rolling means 3h/24h, 24h weighted averages, `lead` target | Main predictors and the next-hour target |
| Feature preparation | All of the above | `final/<size>/P1/model_input` | The file the model reads |

## Pipeline experiment factor (P1 vs P2)

| | P1 (reference) | P2 (alternative) |
|---|---|---|
| `spark.sql.shuffle.partitions` | 200 (Spark default) | 8 |
| Shared | AQE **off**, session TZ UTC, broadcast threshold 10 MB (default), driver memory 8 GB | same |

- **Affected operations:** the shuffles in the hourly aggregation, the panel joins and the per-zone window.
- **Hypothesis:** on Colab's 2 CPU cores, 200 partitions create many tiny tasks, and the scheduling overhead outweighs any parallel benefit. P2 should therefore be faster at both sizes, and the gap should be smaller at S2, where each task has more work.
- **Why AQE is off:** with AQE on, Spark would automatically merge the 200 partitions and hide the factor. It is switched off in *both* configs, and the report must say so.
- **Evidence:** `plan_S1_P1.txt` and `plan_S1_P2.txt` show `hashpartitioning(..., 200)` vs `(..., 8)`, and the `stages` task counts in every timed-run log show the same difference.

## Handover notes

**For the benchmarking / verification member:**
- Call `P.run_timed(spark, size, cfg, label)`. It applies the config, clears the cache, uses a fresh folder and times exactly read → write. Do the warm-up and the alternating P1/P2 order around it.
- Throughput uses `input_rows`, which is the raw trip rows in the parquet files for that size.
- **Equivalence check:** compare `runs/<size>/P1/<run>/model_input` with the P2 output joined on `example_id`.
  - Integer columns should match exactly.
  - `pickups_mean_*` and `avg_*_24h` are floating-point sums, so their order can differ between partition counts. Use a tolerance such as 1e-9 relative.
- The stage functions (`flag_trips`, `clean_trips`, `aggregate_hourly`, `build_panel`, `add_features`) can each be called on small invented DataFrames for the hand-checked examples.

**For the modelling member:**
- Read `final/<size>/P1/model_input` and split chronologically on `target_hour`, e.g. Jan–Apr train, May validation, Jun test for S2. The target windows must not cross split boundaries.
- Fit any imputer or encoder on training rows only.
- Natural baselines are `pickups_t_minus_168` (same hour last week) or `pickups_t_minus_1` (last hour).

## Check on the first Colab run

This code was syntax-checked but not executed before handover. On the first run, check the following:
- Preflight passes and prints the physical types it found. If it rejects a type, add it to `ALLOWED_PHYSICAL` in `pipeline.py`.
- `no_row_multiplication`, `key_unique`, `pickups_in_panel_equals_clean_rows` and `example_id_unique` are all `true`.
- `hours_without_source_coverage` contains 2023-03-12 02:00.
- The trace cell in section 6 shows each feature matching the hourly table.
