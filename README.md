# DSC769 Group Project — Next-hour taxi pickup prediction with PySpark

A PySpark batch pipeline turns NYC Yellow Taxi trip records into one row per prediction: at the end of hour *h*, how many pickups will each taxi zone have in hour *h+1*? A random forest is then trained on that output and compared with a simple baseline. The work is linked to **UN SDG target 11.2** (access to safe, affordable, accessible and sustainable transport).

| | |
|---|---|
| Course | DSC769 Advanced Data Science Technology |
| Group | Group 4 |
| Members and roles | A: data and SDG lead — Ruwaida Binti Roslan · B: group leader, pipeline engineer — Shazaiman Che Ros · C: verification and benchmarking — Nurul Athirah Binti Rosli · D: modelling — Nurhuda Natasya Binti Azhan |
| Submitted commit | Recorded in Section 9 of the report |

## Questions answered

1. **Pipeline:** how does changing the number of shuffle partitions (P1 = 200, P2 = 8) affect execution time and throughput, while producing identical prepared data?
2. **Model:** does a random forest beat a same-hour-last-week baseline, and how does `maxDepth` (6 vs 12) change the results?
3. **Combined:** which pipeline configuration and model do we recommend for hourly taxi positioning?

## Repository structure

```
src/
  config.py           every setting: data months, cleaning thresholds, Spark settings, P1/P2, model settings
  download_data.py    downloads the raw TLC files and writes a manifest (URL, date, size, SHA-256)
  pipeline.py         the PySpark pipeline: ingest -> clean -> aggregate -> join -> window -> model input
  checks.py           correctness checks: hand-checked examples, feature trace, rerun, equivalence, split check
  benchmark.py        the controlled pipeline experiment (12 measured runs) and its summaries
  model.py            the model experiment: split, baseline, random forest, evaluation, error analysis
  profile_data.py     data profile for the report
notebooks/
  01_pipeline_colab.ipynb              run the pipeline, quality report, plans, pilot timing
  04_data_profile_colab.ipynb          describe the raw and prepared data
  02_checks_and_benchmark_colab.ipynb  correctness checks and the 12-run benchmark
  03_model_experiment_colab.ipynb      model experiment
tools/                regenerate the notebooks from code (only needed when editing them)
README_pipeline.md    pipeline design, columns, requirement mapping, link to Assignments 1-2
README_benchmark.md   benchmark protocol and how to report it
README_model.md       model design and how to report it
```

## Data

| Source | Used | Notes |
|---|---|---|
| [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page): Yellow Taxi, Parquet | Jan–Jun 2023: `yellow_tripdata_2023-01.parquet` … `2023-06.parquet` | Public data from NYC Open Data. TLC states that it did not create the trip data and makes no representations about its accuracy. |
| TLC Taxi Zone Lookup Table | `taxi_zone_lookup.csv` | Maps `LocationID` to Borough, Zone and service zone |
| [Yellow taxi data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) | Field meanings | |

- **S1** = Jan–Mar 2023, reused from a member's Assignments 1 and 2. **S2** = Jan–Jun 2023.
- Retrieval dates and checksums are in `data/raw/download_manifest.json`, which is created when the data is downloaded.
- Raw files are never modified. Data and outputs are not committed to Git (see `.gitignore`), and are kept in the group Google Drive folder: [DSC769 project folder](https://drive.google.com/drive/folders/1gMgFLVh13XFLmkCh4giYlroGRYYviiPP).

## How to reproduce

Everything runs in **Google Colab** (free tier, CPU runtime). No local installation is needed.

1. Open each notebook from this repo in Colab (File → Open notebook → GitHub → paste the repo URL).
2. In the first code cell, set `REPO_URL` to this repository's URL, ending in `.git`.
3. Run the notebooks in this order, each with **Runtime → Run all**:
   1. `01_pipeline_colab.ipynb`: downloads the data, runs the pipeline for S1 and S2, and writes the quality reports
   2. `04_data_profile_colab.ipynb`: the data profile
   3. `02_checks_and_benchmark_colab.ipynb`: the correctness checks, then the 12 measured runs (an hour or more; keep the tab open and use one session)
   4. `03_model_experiment_colab.ipynb`: the model experiment
4. Each notebook's last cell copies its logs and charts to Google Drive.

Each notebook rebuilds whatever earlier output it needs if the Colab runtime was reset.

Command-line equivalent for the pipeline:

```bash
python src/download_data.py
python src/pipeline.py --mode preflight --size S1
python src/pipeline.py --mode full --size S1
python src/pipeline.py --mode timed --size S1 --config P2 --run r1
```

## Environment

Recorded automatically in `outputs/logs/environment*.json`: Python, PySpark, Spark, Java, CPU model and count, memory, and the Spark settings. Ours:

| Item | Value |
|---|---|
| Platform | Google Colab, CPU runtime, Intel Xeon at 2.20 GHz, 2 cores, 12.7 GB RAM |
| Software | Python 3.13.18, PySpark/Spark 4.2.1, Java 21.0.13.1 |
| Spark mode | `local[*]`, driver memory 8 GB, session time zone UTC, AQE off |
| Random seed | 42 (random forest) |

## Main outputs (Google Drive: `DSC769_project/outputs/`)

| Path | Content |
|---|---|
| `logs/quality_S1.json`, `quality_S2.json` | Cleaning counts, join checks, coverage, target distribution, nulls |
| `logs/profile/` | Data profile tables and charts |
| `logs/checks/` | Hand-checked examples, feature trace, rerun check |
| `logs/benchmark/` | All runs, summary, speedup, equivalence, plan and stage evidence, charts |
| `logs/model/` | Model results, feature importances, error analysis, charts |
| `logs/plans/` | Spark physical plans for P1 and P2 |
| `models/` | The saved random-forest model |

## Results summary

**Pipeline** (median of 3 measured runs per setting, from notebook 02)

| Input | P1 (200 partitions) | P2 (8 partitions) | Speedup, P1 time / P2 time |
|---|---|---|---|
| S1, 9,384,487 raw rows | 128.8 s | 66.2 s | 1.95x |
| S2, 19,493,620 raw rows | 218.6 s | 140.0 s | 1.56x |

P1 and P2 produced identical prepared data at both sizes.

**Model** (test set, June 2023, from notebook 03)

| Model | MAE | RMSE |
|---|---|---|
| Baseline: same hour last week | 3.639 | 13.106 |
| Random forest, `maxDepth` = 12 | 3.237 | 12.218 |

`maxDepth` = 12 was chosen on validation data (MAE 3.298, against 3.770 for `maxDepth` = 6). On the test set, the random forest had an 11.0% lower MAE and a 6.8% lower RMSE than the baseline.

**Recommended configuration:** P2 (8 shuffle partitions) with the random forest at `maxDepth` = 12, for this data size and Colab machine.
