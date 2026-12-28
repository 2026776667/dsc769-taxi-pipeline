# Report drafts — Member A (Sections 1, 3 and 9, plus related-work candidates)

Fill each **[PLACEHOLDER]** from the files named next to it. Rename the headings to match the exact section titles in the project instructions, and rewrite in your own words where you like.

---

## 1. Problem, user decision and SDG link

### 1.1 Problem and user

Yellow taxis in New York City cluster where demand was high in the past, not necessarily where it will be in the next hour. The result is two costs at the same time: passengers waiting in some zones, and empty taxis cruising in others.

The intended user is a **taxi fleet or dispatch coordinator**, or a planner at the NYC Taxi & Limousine Commission. Every hour, this person decides **which zones should receive more available taxis in the next hour**.

To support that decision, we predict the number of yellow-taxi pickups in every taxi zone for the next hour, using only information available at the end of the current hour.

### 1.2 Prediction task

| Item | Definition |
|---|---|
| Entity | NYC taxi zone (`PULocationID`), 263 zones. "Unknown" (264) and "Outside of NYC" (265) are excluded |
| Prediction time | End of hour *h* |
| Target | Number of recorded, cleaned yellow-taxi pickups in the zone during hour *h+1* |
| Unit and horizon | Trips per zone-hour, 1 hour ahead |
| Inputs | Only zone-hours up to *h*: pickup lags (1, 2, 3, 24 and 168 h), rolling means, 24 h trip-length and fare averages. Plus zone attributes and the calendar position of the target hour |
| Data | NYC TLC Yellow Taxi trip records, Jan–Jun 2023 |

### 1.3 SDG target

We link the work to **SDG target 11.2**. Under Goal 11 (sustainable cities and communities), this target aims to provide, by 2030, "safe, affordable, accessible and sustainable transport systems for all", with attention to people in vulnerable situations.

Taxis are part of the urban transport system. They complement public transport for trips it does not serve well, such as airports, late-night travel, or passengers with limited mobility. A better next-hour demand estimate per zone could help a coordinator place available taxis where riders will need them. That could shorten waiting times for passengers and reduce empty cruising, which also matters for congestion and emissions.

### 1.4 What this project does and does not show

- We measure **prediction accuracy** (MAE, RMSE) against a simple baseline, and **pipeline efficiency**. We do **not** measure waiting times, empty miles, emissions or equity outcomes, so we make no claim that any of these improved.
- SDG indicator 11.2.1 measures convenient access to **public** transport. Yellow taxis are not public transport in that sense, so our contribution is a decision-support input to the wider transport system, not progress on the indicator.
- The data cover recorded yellow-taxi trips only. Unmet demand (people who wanted a taxi but didn't get one) and app-based for-hire trips are not observed.

---

## 3. Dataset and data preparation

### 3.1 Source and access

We use the **NYC Taxi & Limousine Commission (TLC) Trip Record Data**: the Yellow Taxi files in Parquet format, plus the TLC Taxi Zone Lookup Table. The data are public and published monthly on the TLC website and NYC Open Data. TLC notes that the trip records are submitted by technology providers, and that it makes no representations about their accuracy.

Files were downloaded on [RETRIEVAL DATE — `download_manifest.json`]. The manifest records each file's URL, size and SHA-256 checksum, and the raw files are kept unchanged.

### 3.2 Coverage and the two input sizes

| | S1 | S2 |
|---|---|---|
| Months | Jan–Mar 2023 | Jan–Jun 2023 |
| Raw trip rows | [ROWS — `quality_S1.json` → `input.input_rows`] | [ROWS — `quality_S2.json`] |
| Raw size | [MB] | [MB] |
| Clean trip rows | [ROWS — `cleaning.clean_rows`] | [ROWS] |
| Model-input examples | [ROWS — `model_input.rows`] | [ROWS] |

- **S1 reuses the Jan–Mar 2023 data** from a member's Assignments 1 and 2. **S2 extends it** with Apr–Jun 2023, so S2 has twice the months of S1, with no duplicated rows.
- Whole consecutive months keep every zone's hourly history unbroken.
- The model experiment uses S2.

### 3.3 Fields used

We read only the 8 fields the pipeline needs:
- `VendorID`
- pickup and drop-off timestamps
- `trip_distance`
- `PULocationID` and `DOLocationID`
- `fare_amount` and `total_amount`

Because TLC has changed some physical column types between years, each file is read with an explicit schema and cast to one canonical schema. The preflight log lists the types found in each file.

### 3.4 Data quality and cleaning

Rules are applied in order, and each record is counted under its first failure. Counts are for S2, from `quality_S2.json` → `cleaning`:

| Rule | Rows removed | % of raw |
|---|---|---|
| Missing pickup time, drop-off time or pickup zone | [N] | [%] |
| Pickup outside the selected months | [N] | [%] |
| Pickup zone not in lookup, or zone 264/265 | [N] | [%] |
| Duration ≤ 0 or > 6 hours | [N] | [%] |
| Distance ≤ 0 or > 100 miles | [N] | [%] |
| Negative fare or total (reversal records) | [N] | [%] |
| Exact duplicate records | [N] | [%] |
| **Kept** | **[N]** | **[%]** |

Justify the thresholds using the raw profile (`raw_profile_S2.csv`): for example, the 99th percentiles of distance and duration, and how many pickups fall outside each file's month.

**True zeros vs unknown hours.** The panel contains every zone × every hour. A zone-hour with no pickups, in an hour when the city had records, is a **true 0**. An hour with no records anywhere is **unknown**. The daylight-saving hour on 12 March 2023, 02:00, should appear as unknown [CONFIRM — `aggregation.hours_without_source_coverage`].

### 3.5 What the prepared data look like

Charts are in `logs/profile/`:
- **Daily pickups** (`daily_pickups_S2.png`): describe the weekly pattern and any unusual days.
- **Hour of day, weekday vs weekend** (`hour_of_day_S2.png`): describe the peaks. This supports the hour-of-day and day-of-week features.
- **Zone-hour distribution** (`zone_hour_distribution_S2.png`): [X]% of examples have zero pickups, and [Y]% have more than 100. Demand is highly skewed.
- **Busiest zones** (`top_zones_S2.png`): the 10 busiest zones account for [Z]% of pickups (`prepared_summary_S2.json`). Name them, e.g. airports and Midtown.

These patterns explain the choice of features (lags at 1, 24 and 168 hours capture the daily and weekly cycles) and the choice of baseline (same hour last week).

---

## 9. Reproducibility

- **Code:** GitHub repository [URL], commit [COMMIT ID]. All settings (months, cleaning thresholds, Spark settings, P1/P2, model settings) are in `src/config.py`.
- **Data:** downloaded by `src/download_data.py` from the TLC website. The manifest records URL, retrieval date, size and SHA-256. Raw files are unchanged. Outputs are in the group Google Drive [LINK].
- **Environment:** Google Colab CPU runtime, [CPU MODEL], [N] cores, [N] GB RAM. Python [x.y], Spark [x.y.z], Java [x]. Spark runs in local mode with 8 GB driver memory, session time zone UTC and AQE off. Everything is recorded in `logs/environment*.json`.
- **Order of execution:**
  1. `01_pipeline_colab.ipynb` (pipeline and quality reports)
  2. `04_data_profile_colab.ipynb`
  3. `02_checks_and_benchmark_colab.ipynb` (checks and 12 timed runs)
  4. `03_model_experiment_colab.ipynb`
- **Determinism:**
  - Every output folder is overwritten, never appended to. The rerun check confirms that identical inputs give identical outputs.
  - The random forest uses seed 42.
  - The chronological split is defined by fixed dates.
- **Known limits on reproducing timings:** Colab may assign a different machine in another session. Timings should therefore only be compared within one session, which is why the benchmark runs in a single session and records the environment at its start and end.

---

## Related work: candidate papers (Section 2)

These are starting points. Open each one, check the full citation (authors, year, venue) from the paper itself, and write the summary in your own words. The PDF needs at least 3 papers.

1. **Xu, J., Rahmatizadeh, R., Bölöni, L. and Turgut, D. (2017). "Real-Time Prediction of Taxi Demand Using Recurrent Neural Networks"** (IEEE Transactions on Intelligent Transportation Systems).
   - Predicts NYC taxi demand per area from recent demand using recurrent neural networks.
   - It notes that an area's demand shows a similar sequential pattern every week. That supports our same-hour-last-week baseline and the 168-hour lag feature.
   - https://www.eecs.ucf.edu/~turgut/Research/Publications/Download/Xu-2017-ITS.pdf
2. **Zhao, K., Khryashchev, D. and Vo, H. "Predicting Taxi and Uber Demand in Cities: Approaching the Limit of Predictability"** (IEEE Transactions on Knowledge and Data Engineering; check the year).
   - Treats demand in each location as a time series and compares predictors on NYC taxi and Uber data.
   - It finds deep learning is not always the best algorithm. That supports using a simpler, faster model (a random forest) compared against a baseline.
   - https://par.nsf.gov/servlets/purl/10185775
3. **Stoyanovich, J., Gilbride, M. and Moffitt, V. Z. (2017). "Zooming in on NYC taxi data with Portal"** (arXiv:1709.06176).
   - Analyses the TLC trip records at different time and location granularities, using a system built on Apache Spark and SparkSQL. It includes its own cleaning of malformed records.
   - It is relevant to our pipeline side: Spark for large-scale TLC data preparation.
   - https://arxiv.org/abs/1709.06176
4. Optional: **Zhang, J., Zheng, Y. and Qi, D. (2017). "Deep Spatio-Temporal Residual Networks for Citywide Crowd Flows Prediction"** (AAAI).
   - An influential deep spatio-temporal model for city-wide demand.
   - Useful for contrasting with our simpler zone-level approach. Our zones are irregular rather than grid cells, so CNN-style models do not apply directly.

**How to position our work:** most papers aim for the highest accuracy with deep models. Our contribution is different:
- a reproducible PySpark preparation pipeline with verified correctness
- a controlled efficiency experiment
- an honest comparison against a strong seasonal baseline, using features that are available at prediction time
