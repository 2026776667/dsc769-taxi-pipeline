# Report drafts — Member A (Sections 1, 3 and 9, plus related-work candidates)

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

Files were downloaded on 21 December 2026. The manifest records each file's URL, size and SHA-256 checksum, and the raw files are kept unchanged.

### 3.2 Coverage and the two input sizes

| | S1 | S2 |
|---|---|---|
| Months | Jan–Mar 2023 | Jan–Jun 2023 |
| Raw trip rows | 9,384,487 | 19,493,620 |
| Raw size (trip files) | 151.5 MB | 319.4 MB |
| Clean trip rows | 9,066,048 | 18,851,569 |
| Model-input examples | 523,633 | 1,098,025 |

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

Rules are applied in order, and each record is counted under its first failure. Counts are for S2:

| Rule | Rows removed | % of raw |
|---|---|---|
| Missing pickup time, drop-off time or pickup zone | 0 | 0.0000% |
| Pickup outside the selected months | 101 | 0.0005% |
| Pickup zone not in lookup, or zone 264/265 | 223,770 | 1.1479% |
| Duration ≤ 0 or > 6 hours | 23,515 | 0.1206% |
| Distance ≤ 0 or > 100 miles | 243,488 | 1.2491% |
| Negative fare or total (reversal records) | 151,177 | 0.7755% |
| Exact duplicate records | 0 | 0.0000% |
| **Kept** | **18,851,569** | **96.7064%** |

The thresholds sit far beyond normal trips, so they remove recording errors rather than real demand:
- **Distance:** 99% of raw S2 trips are 20.2 miles or shorter. Only 677 are above 100 miles, and the largest recorded value is 342,344.85 miles. Most of this rule's removals are the trips recorded with a distance of 0.
- **Duration:** 99% of raw S2 trips last 65.6 minutes or less. 17,827 last longer than 6 hours, and 14,186 of those exceed 23 hours, which is not plausible for an ordinary taxi trip.
- **Dates:** 478 raw pickups fall outside the month of the file they came from, with recorded years as early as 2001. Most of these belong to a neighbouring month inside the study period and are kept. Only the 101 outside January to June 2023 are removed.
- **Duplicates:** the rule is applied, but no exact duplicates were found.

**True zeros vs unknown hours.** The panel contains every zone × every hour. A zone-hour with no pickups, in an hour when the city had records, is a **true 0**. An hour with no records anywhere is **unknown**. The daylight-saving hour on 12 March 2023, 02:00, is the only unknown hour in the six months. It does not exist in New York local time, and no example uses it as its target hour.

### 3.5 What the prepared data look like

Charts are in `logs/profile/`:
- **Daily pickups** (`daily_pickups_S2.png`): there are 104,152 cleaned pickups per day on average, with a clear weekly pattern. Thursday is the busiest day (114,816 on average), and Monday (89,518) and Sunday (90,699) are the quietest. The five lowest days are all public holidays or next to one: 2 January (62,779), 29 May, Memorial Day (72,636), 1 January (73,213), 20 February, Presidents' Day (76,594) and 16 January, Martin Luther King Jr. Day (76,867). The highest is Thursday 18 May (130,504).
- **Hour of day, weekday vs weekend** (`hour_of_day_S2.png`): weekday pickups climb from about 330 per hour at 04:00 to a peak of about 7,900 in the 18:00 hour. Weekend demand peaks at about 6,300 in the 17:00 hour and stays high late at night: about 5,300 in the midnight hour, against about 2,000 on weekdays. This supports the hour-of-day and day-of-week features.
- **Zone-hour distribution** (`zone_hour_distribution_S2.png`): 64.4% of examples have zero pickups, and 6.1% have more than 100. The median is 0, the mean is 16.6 and the maximum is 690. Demand is highly skewed.
- **Busiest zones** (`top_zones_S2.png`): the 10 busiest zones account for 39.0% of pickups. In order, they are JFK Airport, Upper East Side South, Midtown Center, Upper East Side North, Midtown East, Penn Station/Madison Sq West, LaGuardia Airport, Lincoln Square East, Times Sq/Theatre District and Murray Hill. Manhattan as a whole has 89.8% of pickups.

These patterns explain the choice of features (lags at 1, 24 and 168 hours capture the daily and weekly cycles) and the choice of baseline (same hour last week).

---

## 9. Reproducibility

- **Code:** GitHub repository https://github.com/2026776667/dsc769-taxi-pipeline, commit ID recorded in Table 9.1 of the group report. All settings (months, cleaning thresholds, Spark settings, P1/P2, model settings) are in `src/config.py`.
- **Data:** downloaded by `src/download_data.py` from the TLC website. The manifest records URL, retrieval date, size and SHA-256. Raw files are unchanged. Outputs are in the group Google Drive https://drive.google.com/drive/folders/1gMgFLVh13XFLmkCh4giYlroGRYYviiPP.
- **Environment:** Google Colab CPU runtime, Intel Xeon at 2.20 GHz, 2 cores, 12.7 GB RAM. Python 3.13.18, Spark 4.2.1, Java 21.0.13.1 (benchmark session, 21 December 2026). Spark runs in local mode with 8 GB driver memory, session time zone UTC and AQE off. Everything is recorded in `logs/environment*.json`.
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
