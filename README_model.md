# Member D — Model experiment

Run `notebooks/03_model_experiment_colab.ipynb` in Colab, top to bottom. It uses `src/model.py`, and its settings are at the end of `src/config.py`.

## Design

| Item | Choice | Why |
|---|---|---|
| Input | `final/S2/P1/model_input`: the pipeline's saved file, read directly | The PDF requires the model to use the pipeline output |
| Split | By **target hour**: train Jan–Apr, validation May, test June 2023 | Chronological, so the model never trains on hours later than the ones it is tested on |
| Baseline | Same hour last week (`pickups_t_minus_168`). If unknown, then same hour yesterday, then last hour, then the training mean | Taxi demand repeats weekly, so this is a fair, hard-to-beat simple forecast |
| Trained model | Spark ML random forest, with 40 trees, subsampling 0.8, a third of the features per split, and seed 42 | Handles non-linear patterns and mixed features, needs no scaling, and runs in Spark on the pipeline output |
| Setting compared | `maxDepth` = 6 vs 12 | Controls model complexity: shallow trees may underfit, deep trees may overfit |
| Selection | Lowest **validation MAE** | The test set is not used to choose anything |
| Test | The chosen model only, scored once | As the PDF requires |
| Metrics | MAE, RMSE, training time, prediction time | MAE = average miss in pickups; RMSE punishes large misses more |

**Features (18):**
- Pickups 1, 2, 3, 24 and 168 hours before the target hour
- 3 h and 24 h rolling means, and how many hours in each window had data
- 24 h average trip miles, minutes and fare, plus a flag for whether the zone had any trips in the last 24 h
- Target hour of day, day of week and weekend flag
- Borough and service zone, as categories

**Leakage protection:**
- Median imputation and category indexing are steps of one Spark ML Pipeline, fitted on **training rows only**.
- The zone-busyness groups used in the error analysis also come from training rows only.
- `checks.split_check` confirms that every example is in one split only, and that no earlier split's target hour falls after the next split's first forecast hour.

## Outputs (`outputs/logs/model/` unless stated)

| File | Report use |
|---|---|
| `model_experiment.json` | Everything: split check, rows and target mean per split, all metrics, timings, chosen depth, feature importances, save/reload result |
| `results.csv` | Main results table: baseline vs each depth on train / validation, and chosen model vs baseline on test |
| `test_metrics.png` | Figure: test MAE and RMSE, baseline vs model |
| `feature_importances.csv` | Which inputs the forest relied on |
| `errors_by_hour.csv`, `errors_by_zone_volume.csv`, `errors_by_date.csv`, `errors_largest_errors.csv` | Error analysis |
| `error_by_hour.png`, `zone_161_week.png` | Error pattern figure; actual vs predicted for one zone |
| `outputs/models/rf_maxdepth_<d>/` | The saved Spark model |
| `outputs/final/S2/test_predictions/` | Test predictions (actual, baseline, model) for each zone-hour |

## Writing the Model Experiment section (Section 6)

1. **Setup:** describe the task, split dates and row counts (`target_by_split`), the baseline, the model and its fixed settings, the `maxDepth` values, the selection rule and the metrics.
2. **Results:** the results table and the test chart. Say clearly whether the model beats the baseline on test, and by how much, e.g. "MAE fell from X to Y pickups per zone-hour (Z% lower)". Use your real numbers.
3. **Setting effect:** compare depth 6 vs 12 on validation. Use the train-vs-validation gap to discuss under- or overfitting, and compare training time, since deeper trees take longer.
4. **Error pattern:** describe at least one pattern from the error tables. For example:
   - Errors are largest in the busiest hours and zones, because absolute errors grow with volume.
   - A holiday (Juneteenth, Mon 19 June) or an unusual day has higher error.
   - The baseline does worst at certain hours.
5. **Save and reload:** report the held-out case, its actual pickups, and the prediction before and after reloading (they should be identical).
6. **Limits:**
   - One test month, with no holidays in training similar to the test ones.
   - A random forest can't predict above values it saw in training.
   - Better accuracy does not by itself show any reduction in waiting time or empty cruising, so don't overclaim the SDG link.

## Possible extensions (optional)

- Refit the chosen setting on train + validation before the single test evaluation.
- Add a third `maxDepth` value, e.g. `[6, 10, 14]`, in `RF_MAX_DEPTH_VALUES`. This is cheap to add, but it costs more training time.
