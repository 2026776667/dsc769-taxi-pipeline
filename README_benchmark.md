# Member C — Correctness checks and pipeline benchmark

Run `notebooks/02_checks_and_benchmark_colab.ipynb` in Colab, top to bottom. The pipeline from notebook 01 must already work.

| File | What it does |
|---|---|
| `src/checks.py` | Hand-checked examples, feature trace, rerun check, full-output equivalence, split check |
| `src/benchmark.py` | Runs the 12 measured runs, then builds the summary tables, speedup, plan and stage evidence, and charts |

## Before running the benchmark

- **Use one Colab runtime for the whole benchmark.** Keep the default CPU runtime, keep the tab open, and run nothing else in it.
- **If the runtime disconnects, rerun the whole benchmark.** A new runtime can be a different machine, so the timings wouldn't be comparable.
- **Do the pilot first (section 3).** If two runs of the same config differ by more than about 20%, look for the cause before starting the 12 runs.

## What each step produces (`outputs/logs/`)

| Step | File(s) | Report section |
|---|---|---|
| Hand-checked examples | `checks/unit_checks.csv` | 4: independently checked examples (expected vs actual) |
| Feature trace | `checks/feature_trace.json` | 4: leakage check, with one example traced to its earlier hours |
| Rerun check | `checks/rerun_check_S1.json` | 4: rerun gives identical output, nothing appended |
| Plan evidence | `benchmark/plan_evidence.json`, `plans/plan_<size>_<cfg>.txt` | 5 Discussion: proves the intended execution difference |
| Pilot | `benchmark/pilot_runs.json` | 5 Setup: timing stability checked on real data |
| 12 runs + warm-ups | `benchmark/runs.json`, `timed_runs/*.json`, `benchmark/failures.json` | 5 Results, plus every individual timing |
| Summary tables | `benchmark/runs.csv`, `summary.csv`, `speedup.csv` | 5 Results: the four required measures |
| Charts | `benchmark/execution_time.png`, `throughput.png` | 5 Results: figures |
| Equivalence | `benchmark/equivalence.json` | 4 and 5: P1 and P2 outputs logically identical |
| Stage evidence | `benchmark/stage_evidence.json` | 5 Discussion: task counts of completed stages (200 vs 8) |
| Environment | `environment_benchmark_start.json`, `..._end.json` | 5 Setup: hardware, versions, Spark settings |
| Protocol | `benchmark/protocol.json` | 5 Setup: timing boundary, cache policy, run order |

## How the four required measures are calculated

| Measure | Calculation | Where |
|---|---|---|
| Execution time | Seconds from reading the source files to finishing writing the model input. Reported for each run, plus the median of 3 | `runs.csv`, `summary.csv` (`median_s`) |
| Throughput | Raw input trip rows ÷ that run's seconds | `runs.csv`, `summary.csv` (`median_throughput`) |
| Speedup | Median P1 time ÷ median P2 time, at the same size. Above 1 means P2 was faster | `speedup.csv` |
| Runtime variation | Minimum and maximum of the 3 runs | `summary.csv` (`min_s`, `max_s`, `range_s`) |

## Equivalence rule

Two outputs count as equivalent only if all of the following hold:
- The schemas are the same.
- The row counts are the same.
- No `example_id` is duplicated, and no key appears on one side only.
- Integer, string, time and boolean columns match exactly. This includes the target.
- Floating-point columns (rolling means and 24 h averages) match within **1e-9 absolute + 1e-9 relative**.

The tolerance is needed because summing the same numbers across 200 vs 8 partitions can round differently in the last digits. Matching row counts alone is not enough, and the PDF says so.

If any check fails, **don't report the timings**. Find the cause first.

## Writing the Pipeline Experiment section (Section 5)

**Setup paragraph:**
- **Hypothesis:** on a 2-core Colab runtime, 200 shuffle partitions create many tiny tasks whose scheduling overhead outweighs any parallel benefit. P2 (8 partitions) should therefore be faster at both sizes, with a smaller relative gain at S2, where each task has more work.
- **Changed factor:** `spark.sql.shuffle.partitions`, 200 vs 8. AQE is off in both configs.
- **Affected operations:** the shuffles in the hourly aggregation, the panel joins and the per-zone window.
- Then describe S1 and S2 (rows and bytes from `summary.csv`), the environment, the timing boundary, the cache policy, the warm-up, and the alternating run order (`protocol.json`).

**Results:** the runs table, the summary table, the speedup table and the two charts.

**Discussion:**
- Compare P1 and P2 at each size, and say how the gap changes from S1 to S2.
- Point to `plan_evidence.json` and `stage_evidence.json` as proof that the partition count actually changed.
- Use the variation (min/max) to say whether the difference is larger than the run-to-run noise.
- If P2 is *not* faster, report it honestly and explain possible reasons. For example, 8 partitions could mean fewer, larger tasks that use less parallelism, or memory pressure at S2. The PDF accepts a slower result.
- Two sizes on one machine don't show how the pipeline would scale on a cluster, so don't claim that.

## For the modelling member

`checks.split_check(split_df)` checks a split table with the columns `example_id`, `split` (train / validation / test), `forecast_origin_hour` and `target_hour`. It confirms that:
- every example is in exactly one split, and
- no earlier split's target hour falls after the next split's first forecast hour.

Run it on the final split and save the result for report Section 4.
