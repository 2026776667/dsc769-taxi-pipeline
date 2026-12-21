"""
DSC769 group project - controlled pipeline experiment (P1 vs P2)

Protocol (Section 3 of the project instructions):
  * per size: one UNMEASURED warm-up run of each config
  * then 3 rounds, alternating which config runs first:
        round 1: P1, P2    round 2: P2, P1    round 3: P1, P2
  * every run: fresh output folder, Spark cache cleared, full read -> prepare -> write
  * a failed run is logged, investigated and repeated until 3 valid runs exist per cell
  * 2 configs x 2 sizes x 3 runs = 12 measured runs

Then (untimed): full-output equivalence of P1 vs P2 at each size, plan and stage
evidence, summary tables and charts.

Usage from the notebook:
    import benchmark as B
    records, failures = B.run_benchmark(spark)
    tables = B.summarize(records)
"""
import json
import re
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as C  # noqa: E402
import pipeline as P  # noqa: E402

BENCH_DIR = C.OUT_DIR / "logs" / "benchmark"
RUN_ROOT = C.OUT_DIR / "runs"

# Chart colours: categorical slots 1 and 2 of the validated default palette
CONFIG_COLORS = {"P1": "#257de0", "P2": "#f47230"}
INK, INK_2, GRID = "#1f1f1f", "#5c5c5c", "#e6e6e6"


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _save(obj, name):
    BENCH_DIR.mkdir(parents=True, exist_ok=True)
    p = BENCH_DIR / name
    p.write_text(json.dumps(obj, indent=2, default=str))
    return p


def round_order(r, configs):
    """Round 1 and 3 run configs in the given order, round 2 reversed."""
    return list(configs) if r % 2 == 1 else list(configs)[::-1]


def run_benchmark(spark, sizes=("S1", "S2"), configs=("P1", "P2"), rounds=3, max_attempts=3):
    """Run the full protocol. Returns (records, failures); both are also saved as JSON."""
    records, failures = [], []
    started = _now()
    for size in sizes:
        P.input_files(size)                               # fail fast if data is missing
        for cfg in configs:                               # unmeasured warm-up
            print(f"--- warm-up {size} {cfg} (not measured)")
            rec = P.run_timed(spark, size, cfg, "warmup", out_root=RUN_ROOT)
            rec.update({"measured": False, "round": 0, "position": None, "attempt": 1})
            records.append(rec)
        for r in range(1, rounds + 1):
            for pos, cfg in enumerate(round_order(r, configs), start=1):
                for attempt in range(1, max_attempts + 1):
                    try:
                        rec = P.run_timed(spark, size, cfg, f"r{r}", out_root=RUN_ROOT)
                        rec.update({"measured": True, "round": r, "position": pos, "attempt": attempt})
                        records.append(rec)
                        break
                    except Exception as e:                # keep the failure log, then retry
                        failures.append({"size": size, "config": cfg, "round": r, "attempt": attempt,
                                         "time_utc": _now(), "error": repr(e),
                                         "traceback": traceback.format_exc()})
                        print(f"!!! {size} {cfg} r{r} attempt {attempt} failed: {e!r}")
                        _save(failures, "failures.json")
                        if attempt == max_attempts:
                            raise RuntimeError(f"{size} {cfg} r{r} failed {max_attempts} times; "
                                               "see failures.json") from e
                        time.sleep(5)
        _save(records, "runs.json")                       # saved after each size
        print(f"=== {size} done")
    _save(records, "runs.json")
    _save(failures, "failures.json")
    _save({"started_utc": started, "finished_utc": _now(), "sizes": list(sizes),
           "configs": {c: C.PIPELINE_CONFIGS[c] for c in configs},
           "common_conf": C.COMMON_SPARK_CONF, "rounds": rounds,
           "order": {f"round {r}": round_order(r, configs) for r in range(1, rounds + 1)},
           "timing_boundary": "from reading the source files to completion of writing the full "
                              "model input table; excludes download, Spark startup, input "
                              "statistics, output count, correctness checks and modelling",
           "cache_policy": "spark.catalog.clearCache() before every run; nothing persisted; "
                           "fresh output folder per run; OS file cache not controlled"},
          "protocol.json")
    return records, failures


def load_records():
    return json.loads((BENCH_DIR / "runs.json").read_text())


# ===========================================================================
# Summaries
# ===========================================================================
def summarize(records):
    """Per-run table, per-cell summary and speedup table (pandas DataFrames)."""
    import pandas as pd
    df = pd.DataFrame([r for r in records if r.get("measured")])
    runs = df[["size", "config", "round", "position", "attempt", "elapsed_s",
               "throughput_rows_per_s", "input_rows", "input_bytes", "output_rows"]] \
        .sort_values(["size", "config", "round"]).reset_index(drop=True)

    g = runs.groupby(["size", "config"])
    summary = g.agg(runs=("elapsed_s", "size"),
                    median_s=("elapsed_s", "median"),
                    min_s=("elapsed_s", "min"),
                    max_s=("elapsed_s", "max"),
                    median_throughput=("throughput_rows_per_s", "median"),
                    input_rows=("input_rows", "first"),
                    input_bytes=("input_bytes", "first"),
                    output_rows=("output_rows", "first"),
                    output_rows_consistent=("output_rows", lambda s: s.nunique() == 1)).reset_index()
    summary["range_s"] = summary["max_s"] - summary["min_s"]

    sp = []
    for size, part in summary.groupby("size"):
        med = dict(zip(part["config"], part["median_s"]))
        if "P1" in med and "P2" in med:
            s = med["P1"] / med["P2"]
            sp.append({"size": size, "median_P1_s": med["P1"], "median_P2_s": med["P2"],
                       "speedup_P1_over_P2": s,
                       "reading": "P2 faster" if s > 1 else ("P2 slower" if s < 1 else "no difference")})
    speedup = pd.DataFrame(sp)
    return {"runs": runs, "summary": summary.round(3), "speedup": speedup.round(3)}


def save_tables(tables):
    BENCH_DIR.mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        df.to_csv(BENCH_DIR / f"{name}.csv", index=False)
    return BENCH_DIR


# ===========================================================================
# Execution evidence
# ===========================================================================
def plan_evidence(spark, sizes=("S1", "S2")):
    """Save formatted plans and pull out the shuffle partition counts from them."""
    out = {}
    for size in sizes:
        paths = P.save_plans(spark, size)
        out[size] = {}
        for cfg, path in paths.items():
            text = Path(path).read_text()
            nums = [int(n) for n in re.findall(r"hashpartitioning\([^)]*?,\s*(\d+)\)", text)]
            out[size][cfg] = {"plan_file": path,
                              "hash_exchanges": text.count("Exchange hashpartitioning"),
                              "partition_counts_in_plan": sorted(set(nums))}
    _save(out, "plan_evidence.json")
    return out


def stage_evidence(records):
    """Task counts of the completed stages in each measured run (shuffle stages show N)."""
    out = {}
    for r in records:
        if not r.get("measured"):
            continue
        tasks = [s.get("tasks") for s in r.get("stages", []) if "tasks" in s]
        key = f"{r['size']} {r['config']}"
        out.setdefault(key, {"stage_task_counts_per_run": [], "stages_per_run": []})
        out[key]["stage_task_counts_per_run"].append(sorted(set(tasks)))
        out[key]["stages_per_run"].append(len(tasks))
    _save(out, "stage_evidence.json")
    return out


def equivalence(spark, sizes=("S1", "S2"), run="r1"):
    """Full-output equivalence of P1 vs P2 (and P1 run 1 vs run 2) at each size."""
    import checks as K
    out = {}
    for size in sizes:
        base = RUN_ROOT / size
        out[size] = {
            "P1_vs_P2": K.compare_outputs(spark, base / "P1" / run / "model_input",
                                          base / "P2" / run / "model_input"),
            "P1_r1_vs_P1_r2": K.compare_outputs(spark, base / "P1" / "r1" / "model_input",
                                                base / "P1" / "r2" / "model_input"),
        }
        print(f"{size}: P1 vs P2 equivalent = {out[size]['P1_vs_P2']['equivalent']}, "
              f"P1 repeat identical = {out[size]['P1_r1_vs_P1_r2']['equivalent']}")
    _save(out, "equivalence.json")
    return out


# ===========================================================================
# Charts (static PNGs for the report and slides)
# ===========================================================================
def _style(ax):
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(colors=INK_2, length=0)
    ax.yaxis.grid(True, color=GRID, linewidth=1)
    ax.set_axisbelow(True)


def plot_times(tables, path=None):
    """Median execution time per size and config; whiskers = min..max; dots = each run."""
    import matplotlib.pyplot as plt
    summ, runs = tables["summary"], tables["runs"]
    sizes = sorted(summ["size"].unique())
    configs = [c for c in ("P1", "P2") if c in set(summ["config"])]
    fig, ax = plt.subplots(figsize=(7.5, 4.5), dpi=150)
    width = 0.34
    for i, cfg in enumerate(configs):
        for j, size in enumerate(sizes):
            row = summ[(summ["size"] == size) & (summ["config"] == cfg)].iloc[0]
            x = j + (i - (len(configs) - 1) / 2) * (width + 0.04)
            ax.bar(x, row["median_s"], width, color=CONFIG_COLORS[cfg],
                   label=f"{cfg} ({C.PIPELINE_CONFIGS[cfg]['spark.sql.shuffle.partitions']} partitions)"
                   if j == 0 else None)
            ax.vlines(x, row["min_s"], row["max_s"], color=INK, linewidth=1.5)
            pts = runs[(runs["size"] == size) & (runs["config"] == cfg)]["elapsed_s"]
            ax.scatter([x] * len(pts), pts, s=18, color="white", edgecolor=INK, linewidth=1, zorder=3)
            ax.text(x, row["max_s"] * 1.02, f"{row['median_s']:.1f} s", ha="center", va="bottom",
                    fontsize=9, color=INK)
    ax.set_xticks(range(len(sizes)))
    ax.set_xticklabels([f"{s} ({len(C.SIZES[s])} months)" for s in sizes], color=INK)
    ax.set_ylim(0, summ["max_s"].max() * 1.3)           # headroom for labels and legend
    ax.set_ylabel("Execution time (s), lower is faster", color=INK_2)
    ax.set_title("Pipeline execution time: median of 3 runs (line = min to max, dots = runs)",
                 fontsize=10, color=INK, loc="left")
    _style(ax)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout()
    path = path or BENCH_DIR / "execution_time.png"
    fig.savefig(path)
    return fig, path


def plot_throughput(tables, path=None):
    """Median throughput (input rows per second) per size and config."""
    import matplotlib.pyplot as plt
    summ = tables["summary"]
    sizes = sorted(summ["size"].unique())
    configs = [c for c in ("P1", "P2") if c in set(summ["config"])]
    fig, ax = plt.subplots(figsize=(7.5, 4.0), dpi=150)
    width = 0.34
    for i, cfg in enumerate(configs):
        for j, size in enumerate(sizes):
            row = summ[(summ["size"] == size) & (summ["config"] == cfg)].iloc[0]
            x = j + (i - (len(configs) - 1) / 2) * (width + 0.04)
            ax.bar(x, row["median_throughput"], width, color=CONFIG_COLORS[cfg],
                   label=cfg if j == 0 else None)
            ax.text(x, row["median_throughput"] * 1.01, f"{row['median_throughput'] / 1e3:,.0f}k",
                    ha="center", va="bottom", fontsize=9, color=INK)
    ax.set_xticks(range(len(sizes)))
    ax.set_xticklabels(sizes, color=INK)
    ax.set_ylim(0, summ["median_throughput"].max() * 1.3)
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.set_ylabel("Input rows per second, higher is better", color=INK_2)
    ax.set_title("Throughput: median of 3 runs", fontsize=10, color=INK, loc="left")
    _style(ax)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout()
    path = path or BENCH_DIR / "throughput.png"
    fig.savefig(path)
    return fig, path
