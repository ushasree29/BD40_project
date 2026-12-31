#!/usr/bin/env python3
"""Summarize a benchmark CSV and draw comparison charts."""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
KEYS = ["input", "algo", "mode"]
MODES = ["baseline", "fixed", "adaptive", "rebalance", "full", "sketch", "sketch-full"]
COLORS = ["#536278", "#4468a2", "#148477", "#a26b23", "#744d91", "#a34455", "#376c37"]
UNITS = {
    "total_s": "Application time (s)",
    "wall_s": "Spark process wall time (s)",
    "mean_iter_s": "Mean iteration time (s)",
    "peak_heap_mb": "Sampled peak driver heap (MiB)",
    "shuffle_mb": "Shuffle written (MiB)",
    "shuffle_read_mb": "Shuffle read (MiB)",
    "partition_search_s": "Partition planning time (s)",
    "partition_search_write_mb": "Partition planning shuffle written (MiB)",
    "max_lineage_age": "Longest uncheckpointed span (supersteps)",
    "success": "Fraction of attempts completed",
}


def summarize(input_file, out_dir):
    data = pd.read_csv(input_file, dtype={"success": str})
    success = data["success"].str.lower().map({"true": True, "false": False})
    if data.empty or success.isna().any():
        raise ValueError("Expected at least one row and a true/false success value on every row")
    data["success"] = success
    counts = data.groupby(KEYS)["success"].agg(attempts="size", succeeded="sum", success="mean")
    metrics = [metric for metric in [*UNITS, "checkpoints", "setup_s", "iterations"] if
               metric in data.columns and metric != "success"]
    for metric in metrics:
        data[metric] = pd.to_numeric(data[metric], errors="coerce")
    completed = data[data["success"]].groupby(KEYS)[metrics].median()
    summary = counts.join(completed).reset_index()
    out_dir.mkdir(parents=True, exist_ok=True)
    summary.to_csv(out_dir / "summary.csv", index=False)
    failures = data[~data["success"]].groupby([*KEYS, "error"], dropna=False).size()
    failures.rename("count").reset_index().to_csv(out_dir / "failures.csv", index=False)

    inputs = summary["input"].drop_duplicates()
    names = inputs.map(lambda inp: Path(inp).name)
    labels_by_input = dict(zip(inputs, names.where(~names.duplicated(keep=False), inputs)))
    labels = summary["input"].map(labels_by_input) + " / " + summary["algo"]
    for metric, label in UNITS.items():
        if metric not in summary or summary[metric].isna().all():
            continue
        chart = summary.assign(workload=labels).pivot(index="workload", columns="mode", values=metric)
        modes = [mode for mode in MODES if mode in chart.columns]
        colors = [COLORS[MODES.index(mode)] for mode in modes]
        fig, ax = plt.subplots(figsize=(max(7.5, len(chart) * 1.45), 4.6), layout="constrained")
        chart[modes].plot.bar(ax=ax, color=colors, rot=25, width=0.78)
        ax.set_ylabel(label)
        ax.set_xlabel("")
        ax.set_axisbelow(True)
        ax.grid(axis="y", alpha=0.2)
        ax.spines[["top", "right"]].set_visible(False)
        ax.legend(ncol=len(modes), loc="lower center", bbox_to_anchor=(0.5, 1.01), frameon=False)
        if metric == "success":
            ax.set_ylim(0, 1.05)
        fig.savefig(out_dir / f"{metric}.png", dpi=160)
        plt.close(fig)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "results" / "local" / "results.csv")
    parser.add_argument("--out-dir", type=Path)
    args = parser.parse_args()
    print(summarize(args.input, args.out_dir or args.input.parent).round(3).to_string(index=False))
