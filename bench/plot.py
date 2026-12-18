"""turns bench/results/*.json into docs/images/benchmarks.png

    python3 bench/plot.py
"""
import glob
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "docs", "images", "benchmarks.png")
COLORS = {3: "#257de0", 5: "#f47230"}  # validated categorical slots 1 and 2
TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"

runs = {}
for path in glob.glob(os.path.join(HERE, "results", "*.json")):
    r = json.load(open(path))
    runs.setdefault(r["nodes"], []).append(r)
for n in runs:
    runs[n].sort(key=lambda r: r["clients"])

panels = [
    ("Throughput", "ops/sec (reads + writes)", lambda r: r["total_ops_per_sec"], "{:,.0f}"),
    ("p99 write latency", "milliseconds", lambda r: r["writes"]["p99_ms"], "{:.0f} ms"),
]

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11})
fig, axes = plt.subplots(1, 2, figsize=(11, 4.4), dpi=160)
for ax, (title, ylabel, get, fmt) in zip(axes, panels):
    for n in sorted(runs):
        xs = [r["clients"] for r in runs[n]]
        ys = [get(r) for r in runs[n]]
        ax.plot(xs, ys, color=COLORS[n], linewidth=2, marker="o", markersize=7,
                markeredgecolor="white", markeredgewidth=2, label=f"{n} nodes", zorder=3)
        ax.annotate(f"{n} nodes", (xs[-1], ys[-1]), xytext=(8, 0), textcoords="offset points",
                    va="center", color=TEXT, fontsize=10)
    ax.set_xscale("log", base=2)
    ax.set_xticks([4, 16, 64])
    ax.set_xticklabels(["4", "16", "64"])
    ax.set_xlim(3.2, 110)
    ax.set_ylim(bottom=0)
    ax.set_title(title, loc="left", color=TEXT, fontsize=13, fontweight="bold", pad=10)
    ax.set_xlabel("concurrent clients", color=MUTED)
    ax.set_ylabel(ylabel, color=MUTED)
    ax.grid(axis="y", color=GRID, linewidth=1)
    ax.tick_params(colors=MUTED, length=0)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color("#cccccc")
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))

fig.text(0.01, 0.01, "all nodes on one 2 core VM, synced writes to disk, 50% reads, 128 byte values, 15s per run",
         color=MUTED, fontsize=9)
fig.tight_layout(rect=(0, 0.04, 1, 1))
fig.savefig(OUT, facecolor="white")
print("wrote", os.path.normpath(OUT))
