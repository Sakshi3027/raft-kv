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

fig.text(0.01, 0.01, "all nodes on one 2 core VM, synced writes to disk, 50% reads, 128 byte values, median of 3 runs of 15s",
         color=MUTED, fontsize=9)
fig.tight_layout(rect=(0, 0.04, 1, 1))
fig.savefig(OUT, facecolor="white")
print("wrote", os.path.normpath(OUT))

# before vs after batching + group commit, throughput only
before = {}
for path in glob.glob(os.path.join(HERE, "results", "before-batching", "*.json")):
    r = json.load(open(path))
    before[(r["nodes"], r["clients"])] = r["total_ops_per_sec"]
if before:
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2), dpi=160, sharey=True)
    for ax, n in zip(axes, sorted(runs)):
        xs = [r["clients"] for r in runs[n]]
        after_ys = [r["total_ops_per_sec"] for r in runs[n]]
        before_ys = [before.get((n, c), 0) for c in xs]
        pos = range(len(xs))
        w = 0.36
        ax.bar([p - w / 2 - 0.01 for p in pos], before_ys, w, color="#b3b3b3", label="before")
        ax.bar([p + w / 2 + 0.01 for p in pos], after_ys, w, color=COLORS[n], label="after batching + group commit")
        for p, b, a in zip(pos, before_ys, after_ys):
            if b:
                ax.text(p + w / 2 + 0.01, a + 60, f"{(a / b - 1) * 100:+.0f}%", ha="center", color=TEXT, fontsize=10)
        ax.set_xticks(list(pos))
        ax.set_xticklabels([str(x) for x in xs])
        ax.set_xlabel("concurrent clients", color=MUTED)
        ax.set_title(f"{n} nodes", loc="left", color=TEXT, fontsize=13, fontweight="bold", pad=10)
        ax.grid(axis="y", color=GRID, linewidth=1)
        ax.set_axisbelow(True)
        ax.tick_params(colors=MUTED, length=0)
        for side in ("top", "right", "left"):
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color("#cccccc")
        ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    for ax in axes:
        ax.set_ylim(0, max(max(before.values()), max(r["total_ops_per_sec"] for rs in runs.values() for r in rs)) * 1.15)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend([handles[0]], ["before"], loc="upper right", frameon=False, fontsize=10, labelcolor=TEXT, bbox_to_anchor=(0.99, 1.0))
    axes[0].set_ylabel("ops/sec (reads + writes)", color=MUTED)
    fig.text(0.01, 0.01, "same VM, same settings, median of 3 runs each", color=MUTED, fontsize=9)
    fig.text(0.99, 0.905, "colored = after batching + group commit", ha="right", color=MUTED, fontsize=9.5)
    fig.tight_layout(rect=(0, 0.04, 1, 0.93))
    out2 = os.path.join(HERE, "..", "docs", "images", "batching-before-after.png")
    fig.savefig(out2, facecolor="white")
    print("wrote", os.path.normpath(out2))
