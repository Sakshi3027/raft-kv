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

# read modes, 90% reads on 3 nodes (bench/reads.sh)
MODES = [("readindex", "ReadIndex"), ("lease", "lease"), ("follower", "follower"), ("follower-lease", "follower + lease")]
MODE_COLORS = ["#257de0", "#f47230", "#00b894", "#f2a600"]  # validated slots 1-4, in order
reads = {}
for path in glob.glob(os.path.join(HERE, "results", "reads", "*.json")):
    mode, c = os.path.basename(path)[:-5].rsplit("-", 1)
    reads[(mode, int(c[:-1]))] = json.load(open(path))
if reads:
    clients = sorted({c for _, c in reads})
    panels = [
        ("Throughput", "ops/sec (90% reads)", lambda r: r["total_ops_per_sec"], lambda v: f"{v / 1000:.1f}k"),
        ("p50 read latency", "milliseconds", lambda r: r["reads"]["p50_ms"], lambda v: f"{v:.1f}"),
    ]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.4), dpi=160)
    w = 0.19
    for ax, (title, ylabel, get, fmt) in zip(axes, panels):
        top = 0
        for i, ((mode, name), color) in enumerate(zip(MODES, MODE_COLORS)):
            xs = [ci + (i - 1.5) * (w + 0.01) for ci in range(len(clients))]
            ys = [get(reads[(mode, c)]) if (mode, c) in reads else 0 for c in clients]
            ax.bar(xs, ys, w, color=color, label=name, zorder=3)
            for x, y in zip(xs, ys):
                ax.text(x, y, fmt(y), ha="center", va="bottom", color=TEXT, fontsize=8.5, zorder=4)
            top = max(top, *ys)
        ax.set_ylim(0, top * 1.15)
        ax.set_xticks(range(len(clients)))
        ax.set_xticklabels([f"{c} clients" for c in clients])
        ax.set_title(title, loc="left", color=TEXT, fontsize=13, fontweight="bold", pad=10)
        ax.set_ylabel(ylabel, color=MUTED)
        ax.grid(axis="y", color=GRID, linewidth=1)
        ax.set_axisbelow(True)
        ax.tick_params(colors=MUTED, length=0)
        for side in ("top", "right", "left"):
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color("#cccccc")
        ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", ncol=4, frameon=False, fontsize=10, labelcolor=TEXT, bbox_to_anchor=(0.99, 1.0))
    fig.text(0.01, 0.01, "3 nodes on one 2 core VM, 90% reads, 128 byte values, median of 3 runs of 15s. "
             "followers share the same cores, so spreading reads can't add capacity here",
             color=MUTED, fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 0.93))
    out3 = os.path.join(HERE, "..", "docs", "images", "read-modes.png")
    fig.savefig(out3, facecolor="white")
    print("wrote", os.path.normpath(out3))

# multi-raft scale out (bench/scaleout.sh), each node capped at the same cpu
scale = []
for path in glob.glob(os.path.join(HERE, "results", "scaleout", "*.json")):
    scale.append(json.load(open(path)))
if scale:
    scale.sort(key=lambda r: (r["nodes"], r["groups"]))
    labels = [f"{r['nodes']} nodes\n{r['groups']} group{'s' if r['groups'] > 1 else ''}\n"
              + (f"{r['replicas']} replicas each" if r["replicas"] else "on every node") for r in scale]
    panels = [
        ("Throughput", "ops/sec (50% reads)", lambda r: r["total_ops_per_sec"], lambda v: f"{v:,.0f}"),
        ("p50 write latency", "milliseconds", lambda r: r["writes"]["p50_ms"], lambda v: f"{v:.0f} ms"),
    ]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.8), dpi=160)
    for ax, (title, ylabel, get, fmt) in zip(axes, panels):
        ys = [get(r) for r in scale]
        colors = ["#b3b3b3"] * (len(scale) - 1) + [COLORS[3]]  # highlight the scale out config
        ax.bar(range(len(scale)), ys, 0.55, color=colors, zorder=3)
        for x, y in enumerate(ys):
            ax.text(x, y, fmt(y), ha="center", va="bottom", color=TEXT, fontsize=10, zorder=4)
        ax.set_ylim(0, max(ys) * 1.15)
        ax.set_xticks(range(len(scale)))
        ax.set_xticklabels(labels, fontsize=9.5, color=TEXT)
        ax.set_title(title, loc="left", color=TEXT, fontsize=13, fontweight="bold", pad=10)
        ax.set_ylabel(ylabel, color=MUTED)
        ax.grid(axis="y", color=GRID, linewidth=1)
        ax.set_axisbelow(True)
        ax.tick_params(colors=MUTED, length=0)
        for side in ("top", "right", "left"):
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color("#cccccc")
        ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    cpus = scale[0]["cpus_per_node"]
    fig.text(0.01, 0.01, f"every node a Docker container capped at {cpus:g} cores, 64 clients, median of 3 runs of 15s. "
             "the load generator shares the same 2 core VM", color=MUTED, fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    out4 = os.path.join(HERE, "..", "docs", "images", "multi-raft.png")
    fig.savefig(out4, facecolor="white")
    print("wrote", os.path.normpath(out4))
