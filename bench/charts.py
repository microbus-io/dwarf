"""Charts for https://docs.dwarf.run/performance/benchmark/ (the local dialect comparison). The cloud page's charts are drawn by
bench/charts_cloud.py.

Run from the repo root with matplotlib available:
    python3 -m venv tmp/viz && tmp/viz/bin/pip install matplotlib && tmp/viz/bin/python bench/charts.py
"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker

# Reference palette (dataviz skill), fixed slot order 1-4; text/surface tokens.
S1, S2, S3, S4 = "#2a78d6", "#1baf7a", "#eda100", "#008300"
INK, INK2, MUTED = "#0b0b0b", "#52514e", "#8a8984"
SURFACE, GRID = "#fcfcfb", "#e8e7e3"

plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE,
    "text.color": INK, "axes.edgecolor": MUTED,
    "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.spines.top": False, "axes.spines.right": False,
    "font.size": 11, "axes.titlesize": 13, "axes.titleweight": "bold",
    "axes.titlelocation": "left",
})
OUT = "../cloudflarepages/docs.dwarf.run/content/performance"

def finish(fig, ax, path, **layout):
    fig.tight_layout(**layout)
    fig.savefig(path, dpi=200, facecolor=SURFACE, bbox_inches="tight")
    plt.close(fig)
    print("wrote", path)

# ---- 6. Local dialect comparison (https://docs.dwarf.run/performance/benchmark/) ----
# Medians of three rounds from bench/results/20261128-1056-dialects2/ (gitignored; its CLAUDE.md holds every arm):
# `linear`, 128 closed-loop submitters, one shard, 3-minute windows, each database alone in Docker's VM with the bench
# beside it. Transcribed here so the chart redraws without the artifacts.
DBS = ["PostgreSQL", "MariaDB", "MySQL", "SQLite, file", "SQLite, memory", "SQL Server\n(Azure SQL Edge, 4 cores)"]
STEPS = {                        # payload -> steps/s per database, in DBS order
    "No payload":         [5964, 3909, 3023, 1649, 1620, 1136],
    "8 KB of JSON a step": [1327, 1591, 1515, 989, 1170, 729],
}
fig, axes = plt.subplots(1, 2, figsize=(10, 4.4), sharey=True)
for ax, (payload, color) in zip(axes, [("No payload", S1), ("8 KB of JSON a step", S2)]):
    vals = STEPS[payload]
    ys = range(len(DBS))
    bars = ax.barh(list(ys), vals, height=0.62, color=color, zorder=2)
    for b, v in zip(bars, vals):
        ax.annotate(f"{v:,}", (v, b.get_y() + b.get_height() / 2), xytext=(4, 0),
                    textcoords="offset points", va="center", color=INK, fontsize=9.5)
    ax.set_title(payload)
    ax.set_xlabel("steps / second")
    ax.set_xlim(0, max(vals) * 1.18)
    ax.xaxis.set_major_locator(matplotlib.ticker.MaxNLocator(4))
    ax.xaxis.set_major_formatter(matplotlib.ticker.StrMethodFormatter("{x:,.0f}"))
    ax.grid(axis="y", visible=False)
axes[0].set_yticks(list(range(len(DBS))))
axes[0].set_yticklabels(DBS)
axes[0].invert_yaxis()
fig.suptitle("Steps per second by database (laptop, median of three runs)", x=0.01, ha="left",
             fontsize=13, fontweight="bold", color=INK)
finish(fig, axes[0], f"{OUT}/benchmark-dialects.png", w_pad=3)
