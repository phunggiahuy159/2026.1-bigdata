"""Charts of the defense slides (matplotlib), written to docs/slides/latex/figures/.

Every number is copied from the report (docs/report/latex/sections/) or from docs/benchmarks/; the
comment above each function names the table. Each figure is drawn close to the size it has on the
slide (16:9 page, 160 x 90 mm), so 9 pt in the figure is about 9 pt on the slide.

Colours follow docs/report/figures-src/charts.py: blue for the result that matters, grey for
baselines and context, orange only where the report charts already use it (the three VMs).
"""

import subprocess
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from matplotlib import font_manager

OUT = Path(__file__).resolve().parent.parent / "latex" / "figures"

TEXT, MUTED, GRID = "#191919", "#666666", "#E3E3E3"
BLUE, BLUE_DARK, BLUE_MID = "#257DE0", "#1A5FB0", "#4F95E6"
ORANGE = "#F47230"
GREY, GREY_DARK = "#C3C8CF", "#8F969F"
MONO = "DejaVu Sans Mono"


def _font() -> str:
    """TeX Gyre Heros (the slide font) if TeX can find it, else DejaVu Sans."""
    found = []
    for name in ("texgyreheros-regular.otf", "texgyreheros-bold.otf"):
        try:
            path = subprocess.run(
                ["kpsewhich", name], capture_output=True, text=True, check=False
            ).stdout.strip()
        except FileNotFoundError:
            path = ""
        if path:
            font_manager.fontManager.addfont(path)
            found.append(path)
    return "TeX Gyre Heros" if len(found) == 2 else "DejaVu Sans"


plt.rcParams.update(
    {
        "font.family": _font(),
        "font.size": 9,
        "axes.edgecolor": "#B0B0B0",
        "axes.linewidth": 0.6,
        "axes.labelcolor": TEXT,
        "axes.titlesize": 9.5,
        "axes.titleweight": "bold",
        "axes.titlelocation": "left",
        "axes.titlepad": 4,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "xtick.labelcolor": TEXT,
        "ytick.labelcolor": TEXT,
        "text.color": TEXT,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "legend.frameon": False,
        "pdf.fonttype": 42,
        "savefig.dpi": 300,
    }
)


def save(fig, name: str) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT / f"{name}.pdf", bbox_inches="tight", pad_inches=0.02)
    plt.close(fig)


def bare_y(ax) -> None:
    """Hide the y axis when every bar carries its value."""
    ax.spines["left"].set_visible(False)
    ax.set_yticks([])
    ax.tick_params(axis="x", length=0)


# Table tab:speed-watermark (impl-speed.tex), docs/benchmarks/streaming.md
def watermark() -> None:
    labels = ["1 min", "5 min", "15 min"]
    panels = [
        ("Late rows dropped", [4.46, 2.17, 0.23], "{:.2f}%"),
        ("Window emit lag, p50", [58, 297, 899], "{:,.0f} s"),
        ("State memory, max", [70.5, 230.4, 304.5], "{:.1f} MB"),
    ]
    fig, axes = plt.subplots(1, 3, figsize=(5.55, 1.62))
    x = np.arange(3)
    for ax, (title, vals, fmt) in zip(axes, panels, strict=True):
        bars = ax.bar(x, vals, 0.62, color=[GREY, BLUE, GREY], edgecolor="white", zorder=3)
        ax.bar_label(bars, labels=[fmt.format(v) for v in vals], padding=2, fontsize=9)
        ax.set_xticks(x, labels)
        ax.set_ylim(0, max(vals) * 1.22)
        ax.set_title(title, fontsize=9)
        bare_y(ax)
        tick = ax.get_xticklabels()[1]
        tick.set_fontweight("bold")
        tick.set_color(BLUE_DARK)
    fig.subplots_adjust(wspace=0.18)
    save(fig, "sl-watermark")


# Table tab:speed-latency (impl-speed.tex), docs/benchmarks/streaming.md; p99 left out for clarity
def latency() -> None:
    runs = ["10/s", "30/s", "100/s", "10/s,\n2 s trigger"]
    p50 = [12.0, 17.0, 66.8, 24.6]
    p95 = [16.9, 26.7, 94.6, 86.1]
    fig, ax = plt.subplots(figsize=(3.45, 2.2))
    x = np.arange(len(runs))
    w = 0.36
    c50 = [BLUE_MID, BLUE_MID, BLUE_MID, GREY]
    c95 = [BLUE_DARK, BLUE_DARK, BLUE_DARK, GREY_DARK]
    b1 = ax.bar(x - w / 2, p50, w, color=c50, edgecolor="white", linewidth=1, zorder=3)
    b2 = ax.bar(x + w / 2, p95, w, color=c95, edgecolor="white", linewidth=1, zorder=3)
    ax.bar_label(b1, labels=[f"{v:.0f}" for v in p50], padding=1.5, fontsize=8.5)
    ax.bar_label(b2, labels=[f"{v:.0f}" for v in p95], padding=1.5, fontsize=8.5)
    ax.set_xticks(x, runs)
    ax.tick_params(axis="x", length=0)
    ax.set_ylabel("certificate to alert (s)")
    ax.set_ylim(0, 118)
    ax.set_yticks([0, 20, 40, 60, 80, 100])
    ax.yaxis.grid(True, color=GRID, linewidth=0.6, zorder=0)
    ax.set_xlabel("input rate (certificates/s); trigger 10 s unless noted", color=MUTED)
    handles = [
        plt.Rectangle((0, 0), 1, 1, color=BLUE_MID),
        plt.Rectangle((0, 0), 1, 1, color=BLUE_DARK),
    ]
    ax.legend(handles, ["p50", "p95"], loc="upper left", ncol=2, handlelength=1.0, fontsize=8.5)
    ax.annotate(
        "overloaded:\nqueueing",
        xy=(2 - w, 60),
        xytext=(1.05, 70),
        fontsize=8.5,
        color=MUTED,
        ha="center",
        arrowprops={"arrowstyle": "-", "color": MUTED, "lw": 0.6},
    )
    ax.text(3, 100, "ran once,\ncause not found", fontsize=8.5, color=MUTED, ha="center")
    save(fig, "sl-latency")


# Table tab:batch-bench (impl-batch.tex), docs/benchmarks/batch.md section B
def sparkopt() -> None:
    # (title, (baseline, optimised), median seconds, shuffle written or files read per bar)
    panels = [
        ("Join strategy", ("sort-merge", "broadcast"), (1.79, 0.47), ("26.7 MB", "0.1 MB")),
        ("Bucketing", ("no buckets", "bucket(32)"), (1.04, 0.53), ("12.1 MB", "0.1 MB")),
        (
            "Partition pruning",
            ("unpartitioned", "days(cert_ts)"),
            (0.16, 0.08),
            ("32/32 files", "1/14 files"),
        ),
        ("Caching, three actions", ("no cache", "cache()"), (6.83, 0.54), ("109.9 MB", "0 MB")),
    ]
    fig, axes = plt.subplots(
        2, 2, figsize=(5.55, 2.2), gridspec_kw={"hspace": 0.75, "wspace": 0.62}
    )
    for ax, (title, names, vals, extra) in zip(axes.flat, panels, strict=True):
        y = [1, 0]
        bars = ax.barh(y, vals, 0.66, color=[GREY, BLUE], edgecolor="white", zorder=3)
        ax.bar_label(
            bars,
            labels=[f"{v:.2f} s \u00b7 {e}" for v, e in zip(vals, extra, strict=True)],
            padding=3,
            fontsize=8.5,
        )
        ax.set_yticks(y, names, fontsize=8.5)
        ax.set_xlim(0, vals[0] * 2.05)
        ax.set_ylim(-0.6, 1.6)
        ax.set_title(f"{title}: {vals[0] / vals[1]:.1f}\u00d7 faster", fontsize=9)
        ax.spines["bottom"].set_visible(False)
        ax.set_xticks([])
        ax.tick_params(axis="y", length=0)
    save(fig, "sl-sparkopt")


# Table tab:ml-models (impl-ml-serving.tex), docs/benchmarks/ml.md; random = 62/35,559
def ml() -> None:
    rows = [
        ("random ranking", 62 / 35559, GREY_DARK),
        ("LR, no rule signals", 0.379, BLUE),
        ("LR, full features", 0.997, GREY),
        ("GBT, full features", 1.000, GREY),
    ]
    fig, ax = plt.subplots(figsize=(2.75, 2.15))
    y = np.arange(len(rows))[::-1]
    vals = [v for _, v, _ in rows]
    bars = ax.barh(y, vals, 0.6, color=[c for _, _, c in rows], edgecolor="white", zorder=3)
    labels = ["0.0017", "0.379 (\u2248220\u00d7 random)", "0.997", "1.000"]
    ax.bar_label(bars, labels=labels, padding=2.5, fontsize=9)
    ax.set_yticks(y, [n for n, _, _ in rows])
    ax.get_yticklabels()[1].set_fontweight("bold")
    ax.tick_params(axis="y", length=0)
    ax.set_xlim(0, 1.32)
    ax.set_xticks([0, 0.5, 1.0])
    ax.xaxis.grid(True, color=GRID, linewidth=0.6, zorder=0)
    ax.set_xlabel("PR-AUC on the test set (62 positives)")
    for yy in y[2:]:
        ax.text(0.03, yy, "leak check", va="center", fontsize=8.5, color=TEXT, zorder=4)
    save(fig, "sl-ml")


# Table tab:ml-sample (impl-ml-serving.tex), docs/benchmarks/ml.md "Labelled alert sample"
def alerts() -> None:
    fig, (a1, a2) = plt.subplots(
        2, 1, figsize=(2.75, 2.55), gridspec_kw={"height_ratios": [1, 1.25], "hspace": 0.95}
    )
    # stratum S: alert precision with 95% Wilson intervals
    est = [0.21, 0.42]
    lo = [0.15, 0.33]
    hi = [0.29, 0.51]
    names = ["phishing", "phishing or\nsuspicious"]
    y = np.array([1, 0])
    a1.errorbar(
        est,
        y,
        xerr=[np.subtract(est, lo), np.subtract(hi, est)],
        fmt="o",
        color=BLUE,
        ecolor=BLUE,
        elinewidth=1.6,
        capsize=3,
        markersize=6,
        zorder=3,
    )
    for e, l_, h, yy in zip(est, lo, hi, y, strict=True):
        a1.text(h + 0.015, yy, f"{e:.2f}  ({l_:.2f}\u2013{h:.2f})", va="center", fontsize=8.5)
    a1.set_yticks(y, names)
    a1.set_ylim(-0.6, 1.6)
    a1.set_xlim(0, 0.8)
    a1.set_xticks([0, 0.2, 0.4, 0.6, 0.8])
    a1.tick_params(axis="y", length=0)
    a1.xaxis.grid(True, color=GRID, linewidth=0.6, zorder=0)
    a1.set_title("Precision of 120 random alerts", fontsize=9)
    # stratum B: average precision of each score against the labels
    rows = [
        ("random", 0.075, GREY_DARK),
        ("speed score", 0.107, BLUE),
        ("batch score", 0.089, BLUE),
    ]
    yb = np.arange(3)[::-1]
    bars = a2.barh(yb, [v for _, v, _ in rows], 0.62, color=[c for *_, c in rows], zorder=3)
    a2.bar_label(bars, labels=[f"{v:.3f}" for _, v, _ in rows], padding=2.5, fontsize=8.5)
    a2.set_yticks(yb, [n for n, _, _ in rows])
    a2.tick_params(axis="y", length=0)
    a2.set_xlim(0, 0.8)
    a2.set_xticks([0, 0.2, 0.4, 0.6, 0.8])
    a2.xaxis.grid(True, color=GRID, linewidth=0.6, zorder=0)
    a2.set_title("Average precision, 80 domains", fontsize=9)
    save(fig, "sl-alerts")


# Table tab:batch-cluster (impl-batch.tex), same numbers as chart-batch in the report
def batch() -> None:
    steps = ["features", "gold", "graph"]
    kind = [353, 71, 116]
    vms = [1816, 345, 548]
    fig, ax = plt.subplots(figsize=(2.75, 1.75))
    y = np.arange(len(steps))[::-1]
    h = 0.38
    b1 = ax.barh(y + h / 2, kind, h, color=BLUE, edgecolor="white", zorder=3, label="one kind node")
    b2 = ax.barh(y - h / 2, vms, h, color=ORANGE, edgecolor="white", zorder=3, label="three VMs")
    ax.bar_label(b1, labels=[f"{v:,} s" for v in kind], padding=2, fontsize=8.5)
    ax.bar_label(
        b2,
        labels=[f"{v:,} s (\u00d7{v / k:.1f})" for v, k in zip(vms, kind, strict=True)],
        padding=2,
        fontsize=8.5,
    )
    ax.set_yticks(y, steps, fontfamily=MONO, fontsize=8.5)
    ax.tick_params(axis="y", length=0)
    ax.set_xlim(0, 2900)
    ax.set_xticks([0, 1000, 2000])
    ax.xaxis.grid(True, color=GRID, linewidth=0.6, zorder=0)
    ax.set_xlabel("batch step duration (s), one run each")
    ax.legend(loc="lower right", fontsize=8.5, handlelength=1.0)
    save(fig, "sl-batch")


if __name__ == "__main__":
    watermark()
    latency()
    sparkopt()
    ml()
    alerts()
    batch()
