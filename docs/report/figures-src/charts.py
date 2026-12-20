"""Hai biểu đồ của report (matplotlib): độ trễ speed layer và thời gian job batch.

Số liệu chép từ Table tab:speed-latency (impl-speed.tex)
và Table tab:batch-cluster (impl-batch.tex).
Hình vẽ đúng cỡ \\textwidth (6,3 inch) nên chữ 8 pt giữ nguyên 8 pt trên trang.
"""

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from common import OUT

TEXT, MUTED, GRID = "#191919", "#666666", "#E3E3E3"
plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 8,
        "axes.edgecolor": "#B0B0B0",
        "axes.linewidth": 0.6,
        "axes.labelcolor": TEXT,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "text.color": TEXT,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "legend.frameon": False,
        "pdf.fonttype": 42,
        "savefig.dpi": 300,
    }
)


def save(fig, name):
    for ext in ("pdf", "png"):
        fig.savefig(OUT / f"{name}.{ext}", bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def latency():
    runs = [
        "Run C\n10 cert/s\ntrigger 10 s",
        "Run B\n30 cert/s\ntrigger 10 s",
        "Run A\n100 cert/s\ntrigger 10 s",
        "Run D\n10 cert/s\ntrigger 2 s",
    ]
    pct = {
        "p50 (median)": [12.0, 17.0, 66.8, 24.6],
        "p95": [16.9, 26.7, 94.6, 86.1],
        "p99": [17.8, 29.4, 99.7, 94.2],
    }
    colours = ["#A9CBF2", "#4F95E6", "#1A5FB0"]  # một sắc xanh, nhạt -> đậm theo phân vị
    fig, ax = plt.subplots(figsize=(6.3, 2.35))
    x = np.arange(len(runs))
    w = 0.26
    for i, (name, vals) in enumerate(pct.items()):
        bars = ax.bar(
            x + (i - 1) * w,
            vals,
            w,
            label=name,
            color=colours[i],
            edgecolor="white",
            linewidth=1.0,
            zorder=3,
        )
        ax.bar_label(bars, labels=[f"{v:.1f}" for v in vals], padding=1.5, fontsize=7, color=TEXT)
    ax.set_xticks(x, runs)
    ax.tick_params(axis="x", length=0, labelcolor=TEXT)
    ax.set_ylabel("end-to-end latency (s)")
    ax.set_ylim(0, 112)
    ax.yaxis.grid(True, color=GRID, linewidth=0.6, zorder=0)
    ax.legend(ncol=3, loc="upper left", fontsize=7.5, handlelength=1.2, columnspacing=1.2)
    save(fig, "chart-latency")


def batch():
    steps = ["batch_features", "batch_gold", "batch_graph"]
    kind = [353, 71, 116]
    vms = [1816, 345, 548]
    fig, ax = plt.subplots(figsize=(6.3, 1.75))
    y = np.arange(len(steps))[::-1]
    h = 0.36
    b1 = ax.barh(
        y + h / 2,
        kind,
        h,
        color="#257DE0",
        edgecolor="white",
        linewidth=1.0,
        zorder=3,
        label="single node (kind), 12 December 2026",
    )
    b2 = ax.barh(
        y - h / 2,
        vms,
        h,
        color="#F47230",
        edgecolor="white",
        linewidth=1.0,
        zorder=3,
        label="three VMs (k3s, PROFILE=lite)",
    )
    ax.bar_label(b1, labels=[f"{v:,} s" for v in kind], padding=2, fontsize=7)
    ax.bar_label(
        b2,
        labels=[f"{v:,} s  (\u00d7{v / k:.1f})" for v, k in zip(vms, kind, strict=False)],
        padding=2,
        fontsize=7,
    )
    ax.set_yticks(y, steps, fontfamily="DejaVu Sans Mono")
    ax.tick_params(axis="y", length=0, labelcolor=TEXT)
    ax.set_xlabel("step duration (s), one run each")
    ax.set_xlim(0, 2300)
    ax.xaxis.grid(True, color=GRID, linewidth=0.6, zorder=0)
    ax.legend(loc="lower right", fontsize=7.5, handlelength=1.2)
    save(fig, "chart-batch")


if __name__ == "__main__":
    latency()
    batch()
