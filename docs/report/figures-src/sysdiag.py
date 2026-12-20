"""System diagrams for the report and the slides, in one visual style (matplotlib, vector PDF).

Every diagram is laid out by hand in millimetres: layers are light panels, components are white
cards with the official logo and a short name, Kafka topics are amber cards, and arrows run
horizontally or vertically in one direction. Text sizes are in points, so a diagram drawn wider
(report) keeps the same text size and only gets more space. Logos come from the `diagrams` package
and icons/ (common.padded).

Fonts: TeX Gyre Heros (the slide font) and Latin Modern Mono for topic and table names, found with
kpsewhich; DejaVu fonts are used when TeX is not installed.
"""

from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import common
import matplotlib.pyplot as plt
import numpy as np
from matplotlib import font_manager
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch
from PIL import Image

MM = 1 / 25.4
TEXT, MUTED, EDGE, BORDER = "#1F2329", "#5F6B7A", "#4A5563", "#C3CAD4"
# panel fill and title colour of each layer
LAYER = {
    "ingest": ("#F2F4F7", "#4A5563"),
    "speed": ("#FDF0EB", "#B8471A"),
    "batch": ("#EDF3FC", "#1A5FB0"),
    "store": ("#F3EFF9", "#5A3E8C"),
    "serve": ("#E9F5F3", "#1D7468"),
    "site": ("#F3F4F6", "#4A5563"),
}
TOPIC_FILL, TOPIC_EDGE = "#FFF3DC", "#D9A441"
NAME, SUB, TITLE, LABEL = 9.5, 7.5, 7.5, 7.0  # pt


def _tex_font(*files: str) -> str | None:
    paths = []
    for name in files:
        try:
            out = subprocess.run(["kpsewhich", name], capture_output=True, text=True, check=False)
            paths.append(out.stdout.strip())
        except FileNotFoundError:
            return None
    if not all(paths):
        return None
    for path in paths:
        font_manager.fontManager.addfont(path)
    return font_manager.FontProperties(fname=paths[0]).get_name()


SANS = _tex_font("texgyreheros-regular.otf", "texgyreheros-bold.otf") or "DejaVu Sans"
MONO = _tex_font("lmmono10-regular.otf") or "DejaVu Sans Mono"
plt.rcParams.update({"font.family": SANS, "pdf.fonttype": 42, "svg.fonttype": "none"})


@dataclass
class Box:
    x0: float
    y0: float
    x1: float
    y1: float

    @property
    def cx(self) -> float:
        return (self.x0 + self.x1) / 2

    @property
    def cy(self) -> float:
        return (self.y0 + self.y1) / 2

    def l(self, y: float | None = None) -> tuple[float, float]:  # noqa: E743
        return (self.x0, self.cy if y is None else y)

    def r(self, y: float | None = None) -> tuple[float, float]:
        return (self.x1, self.cy if y is None else y)

    def t(self, x: float | None = None) -> tuple[float, float]:
        return (self.cx if x is None else x, self.y1)

    def b(self, x: float | None = None) -> tuple[float, float]:
        return (self.cx if x is None else x, self.y0)


_LOGOS: dict[str, np.ndarray] = {}


def _logo(name: str) -> np.ndarray:
    if name not in _LOGOS:
        _LOGOS[name] = np.asarray(Image.open(common.padded(name)).convert("RGBA"))
    return _LOGOS[name]


class Canvas:
    """A drawing `w` x `h` layout units; one unit is `scale` mm on the page."""

    def __init__(self, w: float, h: float, scale: float = 1.0):
        self.show_sub = True  # False: boxes show only logo and name (overview figures)
        self.w, self.h, self.scale = w, h, scale
        self.fig = plt.figure(figsize=(w * scale * MM, h * scale * MM))
        self.ax = self.fig.add_axes((0, 0, 1, 1))
        self.ax.set_xlim(0, w)
        self.ax.set_ylim(0, h)
        self.ax.axis("off")
        self._checks: list[tuple[object, float, str]] = []

    # ------------------------------------------------------------------ text
    def text(
        self,
        x,
        y,
        s,
        size=NAME,
        color=TEXT,
        mono=False,
        bold=False,
        ha="center",
        va="center",
        fit: float | None = None,
        **kw,
    ):
        t = self.ax.text(
            x,
            y,
            s,
            fontsize=size,
            color=color,
            ha=ha,
            va=va,
            family=MONO if mono else SANS,
            weight="bold" if bold else "normal",
            linespacing=1.15,
            **kw,
        )
        if fit:
            self._checks.append((t, fit, s))
        return t

    def width(self, t) -> float:
        """Width of a text object in layout units."""
        r = self.fig.canvas.get_renderer()
        return t.get_window_extent(r).width / self.fig.dpi * 25.4 / self.scale

    # ------------------------------------------------------------------ shapes
    def panel(self, x0, y0, w, h, kind, title=None, sub=None, edge=None, radius=2.2):
        fill, accent = LAYER[kind]
        self.ax.add_patch(
            FancyBboxPatch(
                (x0, y0),
                w,
                h,
                boxstyle=f"round,pad=0,rounding_size={radius}",
                fc=fill,
                ec=edge or "none",
                lw=0.6,
                zorder=0,
            )
        )
        if title:
            t = self.text(
                x0 + 2.4,
                y0 + h - 2.3,
                title.upper(),
                size=TITLE,
                color=accent,
                bold=True,
                ha="left",
                va="center",
            )
            if sub:
                self.text(
                    x0 + 2.4 + self.width(t) + 1.4,
                    y0 + h - 2.3,
                    sub,
                    size=TITLE,
                    color=MUTED,
                    ha="left",
                    va="center",
                )
        return Box(x0, y0, x0 + w, y0 + h)

    def _rect(self, x0, y0, w, h, fill="white", edge=BORDER, radius=1.4, lw=0.6, z=2):
        self.ax.add_patch(
            FancyBboxPatch(
                (x0, y0),
                w,
                h,
                boxstyle=f"round,pad=0,rounding_size={radius}",
                fc=fill,
                ec=edge,
                lw=lw,
                zorder=z,
            )
        )

    def _img(self, name, cx, cy, h, max_w):
        im = _logo(name)
        ratio = im.shape[1] / im.shape[0]
        w = h * ratio
        if w > max_w:
            w, h = max_w, max_w / ratio
        self.ax.imshow(
            im,
            extent=(cx - w / 2, cx + w / 2, cy - h / 2, cy + h / 2),
            aspect="auto",
            interpolation="lanczos",
            zorder=3,
        )
        return w

    def card(
        self,
        cx,
        cy,
        w,
        h,
        name,
        logo=None,
        sub=None,
        mono=False,
        logo_h=5.2,
        fill="white",
        edge=BORDER,
        name_size=NAME,
        sub_size=SUB,
    ):
        """Logo on top, name below, optional muted sub-line(s)."""
        self._rect(cx - w / 2, cy - h / 2, w, h, fill=fill, edge=edge)
        subs = sub.split("\n") if sub and self.show_sub else []
        lines = [(n, name_size, TEXT, mono) for n in name.split("\n")]
        lines += [(s, sub_size, MUTED, False) for s in subs]
        heights = [size * 0.42 for _, size, _, _ in lines]  # mm per line, with leading
        total = sum(heights) + (logo_h + 1.0 if logo else 0)
        y = cy + total / 2
        if logo:
            self._img(logo, cx, y - logo_h / 2, logo_h, w - 3)
            y -= logo_h + 1.0
        for (s, size, color, mo), hh in zip(lines, heights, strict=True):
            self.text(cx, y - hh / 2, s, size=size, color=color, mono=mo, fit=w - 1.6)
            y -= hh
        return Box(cx - w / 2, cy - h / 2, cx + w / 2, cy + h / 2)

    def topic(self, cx, cy, w, h, name, sub=None):
        """Kafka topic: amber card, mono name, muted sub-lines."""
        return self.card(cx, cy, w, h, name, sub=sub, mono=True, fill=TOPIC_FILL, edge=TOPIC_EDGE)

    def hcard(
        self,
        x0,
        y0,
        w,
        h,
        name,
        logos=(),
        sub=None,
        logo_h=4.6,
        name_size=8.5,
        fill="white",
        edge=BORDER,
        mono=False,
    ):
        """Logos on the left, text on the right (pods in the deployment view, storage strip)."""
        self._rect(x0, y0, w, h, fill=fill, edge=edge)
        x = x0 + 1.8
        for lg in logos:
            im = _logo(lg)
            lw = min(logo_h * im.shape[1] / im.shape[0], 11)
            self._img(lg, x + lw / 2, y0 + h / 2, logo_h, lw)
            x += lw + 1.4
        lines = [(n, name_size, TEXT, mono) for n in name.split("\n")]
        subs = sub if self.show_sub else ""
        lines += [(s, SUB, MUTED, False) for s in (subs or "").split("\n") if s]
        heights = [size * 0.42 for _, size, _, _ in lines]
        y = y0 + h / 2 + sum(heights) / 2
        for (s, size, color, mo), hh in zip(lines, heights, strict=True):
            self.text(
                x + 0.6,
                y - hh / 2,
                s,
                size=size,
                color=color,
                mono=mo,
                ha="left",
                fit=x0 + w - x - 1.6,
            )
            y -= hh
        return Box(x0, y0, x0 + w, y0 + h)

    # ------------------------------------------------------------------ arrows
    def arrow(self, *pts, dashed=False, both=False, color=EDGE, head=True, lw=0.9):
        """Polyline through `pts` with a head at the end (and at the start if `both`)."""
        ls = (0, (3, 2)) if dashed else "-"
        for a, b in zip(pts[:-2], pts[1:-1], strict=True):
            self.ax.plot(
                [a[0], b[0]],
                [a[1], b[1]],
                color=color,
                lw=lw,
                ls=ls,
                zorder=1,
                solid_capstyle="butt",
            )
        style = ("<|-|>" if both and len(pts) == 2 else "-|>") if head else "-"
        self.ax.add_patch(
            FancyArrowPatch(
                pts[-2],
                pts[-1],
                arrowstyle=style,
                mutation_scale=7.5,
                color=color,
                lw=lw,
                ls=ls,
                shrinkA=0,
                shrinkB=0,
                zorder=1,
                joinstyle="miter",
                capstyle="butt",
            )
        )
        if both and len(pts) > 2:
            self.ax.add_patch(
                FancyArrowPatch(
                    pts[1],
                    pts[0],
                    arrowstyle="-|>",
                    mutation_scale=7.5,
                    color=color,
                    lw=lw,
                    shrinkA=0,
                    shrinkB=0,
                    zorder=1,
                )
            )

    def dot(self, x, y, color=EDGE):
        self.ax.plot([x], [y], marker="o", ms=2.4, color=color, zorder=1)

    def label(self, x, y, s, ha="center", va="center", size=LABEL, color=MUTED, **kw):
        return self.text(x, y, s, size=size, color=color, ha=ha, va=va, **kw)

    # ------------------------------------------------------------------ output
    def save(self, out: Path, name: str, png: bool = False) -> None:
        for t, avail, s in self._checks:
            if self.width(t) > avail + 0.05:
                print(f"warning: {name}: '{s}' is {self.width(t):.1f} wide, room {avail:.1f}")
        out.mkdir(parents=True, exist_ok=True)
        self.fig.savefig(out / f"{name}.pdf")
        if png:
            self.fig.savefig(out / f"{name}.png", dpi=250)
        plt.close(self.fig)
