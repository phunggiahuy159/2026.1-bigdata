"""Crops of the report's dashboard screenshots, so that their text stays readable on a slide.

The screenshots (docs/report/latex/figures/dash-*.png) show real data of 12 December 2026 with every
domain already defanged by the application. Only crops are made here; nothing is drawn or changed.

Run: ~/bigd/tools/figs-venv/bin/python docs/slides/figures-src/crops.py
"""

from pathlib import Path

from PIL import Image

HERE = Path(__file__).resolve().parent
SRC = HERE.parents[1] / "report" / "latex" / "figures"
OUT = HERE.parent / "latex" / "figures"

# name: (source, (left, top, right, bottom) in pixels of the source image)
CROPS = {
    # alert feed: header and first five rows; columns domain, brand, score, reasons
    "sl-dash-feed": ("dash-feed.png", (512, 968, 3080, 1585)),
    # domain detail: the defanged domain and its effective, speed and batch scores
    "sl-dash-domain": ("dash-domain.png", (60, 720, 1880, 1080)),
}


def main() -> None:
    for name, (src, box) in CROPS.items():
        with Image.open(SRC / src) as img:
            img.convert("RGB").crop(box).save(OUT / f"{name}.png", optimize=True)


if __name__ == "__main__":
    main()
