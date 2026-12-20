"""Kiểu chung cho hình report: màu theo tầng, font, nút có logo, hộp chữ.

Logo được thu về cỡ cố định (icons/sized/) và đặt trong nhãn HTML, nên Graphviz đo được cả
logo lẫn chữ và các nhãn không đè lên nhau khi hình co về \\textwidth.
"""

from pathlib import Path

import diagrams
from diagrams import Cluster, Diagram, Edge, Node
from PIL import Image

HERE = Path(__file__).resolve().parent
OUT = HERE.parent / "latex" / "figures"
RES = Path(diagrams.__file__).resolve().parent.parent / "resources"
FONT = "DejaVu Sans"
MONO = "DejaVu Sans Mono"
LOGO = 0.9  # cạnh logo (inch)

LAYER = {
    "source": "#EEF1F5",
    "ingest": "#E7F3E8",
    "kafka": "#FCEFD9",
    "speed": "#FBE5E1",
    "batch": "#E3ECF8",
    "store": "#EFE6F5",
    "serve": "#DFF2F1",
    "orch": "#FFF6CC",
    "mon": "#ECECEC",
    "plat": "#F4F4F4",
    "host": "#FFFFFF",
}
EDGE = "#55606E"
KAFKA = "#F6C77A"

BUILTIN = {
    "kafka": "onprem/queue/kafka.png",
    "spark": "onprem/analytics/spark.png",
    "trino": "onprem/analytics/trino.png",
    "mongodb": "onprem/database/mongodb.png",
    "postgresql": "onprem/database/postgresql.png",
    "redis": "onprem/inmemory/redis.png",
    "airflow": "onprem/workflow/airflow.png",
    "grafana": "onprem/monitoring/grafana.png",
    "prometheus": "onprem/monitoring/prometheus.png",
    "python": "programming/language/python.png",
    "rust": "programming/language/rust.png",
    "k3s": "onprem/container/k3s.png",
    "k8s": "k8s/k8s.png",
    "github": "onprem/ci/github-actions.png",
    "virtualbox": "generic/virtualization/virtualbox.png",
    "internet": "onprem/network/internet.png",
}


def padded(name: str) -> str:
    """Logo cỡ cố định LOGO inch (300 dpi), để Graphviz vẽ đúng cỡ (imagescale=false) ở đầu nút."""
    src = RES / BUILTIN[name] if name in BUILTIN else HERE / "icons" / f"{name}.png"
    dst = HERE / "icons" / "sized" / f"{name}.png"
    if not dst.exists() or dst.stat().st_mtime < src.stat().st_mtime:
        dst.parent.mkdir(parents=True, exist_ok=True)
        im = Image.open(src).convert("RGBA")
        im = im.crop(
            im.getbbox() or (0, 0, im.width, im.height)
        )  # bỏ viền trong suốt để logo to đều nhau
        im.thumbnail((int(LOGO * 300 * 2), int(LOGO * 300)), Image.LANCZOS)
        im.save(dst, dpi=(300, 300))
    return str(dst)


def diagram(name: str, direction: str = "LR", **graph):
    attrs = {
        "fontname": FONT,
        "fontsize": "17",
        "pad": "0.1",
        "nodesep": "0.25",
        "ranksep": "0.45",
        "splines": "spline",
        "dpi": "200",
        "newrank": "true",
    }
    attrs.update(graph)
    return Diagram(
        "",
        filename=str(OUT / name),
        outformat=["pdf", "png"],
        show=False,
        direction=direction,
        graph_attr=attrs,
        node_attr={"fontname": FONT, "fontsize": "17"},
        edge_attr={
            "color": EDGE,
            "fontname": FONT,
            "fontsize": "15",
            "fontcolor": "#333333",
            "penwidth": "1.4",
        },
    )


def layer(label: str, kind: str, **extra):
    attrs = {
        "bgcolor": LAYER[kind],
        "fontname": FONT,
        "fontsize": "18",
        "style": "rounded",
        "pencolor": "#9AA3AE",
        "margin": "10",
        "labeljust": "l",
        "labelloc": "t",
    }
    attrs.update(extra)
    return Cluster(label, graph_attr=attrs)


def logo(label: str, name: str, size: float = LOGO, **extra):
    """Nút có logo: nhãn HTML gồm ô ảnh cỡ cố định và các dòng chữ bên dưới.

    Graphviz đo được cả nhãn nên các nút không đè lên nhau.
    """
    from html import escape

    w, h = Image.open(padded(name)).size
    ratio = min(w / h, 2.2)
    hpt = int(size * 72 * (0.75 if w / h > 1.6 else 1.0))
    wpt = int(hpt * ratio)
    rows = (
        "".join(f"<TR><TD>{escape(line)}</TD></TR>" for line in label.split("\n") if line)
        if label
        else ""
    )
    html = (
        '<<TABLE BORDER="0" CELLSPACING="0" CELLPADDING="1">'
        f'<TR><TD FIXEDSIZE="TRUE" WIDTH="{wpt}" HEIGHT="{hpt}">'
        f'<IMG SRC="{padded(name)}" SCALE="TRUE"/></TD></TR>{rows}</TABLE>>'
    )
    attrs = {"shape": "plain", "fontsize": "17", "fixedsize": "false"}
    attrs.update(extra)
    return Node(html, **attrs)


def box(label: str, fill: str = "white", mono: bool = False, width: str = "1.6", **extra):
    """Hộp chữ không logo (bảng, bước DAG, ghi chú)."""
    attrs = {
        "shape": "box",
        "style": "rounded,filled",
        "fillcolor": fill,
        "color": "#7A8591",
        "penwidth": "1",
        "fontname": MONO if mono else FONT,
        "fontsize": "16",
        "width": width,
        "height": "0.3",
        "labelloc": "c",
        "margin": "0.10,0.05",
        "fixedsize": "false",
    }
    attrs.update(extra)
    return Node(label, **attrs)


def topic(label: str, **extra):
    """Topic Kafka: hộp màu cam."""
    return box(label, fill=KAFKA, **extra)


def link(label: str = "", style: str = "solid", **extra):
    """Cạnh; nhãn đặt bằng xlabel để không đẩy các hạng xa nhau."""
    return Edge(xlabel=label, style=style, **extra) if label else Edge(style=style, **extra)


def img(name: str, height: float = 0.42) -> str:
    """Ô ảnh HTML cao `height` inch, giữ tỉ lệ logo."""
    w, h = Image.open(padded(name)).size
    hpt = int(height * 72)
    wpt = int(hpt * min(w / h, 2.6))
    return (
        f'<TD FIXEDSIZE="TRUE" WIDTH="{wpt}" HEIGHT="{hpt}">'
        f'<IMG SRC="{padded(name)}" SCALE="TRUE"/></TD>'
    )


def card(label: str, name: str | None = None, fill: str = "white", width: str = "2.9", **extra):
    """Thẻ một hàng: logo nhỏ bên trái, chữ bên phải (pod, thành phần trong bảng)."""
    from html import escape

    text = "<BR/>".join(escape(line) for line in label.split("\n"))
    left = img(name) if name else ""
    html = (
        f'<<TABLE BORDER="0" CELLSPACING="2" CELLPADDING="1"><TR>{left}'
        f'<TD ALIGN="LEFT" BALIGN="LEFT">{text}</TD></TR></TABLE>>'
    )
    attrs = {
        "shape": "box",
        "style": "rounded,filled",
        "fillcolor": fill,
        "color": "#7A8591",
        "penwidth": "1",
        "fontsize": "16",
        "margin": "0.06,0.03",
        "width": width,
        "height": "0.3",
        "labelloc": "c",
        "fixedsize": "false",
    }
    attrs.update(extra)
    return Node(html, **attrs)


def table(name: str, spec: str = "", job: str = "", fill: str = "white", **extra):
    """Bảng Iceberg: tên (mono), dòng phân vùng, dòng job ghi bảng."""
    from html import escape

    parts = [f'<FONT FACE="{MONO}">{escape(name)}</FONT>']
    if spec:
        parts.append(f'<FONT POINT-SIZE="13">{escape(spec)}</FONT>')
    if job:
        parts.append(f'<FONT POINT-SIZE="13" COLOR="#5A3E8C">{escape(job)}</FONT>')
    html = "<" + "<BR/>".join(parts) + ">"
    attrs = {
        "shape": "box",
        "style": "rounded,filled",
        "fillcolor": fill,
        "color": "#7A8591",
        "penwidth": "1",
        "fontsize": "16",
        "margin": "0.10,0.04",
        "width": "2.4",
        "height": "0.3",
        "labelloc": "c",
        "fixedsize": "false",
    }
    attrs.update(extra)
    return Node(html, **attrs)
