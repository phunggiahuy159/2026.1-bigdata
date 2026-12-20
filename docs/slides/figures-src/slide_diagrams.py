"""Slide versions of the report diagrams (Graphviz through mingrammer/diagrams).

Same content and style as docs/report/figures-src/ (shared helpers in common.py there), with larger
text, fewer lines per node and the slide font, so that labels stay readable at slide size. Output:
docs/slides/latex/figures/sl-{lambda,topology,lakehouse}.pdf. Needs Graphviz (`dot`).
"""

import sys
from html import escape
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "report" / "figures-src"))

import common  # noqa: E402

common.OUT = HERE.parent / "latex" / "figures"
# Nimbus Sans: the URW Helvetica design that TeX Gyre Heros (the slide font) is built on; Graphviz
# (Pango) cannot load the Type 1 copy of TeX Gyre Heros that fontconfig finds first.
common.FONT = "Nimbus Sans"

from common import LAYER, MONO, box, card, diagram, layer, link, logo, topic  # noqa: E402
from diagrams import Node  # noqa: E402

# PDF at its real size with no device margin (Graphviz adds a margin to PDF pages by default)
PAGE = {"dpi": "72", "pad": "0.03", "margin": "0"}
TXT = "23"  # node text (pt in the Graphviz drawing)
HEAD = "25"  # cluster labels


def node(label: str, icon: str, size: float = 0.72) -> Node:
    return logo(label, icon, size=size, fontsize=TXT)


def group(label: str, kind: str, **extra):
    return layer(label, kind, fontsize=HEAD, **extra)


def tbl(name: str, note: str = "", **extra) -> Node:
    """Iceberg table: name (mono) and one line for layout and write mode."""
    lines = [
        f'<FONT FACE="{MONO}" POINT-SIZE="25">{escape(part)}</FONT>' for part in name.split("\n")
    ]
    if note:
        lines.append(f'<FONT POINT-SIZE="24" COLOR="#5A3E8C">{escape(note)}</FONT>')
    attrs = {
        "shape": "box",
        "style": "rounded,filled",
        "fillcolor": "white",
        "color": "#7A8591",
        "penwidth": "1",
        "margin": "0.12,0.06",
        "width": "2.2",
        "height": "0.3",
        "labelloc": "c",
        "fixedsize": "false",
    }
    attrs.update(extra)
    return Node("<" + "<BR/>".join(lines) + ">", **attrs)


def lambda_overview() -> None:
    def n(label, icon):
        return logo(label, icon, size=0.55, fontsize="29")

    def g(label, kind):
        return layer(label, kind, fontsize="29")

    with diagram("sl-lambda", ranksep="0.32", nodesep="0.22", **PAGE):
        with g("Source", "source"):
            col = n("collector", "python")
        kafka = n("Kafka\nct.raw", "kafka")
        col >> kafka
        with g("Batch layer (daily)", "batch"):
            sb = n("stream_bronze", "spark")
            ice = n("bronze table", "iceberg")
            jobs = n("silver, gold,\ngraph, ML", "spark")
            af = n("Airflow", "airflow")
            sb >> ice >> jobs
            af >> link(style="dashed") >> jobs
        with g("Speed layer\n(seconds to minutes)", "speed"):
            sd = n("stream_detect\nscore, state", "spark")
        with g("Serving layer", "serve"):
            rd = n("Redis\ncounters", "redis")
            mg = n("MongoDB\nspeed + batch", "mongodb")
            st = n("Streamlit", "streamlit")
            rd >> st
            mg >> st
        kafka >> sd
        kafka >> sb
        sd >> rd
        sd >> mg
        jobs >> mg


def topology() -> None:
    # "\\l" ends a left-aligned line in a Graphviz label
    def c(label, icon, kind):
        return card(label, icon, LAYER[kind], fontsize="22")

    with diagram("sl-topology", direction="TB", nodesep="0.25", ranksep="0.08", **PAGE):
        with group("Laptop A", "plat"):
            with group("Storage VM (k3s server)\\lstorage, kafka\\l", "host"):
                s = [
                    c("Kafka broker 1 of 3", "kafka", "kafka"),
                    c("MinIO", "minio", "store"),
                    c("Lakekeeper, PostgreSQL", "lakekeeper", "store"),
                    c("certstream-server,\ncollector", "python", "ingest"),
                ]
            with group("Batch VM (k3s agent)\\lbatch, streaming,\\lstream-exec, kafka\\l", "host"):
                b = [
                    c("Kafka broker 2 of 3", "kafka", "kafka"),
                    c("stream_detect executor", "spark", "speed"),
                    c("batch jobs", "spark", "batch"),
                ]
        with group("Laptop B", "plat"):
            with group("Serving VM (k3s agent)\\lserving, streaming, kafka\\l", "host"):
                v = [
                    c("Kafka broker 3 of 3", "kafka", "kafka"),
                    c("MongoDB, Redis", "mongodb", "store"),
                    c("Streamlit", "streamlit", "serve"),
                    c("stream_detect driver", "spark", "speed"),
                ]
        for col in (s, b, v):  # one column per VM
            for a, d in zip(col, col[1:], strict=False):
                a >> link(style="invis") >> d


def lakehouse() -> None:
    with diagram("sl-lakehouse", ranksep="0.32", nodesep="0.12", **PAGE):
        raw = topic("Kafka\nct.raw", fontsize="26", width="1.2")
        with group("Bronze", "store"):
            bronze = tbl("ct_certs", "day \u00b7 append")
        with group("Silver", "store"):
            cd = tbl("cert_domains", "day + bucket \u00b7 MERGE")
            feat = tbl("domain_features", "day \u00b7 overwrite")
            lab = tbl("labels", "bucket \u00b7 MERGE")
        with group("Gold", "store"):
            hist = tbl("domain_history", "bucket \u00b7 MERGE")
            daily = tbl("brand_daily, vn_daily,\nbrand_tld_pivot", "day \u00b7 overwrite")
            camp = tbl("campaigns", "GraphFrames \u00b7 day \u00b7 overwrite")
            score = tbl("domain_scores", "MLlib \u00b7 day \u00b7 overwrite")
        with group("MongoDB", "serve"):
            mc = box("campaigns", fontsize="26")
            md = box("domains\n(batch block)", fontsize="26")
        inv = {"style": "invis"}
        raw >> bronze >> cd
        cd >> link(constraint="false") >> feat
        bronze >> link(**inv) >> feat
        bronze >> link(**inv) >> lab
        cd >> [hist, daily]
        feat >> [camp, score]
        lab >> link(style="dashed") >> score
        camp >> mc
        score >> md


if __name__ == "__main__":
    for draw in (lambda_overview, topology, lakehouse):
        draw()
        # diagram() also writes a PNG; the slides use the PDF
        (common.OUT / f"sl-{draw.__name__.removesuffix('_overview')}.png").unlink(missing_ok=True)
