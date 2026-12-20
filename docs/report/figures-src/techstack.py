"""Hình 2.x: công nghệ theo tầng, dạng lưới (một nút Graphviz là một bảng HTML).

Phiên bản lấy từ deploy/services.yaml, docker/spark/ và uv.lock.
"""

from html import escape

from common import FONT, LAYER, diagram, img
from diagrams import Node

GRID = 12  # mỗi hàng chia 12 cột: 2 ô x 6, 3 ô x 4, 4 ô x 3

ROWS = [
    (
        "Sources and\ningestion",
        "ingest",
        [
            ("rust", "CT logs via certstream-server-rust\n(image pinned by digest)"),
            ("python", "collector: Python 3.11,\nwebsockets 17.3, confluent-kafka 2.16.0"),
        ],
    ),
    (
        "Messaging",
        "kafka",
        [
            ("kafka", "Kafka 4.2.2 (KRaft): ct.raw,\nct.scored, ct.dlq, alerts.v1"),
            ("strimzi", "Strimzi 1.3.0\n(Kafka operator)"),
        ],
    ),
    (
        "Processing",
        "speed",
        [
            ("spark", "Spark 3.5.9 Structured Streaming\n(stream_bronze, stream_detect)"),
            ("spark", "Spark 3.5.9 SQL, MLlib,\nGraphFrames 0.12.3 (batch jobs)"),
        ],
    ),
    (
        "Storage",
        "store",
        [
            ("iceberg", "Iceberg 1.10.1 on\nMinIO (chart 5.4.0)"),
            ("lakekeeper", "Lakekeeper 0.13.3,\nPostgreSQL 18.6"),
            ("mongodb", "MongoDB 8.3.18\n(serving store)"),
            ("redis", "Redis 8.10.2\n(counters, top-k)"),
        ],
    ),
    (
        "Serving",
        "serve",
        [
            ("streamlit", "Streamlit 1.66.1\n(reads MongoDB and Redis only)"),
            ("trino", "Trino 484: listed in services.yaml\nas an estimate, not deployed"),
        ],
    ),
    (
        "Orchestration",
        "orch",
        [
            ("airflow", "Airflow 3.2.2\nDAG scamradar_daily"),
            ("spark", "Spark Operator 2.5.2\nSparkApplication"),
            ("k8s", "Kubernetes CronJobs\n(collection on/off)"),
        ],
    ),
    (
        "Monitoring",
        "mon",
        [
            ("prometheus", "Prometheus v3.17.0\n(2-day retention)"),
            ("grafana", "Grafana 13.2.8\n(one dashboard)"),
            ("kafka", "Kafka exporter, Spark\ndriver, collector metrics"),
        ],
    ),
    (
        "Platform",
        "plat",
        [
            ("k3s", "k3s, three VMs\non two laptops"),
            ("tailscale", "Tailscale\nnode network"),
            ("k8s", "kind, one node\n(development)"),
            ("github", "GitHub Actions: ruff,\npytest, gitleaks"),
        ],
    ),
]


def item(icon: str, text: str, grey: bool = False) -> str:
    colour = ' COLOR="#777777"' if grey else ""
    lines = "".join(f'{escape(line)}<BR ALIGN="LEFT"/>' for line in text.split("\n"))
    return (
        f'<TABLE BORDER="0" CELLSPACING="0" CELLPADDING="3"><TR>{img(icon, 0.42)}'
        f'<TD ALIGN="LEFT" BALIGN="LEFT"><FONT POINT-SIZE="15"{colour}>{lines}</FONT></TD>'
        "</TR></TABLE>"
    )


rows = []
for name, kind, items in ROWS:
    span = GRID // len(items)
    head = "<BR/>".join(f"<B>{escape(line)}</B>" for line in name.split("\n"))
    cells = "".join(
        f'<TD COLSPAN="{span}" BGCOLOR="white" STYLE="rounded" BORDER="1" '
        'COLOR="#9AA3AE" ALIGN="LEFT">'
        f"{item(i, t, grey=i == 'trino')}</TD>"
        for i, t in items
    )
    rows.append(
        f'<TR><TD BGCOLOR="{LAYER[kind]}" STYLE="rounded" BORDER="1" COLOR="#9AA3AE" WIDTH="100">'
        f'<FONT POINT-SIZE="16">{head}</FONT></TD>{cells}</TR>'
    )
# hàng ẩn đặt độ rộng 12 cột
widths = (
    '<TR><TD BORDER="0" HEIGHT="0" CELLPADDING="0"></TD>'
    + '<TD BORDER="0" WIDTH="30" HEIGHT="0" CELLPADDING="0"></TD>' * GRID
    + "</TR>"
)
html = f'<<TABLE BORDER="0" CELLSPACING="5" CELLPADDING="4">{"".join(rows)}{widths}</TABLE>>'

with diagram("techstack", direction="TB"):
    Node(html, shape="plain", fontname=FONT, fixedsize="false")
