"""Hình 3.x: cụm 3 VM k3s trên 2 laptop (không IP, không tên máy, không tên người)."""

from common import LAYER, card, diagram, img, layer, link

FOOT = (
    '<<TABLE BORDER="0" CELLSPACING="4"><TR>'
    + img("tailscale", 0.35)
    + '<TD ALIGN="LEFT">Tailscale links the three VMs: each node IP is its Tailscale address '
    "and flannel carries"
    '<BR ALIGN="LEFT"/>pod traffic over tailscale0, so the VMs need no shared subnet.'
    '<BR ALIGN="LEFT"/></TD></TR></TABLE>>'
)

with diagram(
    "topology",
    direction="TB",
    label=FOOT,
    labelloc="b",
    labeljust="c",
    nodesep="0.25",
    ranksep="0.08",
):
    with layer("Laptop A (Windows, VirtualBox)", "plat"):
        with layer("Storage VM (k3s server)\nlabels: storage, kafka", "host"):
            s = [
                card("Kafka broker (1 of 3)", "kafka", LAYER["kafka"]),
                card("MinIO (standalone)", "minio", LAYER["store"]),
                card("Lakekeeper, PostgreSQL", "lakekeeper", LAYER["store"]),
                card("certstream-server, collector", "python", LAYER["ingest"]),
                card("Strimzi operator,\nSpark Operator", "strimzi", LAYER["orch"]),
                card("Kafka exporter", "prometheus", LAYER["mon"]),
            ]
        with layer("Batch VM (k3s agent)\nlabels: batch, streaming,\nstream-exec, kafka", "host"):
            b = [
                card("Kafka broker (2 of 3)", "kafka", LAYER["kafka"]),
                card("stream_detect executor", "spark", LAYER["speed"]),
                card("stream_detect executor", "spark", LAYER["speed"]),
                card(
                    "batch job driver and executor\n(stream_detect paused first)",
                    "spark",
                    LAYER["batch"],
                ),
            ]
    with layer("Laptop B (Windows, VirtualBox)", "plat"):
        with layer(
            "Serving VM (k3s agent)\nlabels: streaming, serving,\nstream-exec, kafka", "host"
        ):
            v = [
                card("Kafka broker (3 of 3)", "kafka", LAYER["kafka"]),
                card("MongoDB", "mongodb", LAYER["store"]),
                card("Redis", "redis", LAYER["store"]),
                card("Streamlit (NodePort 30851)", "streamlit", LAYER["serve"]),
                card("stream_detect driver", "spark", LAYER["speed"]),
                card("stream_detect executor", "spark", LAYER["speed"]),
            ]
    for col in (s, b, v):  # mỗi VM một cột
        for a, c in zip(col, col[1:], strict=False):
            a >> link(style="invis") >> c
