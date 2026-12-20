"""Hình 2.3: luồng dữ liệu. Hộp cam là topic Kafka (chú thích ghi Strimzi, số broker)."""

from common import diagram, layer, link, logo, topic

with diagram("dataflow", ranksep="0.45", nodesep="0.25"):
    with layer("Ingestion", "ingest"):
        col = logo("collector\n01:00 to 07:00\nVN time", "python")
    raw = topic("ct.raw\n6 partitions\nkey SHA-256", width="1.5")
    col >> raw
    with layer("Batch layer", "batch"):
        sb = logo("stream_bronze\nexactly-once", "spark")
        dlq = topic("ct.dlq\n6 partitions", width="1.5")
        ice = logo("Iceberg on MinIO\n(Lakekeeper)\nbronze/silver/gold", "iceberg")
        bat = logo("silver, features,\ngold, graph, ML", "spark")
        enr = logo("enrichment\nDNS, ASN", "python")
        sb >> link("invalid", style="dashed") >> dlq
        sb >> ice
        ice >> link(dir="both") >> bat
        enr >> link(constraint="false") >> ice
    with layer("Speed layer: stream_detect", "speed"):
        score = logo("score query\nonce per name", "spark")
        scored = topic("ct.scored\n6 partitions\nkey eTLD+1", width="1.5")
        q = logo("alerts: append\ncounts: update\ntotals: complete", "spark")
        alerts = topic("alerts.v1\n3 partitions\nkey eTLD+1", width="1.5")
        score >> scored >> q >> alerts
    raw >> score
    raw >> sb
    alerts >> enr
    with layer("Serving", "serve"):
        rd = logo("Redis\ncounters, top-k", "redis")
        mg = logo("MongoDB\ndomains, alerts,\ncampaigns", "mongodb")
        st = logo("Streamlit", "streamlit")
        rd >> st
        mg >> st
    q >> rd
    q >> mg
    bat >> mg
