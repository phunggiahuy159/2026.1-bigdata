"""Hình 2.1: tổng quan Lambda (chi tiết nằm trong chú thích và mục 2.1)."""

from common import diagram, layer, link, logo

with diagram("lambda"):
    with layer("Source", "source"):
        col = logo("collector\n(CertStream,\nCT logs)", "python")
    kafka = logo("Kafka\nct.raw", "kafka")
    col >> kafka
    with layer("Batch layer (daily)", "batch"):
        sb = logo("stream_bronze", "spark")
        ice = logo("bronze.ct_certs\n(system of\nrecord)", "iceberg")
        jobs = logo("silver, features,\ngold, graph, ML", "spark")
        af = logo("Airflow\n01:00 UTC", "airflow")
        sb >> ice >> jobs
        af >> link(style="dashed") >> jobs
    with layer("Speed layer (seconds to minutes)", "speed"):
        sd = logo("stream_detect\nscore once,\nstate per domain", "spark")
    with layer("Serving layer", "serve"):
        rd = logo("Redis\ncounters", "redis")
        mg = logo("MongoDB domains\nspeed + batch\nblocks", "mongodb")
        st = logo("Streamlit", "streamlit")
        rd >> st
        mg >> st
    kafka >> sd
    kafka >> sb
    sd >> rd
    sd >> mg
    jobs >> mg
