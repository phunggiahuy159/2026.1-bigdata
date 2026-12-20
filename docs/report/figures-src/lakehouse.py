"""Hình lakehouse: tầng bronze/silver/gold, job ghi từng bảng, DAG Airflow, đầu ra MongoDB."""

from common import box, diagram, img, layer, link, logo, table, topic

FOOT = (
    '<<TABLE BORDER="0" CELLSPACING="4"><TR>'
    + img("airflow", 0.45)
    + '<TD ALIGN="LEFT">Airflow DAG scamradar_daily, daily at 01:00 UTC (08:00 VN) '
    'for the previous UTC day:<BR ALIGN="LEFT"/>'
    "silver → features → gold → graph → score → campaigns → timeseries, "
    'one SparkApplication per step.<BR ALIGN="LEFT"/>'
    "A failed step stops the chain; a run stops when the node has less than "
    '8,192 MB of free memory.<BR ALIGN="LEFT"/>'
    "</TD></TR></TABLE>>"
)

with diagram("lakehouse", ranksep="0.55", nodesep="0.10", label=FOOT, labelloc="b", labeljust="c"):
    raw = topic("Kafka ct.raw", width="1.3")
    with layer("Bronze", "store"):
        bronze = table("bronze.ct_certs", "days(seen_ts)", "stream_bronze, append")
        maint = box(
            "maintenance, daily 03:00 UTC:\ndrops days older than 3,\n"
            "compacts, expires snapshots\n(keeps at least 50)",
            fill="#F7F7F7",
            fontsize="13",
        )
    with layer("Silver", "store"):
        cd = table("silver.cert_domains", "days(cert_ts), bucket(32)", "batch_silver, MERGE")
        feat = table("silver.domain_features", "feature_date", "batch_features, overwrite")
        enr = table("silver.enrichment", "bucket(32), empty so far", "enrichment, MERGE")
        lab = table("silver.labels", "bucket(32), for training", "batch_ml label, MERGE")
    with layer("Gold", "store"):
        g1 = table("gold.domain_history", job="gold step (gold_job.py)")
        g2 = table("gold.brand_daily", job="gold step")
        g3 = table("gold.vn_daily", job="gold step")
        g4 = table("gold.brand_tld_pivot \u2020", job="gold step")
        g5 = table("gold.campaigns", job="batch_graph, GraphFrames")
        g6 = table("gold.domain_scores", job="batch_ml score")
        g7 = table("gold.alert_hourly", job="batch_timeseries")
    with layer("MongoDB", "serve"):
        mg = logo("", "mongodb", size=0.6)
        mc = box("campaigns")
        md = box("domains\n(batch block)")
        ma = box("alerts")
    inv = dict(style="invis")
    alerts = topic("Kafka alerts.v1", width="1.3")
    raw >> bronze >> cd
    cd >> link(constraint="false") >> feat
    raw >> link(**inv) >> maint
    alerts >> link(**inv) >> bronze
    alerts >> link(constraint="false") >> enr
    for t_ in (enr, lab):
        bronze >> link(**inv) >> t_
    bronze >> link(**inv) >> feat
    cd >> [g1, g2, g3, g4]
    feat >> [g5, g6]
    cd >> link(**inv) >> g7
    lab >> link(style="dashed") >> g6
    g5 >> mc
    g6 >> md
    g7 >> link(**inv) >> ma
    g7 >> link(**inv) >> mg
    ma >> link(style="dashed", constraint="false") >> g7
