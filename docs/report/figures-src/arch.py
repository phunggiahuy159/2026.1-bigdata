"""Architecture diagrams of ScamRadar VN, shared by the report and the slides (style: sysdiag.py).

Layouts are in millimetres at the slide width (142 mm of text); the report draws the same layout
wider (`scale`), so text keeps its size. Components and edges follow Section 2 of the report,
contracts/ and the code; nothing here is drawn that the repository does not run.
"""

from __future__ import annotations

from pathlib import Path

from sysdiag import TOPIC_EDGE, TOPIC_FILL, Canvas

REPORT = Path(__file__).resolve().parent.parent / "latex" / "figures"
REPORT_SCALE = 160 / 142  # report text width / slide text width


def lambda_overview(out: Path, name: str, scale: float = 1.0, png: bool = False) -> None:
    """Figure 1: the two layers fed by Kafka and merged in MongoDB."""
    c = Canvas(142, 56, scale)
    c.show_sub = False  # overview: only component names (Minh #587)
    c.panel(0, 0, 21, 56, "ingest", "Ingest")
    ct = c.card(10.5, 44.5, 18, 12.5, "certstream", logo="rust", sub="CT logs")
    col = c.card(10.5, 22.25, 18, 12.5, "collector", logo="python")
    c.arrow(ct.b(), col.t())
    raw = c.card(
        32.5,
        30,
        13,
        42,
        "ct.raw",
        logo="kafka",
        logo_h=7,
        mono=True,
        fill=TOPIC_FILL,
        edge=TOPIC_EDGE,
    )
    c.arrow(col.r(), raw.l(col.cy))

    c.panel(44, 37, 58, 19, "speed", "Speed layer", "seconds to minutes")
    sd = c.card(73, 45, 26, 12.5, "stream_detect", logo="spark", sub="scores every name")
    c.arrow(raw.r(45), sd.l())

    c.panel(44, 0, 58, 34, "batch", "Batch layer", "daily, Airflow DAG")
    sb = c.card(57.5, 22.25, 24, 12.5, "stream_bronze", logo="spark", sub="exactly-once")
    bj = c.card(87.5, 22.25, 26, 12.5, "batch jobs", logo="spark", sub="features, graph, ML")
    lake = c.hcard(
        46.5,
        2.5,
        53,
        8.5,
        "Iceberg on MinIO",
        logos=("iceberg", "minio"),
        sub="bronze, silver, gold tables",
    )
    c.arrow(raw.r(sb.cy), sb.l())
    c.arrow(sb.b(), lake.t(sb.cx))
    c.arrow(bj.b(), lake.t(bj.cx), both=True)

    c.panel(107, 0, 35, 56, "serve", "Serving")
    rd = c.card(120.5, 45, 22, 12.5, "Redis", logo="redis", sub="counters, top-k")
    mg = c.card(120.5, 22.25, 22, 12.5, "MongoDB", logo="mongodb", sub="speed + batch")
    sl = c.card(120.5, 6, 22, 10, "Streamlit", logo="streamlit", logo_h=4.2)
    c.arrow(sd.r(), rd.l())
    c.dot(104.5, 45)
    c.arrow((104.5, 45), (104.5, 26), mg.l(26))
    c.arrow(bj.r(), mg.l(bj.cy))
    c.arrow(mg.b(), sl.t())
    c.arrow(rd.r(), (139.5, rd.cy), (139.5, sl.cy), sl.r())
    c.save(out, name, png)


def dataflow(out: Path, name: str, scale: float = 1.0, png: bool = False) -> None:
    """Figure 3: topics, queries and stores, with partitions and keys."""
    c = Canvas(160, 72, scale)
    c.panel(0, 0, 21, 72, "ingest", "Ingest")
    cs = c.card(10.5, 56, 18, 13, "certstream", logo="rust", sub="CT logs")
    col = c.card(10.5, 34, 18, 17, "collector", logo="python", sub="01:00\u201307:00\nVN time")
    c.arrow(cs.b(), col.t())
    raw = c.card(
        33.75,
        41,
        17.5,
        52,
        "ct.raw",
        logo="kafka",
        logo_h=7,
        mono=True,
        sub="6 partitions\nkey SHA-256",
        fill=TOPIC_FILL,
        edge=TOPIC_EDGE,
    )
    c.arrow(col.r(), raw.l(col.cy))

    c.panel(46, 36.5, 82, 35.5, "speed", "Speed layer", "stream_detect, one checkpoint per query")
    sc = c.card(59, 60.5, 20, 13, "score query", logo="spark", sub="once per name")
    scored = c.topic(83, 60.5, 18, 13, "ct.scored", sub="6 partitions\nkey eTLD+1")
    q = c.card(
        110.5, 60.5, 29, 15, "3 queries", sub="alerts: append\ncounts: update\ntotals: complete"
    )
    alerts = c.topic(110.5, 42.5, 18, 9, "alerts.v1", sub="3 partitions")
    c.arrow(raw.r(sc.cy), sc.l())
    c.arrow(sc.r(), scored.l())
    c.arrow(scored.r(), q.l())
    c.arrow(q.b(), alerts.t())

    c.panel(46, 0, 82, 33, "batch", "Batch layer", "daily, Airflow DAG")
    sb = c.card(61, 21.5, 24, 13, "stream_bronze", logo="spark", sub="exactly-once")
    dlq = c.topic(87.5, 21.5, 16, 10, "ct.dlq", sub="6 partitions")
    bj = c.card(113.5, 21.5, 25, 13, "batch jobs", logo="spark", sub="features, graph, ML")
    lake = c.hcard(
        48.5,
        2,
        77.5,
        8.5,
        "Iceberg tables on MinIO",
        logos=("iceberg", "minio", "lakekeeper"),
        sub="bronze, silver, gold \u00b7 Lakekeeper catalog",
    )
    c.arrow(raw.r(sb.cy), sb.l())
    c.arrow(sb.r(), dlq.l(), dashed=True)
    c.label(sb.x1 + 3.4, sb.cy + 1.6, "invalid")
    c.arrow(sb.b(), lake.t(sb.cx))
    c.label(sb.cx + 1.2, 12.3, "append", ha="left")
    c.arrow(bj.b(), lake.t(bj.cx), both=True)

    c.panel(133, 0, 27, 72, "serve", "Serving")
    rd = c.card(146.5, 60.5, 22, 13, "Redis", logo="redis", sub="counters, top-k")
    sl = c.card(146.5, 39, 22, 11, "Streamlit", logo="streamlit", logo_h=4.2)
    mg = c.card(146.5, 19, 22, 17, "MongoDB", logo="mongodb", sub="domains, alerts,\ncampaigns")
    c.arrow(q.r(), rd.l())
    c.dot(130.5, q.cy)
    c.arrow((130.5, q.cy), (130.5, 25.5), mg.l(25.5))
    c.arrow(bj.r(), mg.l(bj.cy))
    c.arrow(rd.b(), sl.t())
    c.arrow(mg.t(), sl.b())
    c.save(out, name, png)


def topology(
    out: Path, name: str, scale: float = 1.0, png: bool = False, slide: bool = False
) -> None:
    """Figure 8: the three-VM k3s cluster as measured on 19 December 2026."""
    c = Canvas(142, 62, scale)
    c.show_sub = False  # overview: only component names (Minh #587)
    top = 62
    c.panel(0, 7.5, 93.5, top - 7.5, "site", "Laptop A", "Windows, VirtualBox")
    c.panel(96.5, 7.5, 45.5, top - 7.5, "site", "Laptop B", "Windows, VirtualBox")
    vms = [  # x0, width, name, role lines, rows
        (
            2,
            44.5,
            "Storage VM",
            "k3s server, labels:\nstorage, kafka",
            [
                ("Kafka broker 1 of 3", ("kafka",), None),
                ("certstream-server\ncollector", ("rust", "python"), None),
                ("MinIO, Lakekeeper", ("minio", "lakekeeper"), "with PostgreSQL"),
                ("Strimzi, Spark\noperators", ("strimzi",), None),
            ],
        ),
        (
            48.5,
            43,
            "Batch VM",
            "k3s agent, labels: batch,\nstreaming, stream-exec, kafka",
            [
                ("Kafka broker 2 of 3", ("kafka",), None),
                ("stream_detect\nexecutor", ("spark",), "executor, 2 cores"),
                ("batch jobs", ("spark",), "stream_detect paused"),
            ],
        ),
        (
            98.5,
            41.5,
            "Serving VM",
            "k3s agent, labels:\nserving, streaming, kafka",
            [
                ("Kafka broker 3 of 3", ("kafka",), None),
                ("stream_detect\ndriver", ("spark",), "driver"),
                ("MongoDB, Redis", ("mongodb", "redis"), "single copies"),
                ("Streamlit", ("streamlit",), "dashboard"),
            ],
        ),
    ]
    vm_top, vm_bot = top - 6, 9.5
    brokers = []
    for x0, w, vm, role, rows in vms:
        c._rect(x0, vm_bot, w, vm_top - vm_bot, fill="white", edge="#C3CAD4", radius=1.8, z=1)
        c.text(x0 + 2, vm_top - 2.6, vm, size=8.5, bold=True, ha="left")
        for i, line in enumerate(role.split("\n")):
            c.text(
                x0 + 2, vm_top - 6.0 - 2.9 * i, line, size=7, color="#5F6B7A", ha="left", fit=w - 3
            )
        y = vm_top - 12.6
        for text, logos, sub in rows:
            kafka = logos == ("kafka",)
            box = c.hcard(
                x0 + 1.5,
                y - 7.6,
                w - 3,
                7.6,
                text,
                logos=logos,
                sub=sub,
                fill=TOPIC_FILL if kafka else "white",
                edge=TOPIC_EDGE if kafka else "#C3CAD4",
            )
            if kafka:
                brokers.append(box)
            y -= 7.6 + 1.8
    for a, b in zip(brokers, brokers[1:], strict=False):
        c.arrow(a.r(), b.l(), head=False, dashed=True, color=TOPIC_EDGE)
    note = (
        "Tailscale links the VMs  \u00b7  Kafka: replication factor 3, "
        "min.insync.replicas 2  \u00b7  MinIO, MongoDB, Redis: one copy"
        if slide
        else "Tailscale links the three VMs: flannel carries pod traffic over tailscale0, "
        "so the VMs need no shared subnet."
    )
    c._img("tailscale", 4.5, 3.2, 4.2, 5)
    c.text(8.5, 3.2, note, size=7.5, color="#5F6B7A", ha="left")
    c.save(out, name, png)


def ingestion(out: Path, name: str, scale: float = 1.0, png: bool = False) -> None:
    """Slide: the ingestion path with the measured size and rate at each step."""
    c = Canvas(142, 46, scale)
    cy, h = 24, 13
    cs = c.card(12.5, cy, 25, h, "certstream", logo="rust", sub="server, self-hosted")
    col = c.card(41, cy, 20, h, "collector", logo="python", sub="Python")
    raw = c.card(
        66,
        cy,
        18,
        h,
        "ct.raw",
        logo="kafka",
        mono=True,
        sub="6 partitions",
        fill=TOPIC_FILL,
        edge=TOPIC_EDGE,
    )
    sb = c.card(93, cy, 24, h, "stream_bronze", logo="spark", sub="Spark streaming")
    br = c.card(
        126.5, cy, 31, h, "bronze.ct_certs", logo="iceberg", mono=True, sub="Iceberg on MinIO"
    )
    for a, b in ((cs, col), (col, raw), (raw, sb), (sb, br)):
        c.arrow(a.r(), b.l())
    dlq = c.topic(93, 40, 18, 8, "ct.dlq")
    c.arrow(sb.t(), dlq.b(), dashed=True)
    c.label(94.5, 33.3, "invalid", ha="left")
    c.label(103.5, 40, "0.9\u20131.2% of the first\nbatches: no names", ha="left")
    c.label(66, 40, "cap 6 \u00d7 (768 + 128) MiB\n= 5.25 GiB, about 17 h")
    notes = [
        (cs, "2.05 MB/s in\n3 log reads per cert"),
        (col, "01:00\u201307:00 VN\n1,457 B per cert"),
        (raw, "about 320/s\n287 B each (zstd)"),
        (sb, "4 driver kills:\n0 lost, 0 duplicated"),
        (br, "126 B per row\nParquet, zstd"),
    ]
    for box, text in notes:
        c.text(box.cx, 9.5, text, size=8, color="#1F2329", fit=None)
    c.save(out, name, png)


def lakehouse(
    out: Path, name: str, scale: float = 1.0, png: bool = False, slide: bool = False
) -> None:
    """Figure 5: Iceberg tables by layer, what each job reads and writes, and the daily DAG.

    The report shows partitioning, job and write mode of each table; the slide only layout and mode.
    """
    mono = {"mono": True, "name_size": 8, "sub_size": 7}
    tables = {  # name: (report partitioning, report job and mode, slide line)
        "ct_certs": ("days(seen_ts)", "stream_bronze, append", "day \u00b7 append"),
        "labels": ("bucket(32)", "batch_ml label, MERGE", "bucket \u00b7 MERGE"),
        "domain_features": ("feature_date", "batch_features, overwrite", "day \u00b7 overwrite"),
        "cert_domains": (
            "days(cert_ts), bucket(32)",
            "batch_silver, MERGE",
            "day + bucket \u00b7 MERGE",
        ),
        "domain_scores": (
            "score_date",
            "batch_ml score, overwrite",
            "MLlib \u00b7 day \u00b7 overwrite",
        ),
        "campaigns": (
            "run_date",
            "batch_graph, overwrite",
            "GraphFrames \u00b7 day \u00b7 overwrite",
        ),
        "domain_history": ("bucket(32)", "gold step, MERGE", "bucket \u00b7 MERGE"),
        "brand_daily, vn_daily,\nbrand_tld_pivot \u2020": (
            "days(day)",
            "gold step, overwrite",
            "day \u00b7 overwrite",
        ),
        "alert_hourly": ("days(hour_ts)", "batch_timeseries, overwrite", "day \u00b7 overwrite"),
    }

    def sub(t):
        spec, job, short = tables[t]
        return short if slide else f"{spec}\n{job}"

    line = 8 * 0.42
    base = line + 7 * 0.42 * (1 if slide else 2) + 1.8
    gold = [
        "domain_scores",
        "campaigns",
        "domain_history",
        "brand_daily, vn_daily,\nbrand_tld_pivot \u2020",
        "alert_hourly",
    ]
    heights = [base + line * name.count("\n") for name in gold]
    gap = 1.2 if slide else 1.6
    dag_h = 0 if slide else 15
    panel_h = 6 + sum(heights) + gap * (len(gold) - 1) + 2
    y0 = dag_h + 2.5 if dag_h else 0
    H = y0 + panel_h
    c = Canvas(142, H, scale)
    top = H - 6
    ys = []
    for h in heights:
        ys.append(top - h / 2)
        top -= h + gap
    row = dict(zip(gold, ys, strict=True))
    hgt = dict(zip(gold, heights, strict=True))

    c.panel(16, y0, 27, panel_h, "store", "Bronze")
    c.panel(46, y0, 32, panel_h, "store", "Silver")
    c.panel(81, y0, 38, panel_h, "store", "Gold")
    c.panel(122, y0, 20, panel_h, "serve", "MongoDB")
    b = {}
    for t in gold:
        b[t] = c.card(100, row[t], 35.5, hgt[t], t, sub=sub(t), **mono)
    silver = {
        "labels": "domain_scores",
        "domain_features": "campaigns",
        "cert_domains": "domain_history",
    }
    for t, g in silver.items():
        b[t] = c.card(62, row[g], 29, base, t, sub=sub(t), **mono)
    b["ct_certs"] = c.card(
        29.5, row["domain_history"], 24, base, "ct_certs", sub=sub("ct_certs"), **mono
    )
    raw = c.topic(6.5, row["domain_history"], 13, 9, "ct.raw")
    maint = c.card(
        29.5,
        row["domain_scores"] - 2,
        24,
        16 if not slide else 12,
        "maintenance",
        sub=(
            "03:00 UTC daily:\ndrops days older\nthan 3, compacts,\nexpires snapshots"
            if not slide
            else "03:00 UTC daily:\ncompacts, expires\nsnapshots"
        ),
        fill="#F7F8FA",
        name_size=8,
        sub_size=7,
    )
    del maint
    m = {
        "domains": c.card(
            132,
            row["domain_scores"],
            18,
            base,
            "domains",
            sub="batch block",
            name_size=8,
            sub_size=7,
        ),
        "campaigns": c.card(132, row["campaigns"], 18, base, "campaigns", name_size=8),
        "alerts": c.card(
            132, row["alert_hourly"], 18, base, "alerts", sub="from speed", name_size=8, sub_size=7
        ),
    }
    c.arrow(raw.r(), b["ct_certs"].l())
    c.arrow(b["ct_certs"].r(), b["cert_domains"].l())
    c.arrow(b["cert_domains"].t(), b["domain_features"].b())
    c.arrow(
        b["labels"].r(b["labels"].cy),
        b["domain_scores"].l(b["domain_scores"].cy + 1.5),
        dashed=True,
    )
    g = 79.5
    c.arrow(b["domain_features"].r(), b["campaigns"].l())
    c.arrow(
        (g, row["campaigns"]),
        (g, row["domain_scores"] - 1.5),
        b["domain_scores"].l(row["domain_scores"] - 1.5),
    )
    c.dot(g, row["campaigns"])
    agg = "brand_daily, vn_daily,\nbrand_tld_pivot \u2020"
    c.arrow(b["cert_domains"].r(), b["domain_history"].l())
    c.arrow((g, row["domain_history"]), (g, row[agg]), b[agg].l())
    c.dot(g, row["domain_history"])
    c.arrow(b["domain_scores"].r(), m["domains"].l())
    c.arrow(b["campaigns"].r(), m["campaigns"].l())
    c.arrow(m["alerts"].l(), b["alert_hourly"].r(), dashed=True)

    if slide:  # the slide names the DAG steps in its text
        c.save(out, name, png)
        return
    c.panel(0, 0, 142, dag_h, "ingest")
    c._img("airflow", 5, dag_h / 2, 6, 7)
    t = c.text(10, dag_h - 2.8, "Airflow DAG scamradar_daily", size=7.5, bold=True, ha="left")
    c.text(
        10 + c.width(t) + 1.5,
        dag_h - 2.8,
        "daily at 01:00 UTC for the previous day; one SparkApplication per step",
        size=7.5,
        color="#5F6B7A",
        ha="left",
    )
    x, yp = 10.5, dag_h - 7.6
    steps = ["silver", "features", "gold", "graph", "score", "campaigns", "timeseries"]
    for i, step in enumerate(steps):
        t = c.text(x + 1.6, yp, step, size=7.5, ha="left")
        w = c.width(t) + 3.2
        c._rect(x, yp - 2.2, w, 4.4, fill="white", edge="#C3CAD4", radius=1.0)
        if i < len(steps) - 1:
            c.arrow((x + w, yp), (x + w + 3.6, yp))
        x += w + 3.6
    c.text(
        10,
        2.4,
        "A failed step stops the chain; a run stops when the node has less than 8,192 MB "
        "of free memory.",
        size=7,
        color="#5F6B7A",
        ha="left",
    )
    c.save(out, name, png)
