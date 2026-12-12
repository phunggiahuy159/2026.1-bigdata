"""In vài chiến dịch lớn nhất của gold.campaigns, domain đã vô hiệu hoá (hxxps://abc[.]com).

    spark-submit jobs/batch_graph/report.py --run-date 2026-12-12 [--top 5] [--sample 4]

Chỉ in ra log driver để minh hoạ trong báo cáo; không mở hay truy cập domain nào.
"""

from __future__ import annotations

import argparse
import os
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CAMPAIGNS_TABLE = os.environ.get("CAMPAIGNS_TABLE", "gold.campaigns")


def defang(domain: str) -> str:
    return "hxxps://" + domain.replace(".", "[.]")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--run-date", type=date.fromisoformat, required=True)
    p.add_argument("--top", type=int, default=5)
    p.add_argument("--sample", type=int, default=4)
    a = p.parse_args()
    spark = SparkSession.builder.appName("campaign_report").getOrCreate()
    df = spark.read.table(CAMPAIGNS_TABLE).where(F.col("run_date") == F.lit(a.run_date))
    print(
        "CAMPAIGN_STATS", df.agg(F.count("*"), F.sum("domain_count"), F.max("domain_count")).first()
    )
    for r in df.orderBy(F.col("domain_count").desc()).limit(a.top).collect():
        shown = ", ".join(defang(d) for d in r.domains[: a.sample])
        print(
            f"CAMPAIGN id={r.campaign_id} domains={r.domain_count} brands={r.brands} "
            f"hub={r.hub_node} first={r.first_seen_ts} last={r.last_seen_ts} sample=[{shown}]",
            flush=True,
        )


if __name__ == "__main__":
    main()
