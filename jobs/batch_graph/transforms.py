"""Gom domain thành chiến dịch: đồ thị domain - hạ tầng, thành phần liên thông bằng GraphFrames.

Đỉnh là domain gốc (không chứa ':') và nút hạ tầng có tiền tố `ns:`, `ip:`, `asn:`, `tok:`.
Cạnh nối domain với nút hạ tầng nó dùng. Hai domain cùng một chiến dịch khi liên thông qua nút
hạ tầng dùng chung. Mọi bước là hàm DataFrame -> DataFrame; chỉ `components_and_rank` cần jar
GraphFrames, nên phần còn lại test được không cần jar.

Nguồn cạnh:
  * `infra_edges`: từ silver.enrichment (NS, IP, ASN của bản tra cứu mới nhất mỗi domain);
  * `token_edges`: dự phòng khi chưa có enrichment, nối các domain mạo danh cùng thương hiệu, cùng
    CA, cùng ngày thấy đầu tiên (đợt đăng ký hàng loạt).
Nút có bậc 1 (không dùng chung) bị bỏ vì không nối được gì; nút có bậc quá `max_degree` (NS của
CDN hay nhà cung cấp lớn) cũng bị bỏ vì nó gộp mọi thứ thành một thành phần khổng lồ.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

INFRA_PREFIXES = ("ns:", "ip:", "asn:", "tok:")
DEFAULT_MAX_DEGREE = 50
DEFAULT_MIN_DOMAINS = 3


def latest_enrichment(enrichment: DataFrame) -> DataFrame:
    """Bản tra cứu mới nhất mỗi domain, bỏ bản lỗi (dns_status khác ok)."""
    w = Window.partitionBy("registered_domain").orderBy(F.col("lookup_ts").desc())
    ok = enrichment.where(F.coalesce(F.col("dns_status"), F.lit("ok")) == "ok")
    return ok.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r")


def infra_edges(enrichment: DataFrame) -> DataFrame:
    """(src = domain, dst = nút hạ tầng) từ silver.enrichment."""
    e = latest_enrichment(enrichment)
    ips = F.concat(F.coalesce("a_records", F.array()), F.coalesce("aaaa_records", F.array()))
    kinds = [
        ("ns", F.col("ns_records")),
        ("ip", ips),
        ("asn", F.transform(F.col("asn"), lambda x: x.cast("string"))),
    ]
    parts = [
        e.select(
            F.col("registered_domain").alias("src"),
            F.explode(F.filter(arr, lambda x: x.isNotNull() & (x != ""))).alias("v"),
        ).select("src", F.concat(F.lit(f"{kind}:"), F.lower(F.col("v"))).alias("dst"))
        for kind, arr in kinds
    ]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out.distinct()


def token_edges(features: DataFrame) -> DataFrame:
    """Dự phòng: nối domain mạo danh cùng (brand_id, issuer_o, first_seen_date)."""
    f = features.where(F.col("brand_id").isNotNull() & ~F.col("is_official_domain"))
    f = f.where(F.col("issuer_o").isNotNull() & F.col("first_seen_date").isNotNull())
    token = F.concat_ws(
        "|", F.col("brand_id"), F.col("issuer_o"), F.col("first_seen_date").cast("string")
    )
    return f.select(
        F.col("registered_domain").alias("src"), F.concat(F.lit("tok:"), token).alias("dst")
    ).distinct()


def prune_edges(edges: DataFrame, max_degree: int = DEFAULT_MAX_DEGREE) -> DataFrame:
    """Giữ nút hạ tầng có 2 <= bậc <= max_degree."""
    deg = edges.groupBy("dst").agg(F.countDistinct("src").alias("deg"))
    keep = deg.where((F.col("deg") >= 2) & (F.col("deg") <= max_degree)).select("dst")
    return edges.join(keep, "dst").select("src", "dst")


def vertices_of(edges: DataFrame) -> DataFrame:
    return (
        edges.select(F.col("src").alias("id"))
        .union(edges.select(F.col("dst").alias("id")))
        .distinct()
    )


def components_and_rank(edges: DataFrame, checkpoint_dir: str, iterations: int = 5) -> DataFrame:
    """GraphFrames: (id, component, pagerank) cho mọi đỉnh. Cần jar graphframes và checkpoint dir.

    connectedComponents lặp nhiều vòng nên cần checkpoint để cắt lineage (nếu không DAG phình ra và
    driver hết RAM).
    """
    from graphframes import GraphFrame

    spark = edges.sparkSession
    spark.sparkContext.setCheckpointDir(checkpoint_dir)
    g = GraphFrame(vertices_of(edges), edges)
    cc = g.connectedComponents()
    pr = g.pageRank(resetProbability=0.15, maxIter=iterations).vertices.select(
        "id", F.col("pagerank")
    )
    return cc.select("id", F.col("component").cast("string").alias("component")).join(pr, "id")


def assemble_campaigns(
    ranked: DataFrame,
    edges: DataFrame,
    domain_info: DataFrame,
    run_date: date,
    min_domains: int = DEFAULT_MIN_DOMAINS,
) -> DataFrame:
    """Dòng gold.campaigns từ kết quả đồ thị.

    `domain_info`: registered_domain, brands (ARRAY<STRING>), first_seen_ts, last_seen_ts.
    campaign_id ổn định giữa các lần chạy: 16 ký tự hex đầu của sha256(domain nhỏ nhất trong
    thành phần).
    """
    is_infra = F.col("id").rlike("^(ns|ip|asn|tok):")
    nodes = ranked.withColumn("is_infra", is_infra)
    domains = nodes.where(~F.col("is_infra")).join(
        domain_info, nodes["id"] == domain_info["registered_domain"], "left"
    )
    per_comp = domains.groupBy("component").agg(
        F.array_sort(F.collect_set("id")).alias("domains"),
        F.array_sort(F.array_distinct(F.flatten(F.collect_set("brands")))).alias("brands"),
        F.min("first_seen_ts").alias("first_seen_ts"),
        F.max("last_seen_ts").alias("last_seen_ts"),
    )
    per_comp = per_comp.where(F.size("domains") >= min_domains)
    infra = nodes.where(F.col("is_infra"))

    def of_kind(prefix: str, alias: str, cast: str | None = None) -> DataFrame:
        x = F.substring(F.col("id"), len(prefix) + 1, 1000)
        x = x.cast(cast) if cast else x
        return (
            infra.where(F.col("id").startswith(prefix))
            .groupBy("component")
            .agg(F.array_sort(F.collect_set(x)).alias(alias))
        )

    hub_w = Window.partitionBy("component").orderBy(F.col("pagerank").desc(), F.col("id"))
    hub = (
        infra.withColumn("_r", F.row_number().over(hub_w))
        .where("_r = 1")
        .select("component", F.col("id").alias("hub_node"), F.col("pagerank").alias("hub_rank"))
    )
    out = per_comp
    for extra in (
        of_kind("ip:", "shared_ips"),
        of_kind("ns:", "shared_nameservers"),
        of_kind("asn:", "asns", "bigint"),
        hub,
    ):
        out = out.join(extra, "component", "left")
    return out.select(
        F.lit(run_date).cast("date").alias("run_date"),
        F.substring(F.sha2(F.element_at("domains", 1), 256), 1, 16).alias("campaign_id"),
        F.size("domains").alias("domain_count"),
        "domains",
        "brands",
        F.coalesce("shared_ips", F.array().cast("array<string>")).alias("shared_ips"),
        F.coalesce("shared_nameservers", F.array().cast("array<string>")).alias(
            "shared_nameservers"
        ),
        F.coalesce("asns", F.array().cast("array<bigint>")).alias("asns"),
        "hub_node",
        "hub_rank",
        "first_seen_ts",
        "last_seen_ts",
    )


def build_campaigns(
    edges: DataFrame,
    domain_info: DataFrame,
    run_date: date,
    checkpoint_dir: str,
    max_degree: int = DEFAULT_MAX_DEGREE,
    min_domains: int = DEFAULT_MIN_DOMAINS,
) -> DataFrame:
    pruned = prune_edges(edges, max_degree)
    ranked = components_and_rank(pruned, checkpoint_dir)
    return assemble_campaigns(ranked, pruned, domain_info, run_date, min_domains)
