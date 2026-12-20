"""Dựng dữ liệu hiển thị cho từng trang. Mọi domain đi qua `display_domain` ở đây,
nên trang Streamlit không bao giờ nhận domain thô."""

from __future__ import annotations

from serving.app.data import Doc, effective, fmt_ts, is_vn
from serving.app.defang import defang_value, display_domain


def feed_rows(alerts: list[Doc], *, min_score: int = 0, brand: str | None = None) -> list[dict]:
    rows = []
    for alert in alerts:
        if alert["score"] < min_score or (brand and alert.get("brand_id") != brand):
            continue
        rows.append(
            {
                "Thời điểm (UTC)": fmt_ts(alert["alert_ts"]),
                "Domain": display_domain(alert["domain"]),
                "Thương hiệu": alert.get("brand_id") or "",
                "Điểm": alert["score"],
                "Nhãn tay": alert.get("manual_label") or "",
                "Lý do": ", ".join(defang_value(alert["reasons"])),
            }
        )
    return rows


def domain_options(domains: list[Doc]) -> dict[str, str]:
    """Nhãn hiển thị (đã vô hiệu hoá) sang `_id` thật: domain gán nhãn tay phishing, rồi
    suspicious, lên trước; trong mỗi nhóm điểm giảm dần."""
    ordered = sorted(domains, key=lambda d: (d.get("label_rank", 0), effective(d)[0]), reverse=True)
    return {display_domain(d["_id"]): d["_id"] for d in ordered}


def domain_detail(doc: Doc) -> dict:
    score, reasons, source = effective(doc)
    speed = doc.get("speed") or {}
    batch = doc.get("batch") or {}
    enrichment = batch.get("enrichment") or {}
    return {
        "domain": display_domain(doc["_id"]),
        "brand": doc.get("brand_id") or "",
        "score": score,
        "source": source,
        "reasons": defang_value(reasons),
        "speed_score": speed.get("score"),
        "batch_score": batch.get("score"),
        "manual_label": doc.get("manual_label") or "",
        "first_seen": fmt_ts(speed["first_seen_ts"]) if "first_seen_ts" in speed else "",
        "campaign_id": batch.get("campaign_id"),
        "enrichment": defang_value(
            {
                "ips": [*enrichment.get("a_records", []), *enrichment.get("aaaa_records", [])],
                "nameservers": enrichment.get("ns_records", []),
                "asn": enrichment.get("asn", []),
                "asn_org": enrichment.get("asn_org", []),
                "country": enrichment.get("country", []),
                "dns_status": enrichment.get("dns_status"),
            }
        ),
    }


def vn_rows(domains: list[Doc]) -> list[dict]:
    rows = []
    for doc in domains:
        if not is_vn(doc["_id"]):
            continue
        score, reasons, source = effective(doc)
        rows.append(
            {
                "Domain": display_domain(doc["_id"]),
                "Thương hiệu": doc.get("brand_id") or "",
                "Điểm": score,
                "Nguồn điểm": source,
                "Lý do": ", ".join(defang_value(reasons)),
            }
        )
    return sorted(rows, key=lambda r: r["Điểm"], reverse=True)


def alert_options(alerts: list[Doc]) -> dict[str, str]:
    """Nhãn hiển thị (đã vô hiệu hoá) sang `_id` của cảnh báo, mới nhất trước."""
    options: dict[str, str] = {}
    for alert in alerts:
        label = (
            f"{fmt_ts(alert['alert_ts'])} · {display_domain(alert['domain'])} · {alert['score']}"
        )
        options[label] = alert["_id"]
    return options


def alert_detail(alert: Doc, domain_doc: Doc | None = None) -> dict:
    """Chi tiết một cảnh báo; nếu có document `domains` tương ứng thì kèm điểm hiệu lực."""
    detail = {
        "domain": display_domain(alert["domain"]),
        "fqdn": display_domain(alert["fqdn"]) if alert.get("fqdn") else "",
        "brand": alert.get("brand_id") or "",
        "score": alert["score"],
        "reasons": defang_value(alert["reasons"]),
        "alert_time": fmt_ts(alert["alert_ts"]),
        "effective": None,
    }
    if domain_doc is not None:
        score, _, source = effective(domain_doc)
        detail["effective"] = {"score": score, "source": source}
    return detail


def merge_status(doc: Doc) -> str:
    """`both` | `speed_only` | `batch_only` | `none`: domain đã có điểm từ những tầng nào."""
    has_speed, has_batch = bool(doc.get("speed")), bool(doc.get("batch"))
    if has_speed and has_batch:
        return "both"
    if has_speed:
        return "speed_only"
    return "batch_only" if has_batch else "none"


def merge_rows(domains: list[Doc], *, status: str | None = None) -> list[dict]:
    """Mỗi domain một dòng: điểm speed, điểm batch, điểm hiệu lực (batch ghi đè), chênh lệch."""
    rows = []
    for d in sorted(domains, key=lambda x: effective(x)[0], reverse=True):
        st_ = merge_status(d)
        if status and st_ != status:
            continue
        speed = (d.get("speed") or {}).get("score")
        batch = d.get("batch") or {}
        score, _, source = effective(d)
        rows.append(
            {
                "Domain": display_domain(d["_id"]),
                "Speed": speed,
                "Batch": batch.get("score"),
                "Hiệu lực": score,
                "Nguồn": source,
                "Chênh (batch - speed)": (
                    batch["score"] - speed if speed is not None and batch else None
                ),
                "Mô hình": batch.get("model_version"),
                "Trạng thái": st_,
            }
        )
    return rows


def campaign_rows(campaigns: list[Doc]) -> list[dict]:
    """Bảng chiến dịch: mọi domain, IP, nameserver đều vô hiệu hoá."""
    return [
        {
            "Chiến dịch": c["_id"],
            "Số domain": c["domain_count"],
            "Thương hiệu": ", ".join(c.get("brands") or []),
            "Hạ tầng trung tâm": defang_value(c["hub_node"]) if c.get("hub_node") else "",
            "Lần đầu thấy (UTC)": fmt_ts(c["first_seen_ts"]) if c.get("first_seen_ts") else "",
            "Lần cuối thấy (UTC)": fmt_ts(c["last_seen_ts"]) if c.get("last_seen_ts") else "",
        }
        for c in campaigns
    ]


def campaign_detail(c: Doc) -> dict:
    return {
        "id": c["_id"],
        "run_date": c["run_date"],
        "domains": [display_domain(d) for d in c["domains"]],
        "brands": list(c.get("brands") or []),
        "shared_ips": defang_value(list(c.get("shared_ips") or [])),
        "shared_nameservers": defang_value(list(c.get("shared_nameservers") or [])),
        "asns": [int(a) for a in c.get("asns") or []],
        "hub_node": defang_value(c["hub_node"]) if c.get("hub_node") else None,
        "hub_rank": c.get("hub_rank"),
    }


def live_top_rows(top: list[tuple[str, int]]) -> list[dict]:
    """Bảng top domain nghi vấn trong 1 giờ (Redis), domain đã vô hiệu hoá."""
    return [{"Domain": display_domain(domain), "Điểm": score} for domain, score in top]


def live_brand_rows(counts: dict[str, int]) -> list[dict]:
    """Số chứng chỉ khớp thương hiệu trong 60 phút qua, bỏ thương hiệu 0, nhiều nhất trước."""
    rows = [{"Thương hiệu": b, "Chứng chỉ (60 phút)": n} for b, n in counts.items() if n > 0]
    return sorted(rows, key=lambda r: (-r["Chứng chỉ (60 phút)"], r["Thương hiệu"]))
