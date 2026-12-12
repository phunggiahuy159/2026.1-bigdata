"""Làm giàu một domain: DNS (A, AAAA, NS, MX) qua resolver và ASN/quốc gia của từng IP.

Hàm thuần theo nghĩa không đụng Spark; test bằng resolver giả. Không có kết nối nào tới domain hay
IP: IP chỉ được tra trong bảng ASN cục bộ.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Protocol

from enrichment.asn import AsnDatabase
from enrichment.dnsclient import (
    AAAA,
    MX,
    NS,
    RCODE_NXDOMAIN,
    RCODE_OK,
    RCODE_REFUSED,
    RCODE_SERVFAIL,
    A,
    DnsError,
    DnsTimeout,
    Response,
    defang,
)

log = logging.getLogger("enrichment")

FAIL_STATUS = {RCODE_NXDOMAIN: "nxdomain", RCODE_SERVFAIL: "servfail", RCODE_REFUSED: "refused"}


class Querier(Protocol):
    def query(self, name: str, qtype: int) -> Response: ...


def _ask(resolver: Querier, domain: str, qtype: int) -> tuple[list[str], str | None]:
    """Trả (bản ghi, trạng thái lỗi hoặc None)."""
    try:
        resp = resolver.query(domain, qtype)
    except DnsTimeout:
        return [], "timeout"
    except (DnsError, ValueError):
        return [], "error"
    if resp.rcode == RCODE_OK:
        return sorted(set(resp.records)), None
    return [], FAIL_STATUS.get(resp.rcode, "error")


def enrich_domain(
    domain: str, resolver: Querier, asn_db: AsnDatabase, now: datetime
) -> dict[str, object]:
    """Một dòng silver.enrichment (cộng mx_records) cho domain gốc đã ở dạng punycode."""
    a, status = _ask(resolver, domain, A)
    out: dict[str, object] = {
        "registered_domain": domain,
        "lookup_ts": now,
        "a_records": a,
        "aaaa_records": [],
        "ns_records": [],
        "mx_records": [],
        "asn": [],
        "asn_org": [],
        "country": [],
        "dns_status": status or "ok",
    }
    if status:
        # A không trả lời được: bỏ các truy vấn còn lại để không nhân thời gian chờ
        log.info("dns %s: %s", defang(domain), status)
        return out
    failure = None
    for key, qtype in (("aaaa_records", AAAA), ("ns_records", NS), ("mx_records", MX)):
        records, err = _ask(resolver, domain, qtype)
        out[key] = records
        failure = failure or err
    if failure:
        out["dns_status"] = failure
    elif not any(out[k] for k in ("a_records", "aaaa_records", "ns_records", "mx_records")):
        out["dns_status"] = "nodata"
    ips = list(out["a_records"]) + list(out["aaaa_records"])  # type: ignore[arg-type]
    infos = [asn_db.lookup(ip) for ip in ips]
    out["asn"] = [i.asn if i else None for i in infos]
    out["asn_org"] = [i.org if i else None for i in infos]
    out["country"] = [i.country if i else None for i in infos]
    return out


def enrich_domains(
    domains: list[str], resolver: Querier, asn_db: AsnDatabase, now: datetime
) -> list[dict[str, object]]:
    """Làm giàu tuần tự (đơn luồng, giới hạn tốc độ nằm ở resolver); mỗi domain tra một lần."""
    seen: dict[str, dict[str, object]] = {}
    for d in domains:
        if d not in seen:
            seen[d] = enrich_domain(d, resolver, asn_db, now)
    return list(seen.values())
