"""Đồng bộ gold.campaigns (P4) sang MongoDB `campaigns` theo "Vòng đời campaigns" của contract.

Chỉ giữ chiến dịch của `run_date` mới nhất: bỏ qua nếu ngày cũ hơn ngày đang có, upsert từng
chiến dịch, rồi xoá chiến dịch của ngày trước. Hàm thuần nhận collection để test bằng bản giả.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any


def campaign_document(row: dict[str, Any]) -> dict[str, Any]:
    """Một dòng gold.campaigns -> document `campaigns` (thời gian mili giây, asns là long)."""

    from bson import Int64  # contract: asns kiểu long; int nhỏ sẽ thành int32 nếu không ép

    def ms(value) -> int | None:
        return None if value is None else int(value)

    return {
        "_id": row["campaign_id"],
        "run_date": str(row["run_date"]),
        "domain_count": int(row["domain_count"]),
        "domains": list(row["domains"]),
        "brands": list(row.get("brands") or []),
        "shared_ips": list(row.get("shared_ips") or []),
        "shared_nameservers": list(row.get("shared_nameservers") or []),
        "asns": [Int64(a) for a in (row.get("asns") or [])],
        "hub_node": row.get("hub_node"),
        "hub_rank": None if row.get("hub_rank") is None else float(row["hub_rank"]),
        "first_seen_ts": ms(row.get("first_seen_ts_ms")),
        "last_seen_ts": ms(row.get("last_seen_ts_ms")),
    }


def sync_campaigns(coll, docs: Iterable[dict[str, Any]], run_date: str) -> dict[str, int]:
    """Ghi các document của `run_date`; trả về số liệu để in log."""
    current = coll.find_one({}, sort=[("run_date", -1)], projection={"run_date": 1})
    if current and current["run_date"] > run_date:
        return {"written": 0, "deleted": 0, "skipped": 1}
    n = 0
    for doc in docs:
        coll.replace_one({"_id": doc["_id"]}, doc, upsert=True)
        n += 1
    deleted = coll.delete_many({"run_date": {"$lt": run_date}}).deleted_count
    return {"written": n, "deleted": deleted, "skipped": 0}
