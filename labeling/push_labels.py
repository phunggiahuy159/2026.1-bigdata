"""Ghi nhãn tay (data/labels/manual_labels.csv) vào MongoDB để dashboard đưa domain đã kiểm lên đầu.

Mỗi domain trong CSV (dạng vô hiệu hoá, `abc[.]com`) được ghi `manual_label` và `label_rank`
(phishing 2, suspicious 1, clean 0) vào `domains` (theo `_id`) và mọi `alerts` của domain đó.
Chạy lại được; không đổi điểm. Chạy: `MONGODB_URI=... python -m labeling.push_labels`
(user cần quyền ghi `scamradar`).
"""

from __future__ import annotations

import csv
import os
from pathlib import Path

LABELS = Path(__file__).resolve().parents[1] / "data" / "labels" / "manual_labels.csv"
LABEL_RANK = {"phishing": 2, "suspicious": 1, "clean": 0}


def refang(domain: str) -> str:
    return domain.strip().replace("[.]", ".")


def label_updates(rows: list[dict]) -> dict[str, dict]:
    """domain thật -> các trường cần ghi; nhãn lạ thì bỏ qua."""
    return {
        refang(r["domain"]): {"manual_label": r["label"], "label_rank": LABEL_RANK[r["label"]]}
        for r in rows
        if r.get("label") in LABEL_RANK
    }


def push(db, updates: dict[str, dict]) -> tuple[int, int]:
    domains = alerts = 0
    for domain, fields in updates.items():
        domains += db["domains"].update_one({"_id": domain}, {"$set": fields}).matched_count
        alerts += db["alerts"].update_many({"domain": domain}, {"$set": fields}).matched_count
    return domains, alerts


def main() -> None:
    from pymongo import MongoClient

    with LABELS.open(encoding="utf-8") as f:
        updates = label_updates(list(csv.DictReader(f)))
    db = MongoClient(os.environ["MONGODB_URI"]).get_default_database(default="scamradar")
    domains, alerts = push(db, updates)
    print(f"{len(updates)} nhãn: khớp {domains} domain, {alerts} cảnh báo")


if __name__ == "__main__":
    main()
