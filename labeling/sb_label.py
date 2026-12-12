"""Tra Safe Browsing cho domain ứng viên và một mẫu domain lành, ghi CSV nhãn rút gọn.

    MONGODB_URI=... SAFE_BROWSING_API_KEY=... python -m labeling.sb_label --out /đường/dẫn/sb.csv

Ứng viên: domain có cảnh báo trong MongoDB `alerts`. Mẫu lành: domain trong `domains` có điểm
hiệu lực thấp và không có cảnh báo. Chỉ domain đi vào thân yêu cầu tới API của Google; chương trình
KHÔNG mở, tải hay phân giải domain nào. Không lưu phản hồi thô, không in domain hay key ra log.
CSV đầu ra (domain, label, label_source, labeled_ts, confidence, threats) nằm ngoài repo: dùng
`jobs/batch_ml/job.py sb-labels --csv ...` để ghi vào silver.labels.
"""

from __future__ import annotations

import argparse
import csv
import os
import random
import time

from labeling.labels import verdict_to_label
from labeling.safebrowsing import SafeBrowsingClient

FIELDS = ["domain", "label", "label_source", "labeled_ts", "confidence", "threats"]


def pick_candidates(db, limit: int) -> list[str]:
    """Domain có cảnh báo, mới nhất trước (distinct theo domain)."""
    seen: dict[str, None] = {}
    for a in db["alerts"].find({}, {"domain": 1}).sort("alert_ts", -1):
        seen.setdefault(a["domain"], None)
        if len(seen) >= limit:
            break
    return list(seen)


def pick_benign_sample(db, exclude: set[str], size: int, seed: int = 7) -> list[str]:
    """Mẫu ngẫu nhiên (seed cố định) domain điểm hiệu lực thấp, không thuộc ứng viên."""
    low = [
        d["_id"]
        for d in db["domains"].find({"batch.score": {"$lte": 5}}, {"_id": 1}).limit(size * 20)
        if d["_id"] not in exclude
    ]
    random.Random(seed).shuffle(low)
    return low[:size]


def label_rows(client: SafeBrowsingClient, domains: list[str], *, benign_sample: bool, now_ms: int):
    for v in client.check(domains):
        got = verdict_to_label(v.is_phishing, benign_sample)
        if got:
            label, conf = got
            yield {
                "domain": v.domain, "label": label, "label_source": "safe_browsing",
                "labeled_ts": now_ms, "confidence": conf, "threats": "|".join(v.threats),
            }  # fmt: skip


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    p.add_argument("--candidates", type=int, default=2000)
    p.add_argument("--benign", type=int, default=2000)
    p.add_argument("--min-interval", type=float, default=1.0, help="giây giữa hai lời gọi API")
    args = p.parse_args()
    from pymongo import MongoClient

    db = MongoClient(
        os.environ["MONGODB_URI"], serverSelectionTimeoutMS=10000
    ).get_default_database(default="scamradar")
    client = SafeBrowsingClient(min_interval=args.min_interval)
    cands = pick_candidates(db, args.candidates)
    benign = pick_benign_sample(db, set(cands), args.benign)
    now = int(time.time() * 1000)
    rows = list(label_rows(client, cands, benign_sample=False, now_ms=now))
    rows += list(label_rows(client, benign, benign_sample=True, now_ms=now))
    with open(args.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    phish = sum(r["label"] == "phishing" for r in rows)
    print(f"candidates={len(cands)} benign_sample={len(benign)} phishing={phish} rows={len(rows)}")


if __name__ == "__main__":
    main()
