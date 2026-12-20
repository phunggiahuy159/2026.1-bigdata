"""Nạp và gộp dữ liệu hiển thị theo schema trong contracts/mongodb.

Hiện đọc dữ liệu mẫu (`sample_data/`) vì cụm chưa có MongoDB; `Repository` là chỗ thay bằng
truy vấn MongoDB sau này mà không đổi các trang.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

SAMPLE_DIR = Path(__file__).resolve().parent / "sample_data"
Doc = dict


class Repository(Protocol):
    source: str

    def alerts(
        self,
        *,
        min_score: int = 0,
        brand: str | None = None,
        limit: int = 200,
        labelled_first: bool = False,
    ) -> list[Doc]:
        """Cảnh báo mới nhất trước, lọc theo điểm tối thiểu và thương hiệu. `labelled_first`:
        domain đã gán nhãn tay phishing, rồi suspicious, lên trước (xem `rank_labelled`)."""
        ...

    def alert(self, alert_id: str) -> Doc | None: ...

    def brands(self) -> list[str]: ...

    def domains(self, *, limit: int = 500) -> list[Doc]: ...

    def domain(self, domain_id: str) -> Doc | None: ...

    def campaigns(self, *, limit: int = 200) -> list[Doc]:
        """Chiến dịch của run_date mới nhất, nhiều domain nhất trước."""
        ...


@dataclass(frozen=True)
class SampleRepository:
    directory: Path = SAMPLE_DIR
    source: str = "dữ liệu mẫu"

    def _load(self, name: str) -> list[Doc]:
        return json.loads((self.directory / f"{name}.json").read_text(encoding="utf-8"))

    def alerts(
        self,
        *,
        min_score: int = 0,
        brand: str | None = None,
        limit: int = 200,
        labelled_first: bool = False,
    ) -> list[Doc]:
        rows = [
            a
            for a in self._load("alerts")
            if a["score"] >= min_score and (brand is None or a.get("brand_id") == brand)
        ]
        rows = sorted(rows, key=lambda a: a["alert_ts"], reverse=True)
        return (rank_labelled(rows) if labelled_first else rows)[:limit]

    def alert(self, alert_id: str) -> Doc | None:
        return next((a for a in self._load("alerts") if a["_id"] == alert_id), None)

    def brands(self) -> list[str]:
        return sorted({a["brand_id"] for a in self._load("alerts") if a.get("brand_id")})

    def domains(self, *, limit: int = 500) -> list[Doc]:
        return self._load("domains")[:limit]

    def domain(self, domain_id: str) -> Doc | None:
        return next((d for d in self._load("domains") if d["_id"] == domain_id), None)

    def campaigns(self, *, limit: int = 200) -> list[Doc]:
        return latest_campaigns(self._load("campaigns"))[:limit]


class MongoRepository:
    """Đọc `alerts` và `domains` của database `scamradar` theo contracts/mongodb (chỉ đọc)."""

    source = "MongoDB scamradar"

    def __init__(self, db) -> None:
        self._db = db

    @classmethod
    def from_uri(cls, uri: str, *, timeout_ms: int = 3000) -> MongoRepository:
        from pymongo import MongoClient

        client = MongoClient(uri, serverSelectionTimeoutMS=timeout_ms, appname="scamradar-serving")
        return cls(client.get_default_database(default="scamradar"))

    def alerts(
        self,
        *,
        min_score: int = 0,
        brand: str | None = None,
        limit: int = 200,
        labelled_first: bool = False,
    ) -> list[Doc]:
        query: dict = {"score": {"$gte": min_score}}
        if brand:
            query["brand_id"] = brand
        newest = list(self._db["alerts"].find(query).sort("alert_ts", -1).limit(limit))
        if not labelled_first:
            return newest
        labelled = self._db["alerts"].find({**query, "label_rank": {"$gte": 1}})
        return rank_labelled([*labelled.sort("alert_ts", -1).limit(limit), *newest])[:limit]

    def alert(self, alert_id: str) -> Doc | None:
        return self._db["alerts"].find_one({"_id": alert_id})

    def brands(self) -> list[str]:
        return sorted(b for b in self._db["alerts"].distinct("brand_id") if b)

    def domains(self, *, limit: int = 500) -> list[Doc]:
        """Điểm speed cao nhất, cộng các domain đã gán nhãn tay phishing hay suspicious."""
        top = list(self._db["domains"].find({}).sort("speed.score", -1).limit(limit))
        labelled = self._db["domains"].find({"label_rank": {"$gte": 1}})
        return list({d["_id"]: d for d in [*labelled.limit(limit), *top]}.values())

    def domain(self, domain_id: str) -> Doc | None:
        return self._db["domains"].find_one({"_id": domain_id})

    def campaigns(self, *, limit: int = 200) -> list[Doc]:
        # Contract (Vòng đời campaigns): chỉ đọc run_date lớn nhất, tránh trạng thái nửa vời
        top = self._db["campaigns"].find_one(
            {}, sort=[("run_date", -1)], projection={"run_date": 1}
        )
        if not top:
            return []
        cursor = self._db["campaigns"].find({"run_date": top["run_date"]})
        return list(cursor.sort("domain_count", -1).limit(limit))


def rank_labelled(rows: list[Doc]) -> list[Doc]:
    """Bỏ trùng theo `_id`, rồi xếp theo `label_rank` (phishing 2, suspicious 1, còn lại 0) và
    mới nhất trước. `label_rank` do labeling/push_labels.py ghi từ data/labels/manual_labels.csv."""
    unique = {r["_id"]: r for r in rows}.values()
    return sorted(unique, key=lambda r: (r.get("label_rank", 0), r["alert_ts"]), reverse=True)


def latest_campaigns(rows: list[Doc]) -> list[Doc]:
    """Giữ chiến dịch của run_date lớn nhất, nhiều domain nhất trước."""
    if not rows:
        return []
    top = max(r["run_date"] for r in rows)
    return sorted((r for r in rows if r["run_date"] == top), key=lambda r: -r["domain_count"])


def get_repository() -> Repository:
    """Chọn nguồn dữ liệu theo môi trường: `SCAMRADAR_DATA=sample|mongo`; mặc định `mongo`
    nếu có `MONGODB_URI`, ngược lại dùng dữ liệu mẫu."""
    mode = os.environ.get("SCAMRADAR_DATA") or (
        "mongo" if os.environ.get("MONGODB_URI") else "sample"
    )
    if mode == "sample":
        return SampleRepository()
    uri = os.environ.get("MONGODB_URI")
    if mode != "mongo" or not uri:
        raise RuntimeError("SCAMRADAR_DATA=mongo cần biến môi trường MONGODB_URI")
    return MongoRepository.from_uri(uri)


def effective(domain_doc: Doc) -> tuple[int, list[str], str]:
    """Điểm hiệu lực theo quy tắc hợp nhất: batch ghi đè speed khi có.

    Trả về (score, reasons, nguồn) với nguồn là `batch`, `speed` hoặc `none`. Contract chỉ bắt
    buộc `_id`, nên document có thể chỉ có `batch` (domain chưa từng có cảnh báo speed), chỉ có
    `speed`, hoặc chưa có cả hai (nguồn `none`, điểm 0).
    """
    batch = domain_doc.get("batch")
    if batch:
        return batch["score"], batch["reasons"], "batch"
    speed = domain_doc.get("speed")
    if speed:
        return speed["score"], speed["reasons"], "speed"
    return 0, [], "none"


def is_vn(domain: str) -> bool:
    return domain == "vn" or domain.endswith(".vn")


def fmt_ts(ms: int) -> str:
    """UTC mili giây sang chuỗi `YYYY-MM-DD HH:MM` (UTC)."""
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M")
