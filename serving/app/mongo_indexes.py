"""Tạo index MongoDB theo contracts/mongodb/indexes.json (chạy lại được).

Chạy: `MONGODB_URI=... python -m serving.app.mongo_indexes` (user ứng dụng cần quyền dbAdmin).
"""

from __future__ import annotations

import json
import os
from pathlib import Path

INDEXES = Path(__file__).resolve().parents[2] / "contracts" / "mongodb" / "indexes.json"


def apply_indexes(db, spec: dict | None = None) -> list[str]:
    """Tạo mọi index trong spec; trả về danh sách `collection.tên_index` đã gửi lên."""
    spec = spec or json.loads(INDEXES.read_text(encoding="utf-8"))
    created = []
    for collection, indexes in spec.items():
        for index in indexes:
            options = {k: v for k, v in index.items() if k not in {"name", "keys"}}
            db[collection].create_index(list(index["keys"].items()), name=index["name"], **options)
            created.append(f"{collection}.{index['name']}")
    return created


def main() -> None:
    from pymongo import MongoClient

    uri = os.environ["MONGODB_URI"]
    db = MongoClient(uri, serverSelectionTimeoutMS=5000).get_default_database(default="scamradar")
    for name in apply_indexes(db):
        print("index:", name)


if __name__ == "__main__":
    main()
