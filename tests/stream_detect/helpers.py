"""Dữ liệu thử: tên viết dạng vô hiệu hoá `a[.]b`, `fang` đưa về dạng thật chỉ trong bộ nhớ test."""

import hashlib
import json

T0 = 1_760_000_000_000  # mili giây UTC


def fang(name: str) -> str:
    return name.replace("[.]", ".")


def sha(label: str) -> str:
    return hashlib.sha256(label.encode()).hexdigest()


def record(label: str, names: list[str], seen_ts: int = T0, update_type: str = "X509LogEntry"):
    return {
        "sha256": sha(label),
        "seen_ts": seen_ts,
        "collector_id": "test",
        "update_type": update_type,
        "cert_index": 1,
        "source": {"name": "log", "url": "hxxps://log[.]example/"},
        "not_before": seen_ts,
        "not_after": seen_ts + 86_400_000,
        "all_domains": [fang(n) for n in names],
    }


def kafka_value(rec) -> bytes:
    return json.dumps(rec).encode()
