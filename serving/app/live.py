"""Đọc số liệu live từ Redis theo contracts/redis (chỉ đọc, không KEYS/SCAN).

Mọi lỗi (thiếu REDIS_URL, không kết nối được, timeout) trả về rỗng; không bao giờ ném ra trang.
Chế độ dữ liệu mẫu (`SCAMRADAR_DATA=sample`, hoặc không có MONGODB_URI) thì không chạm Redis.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from functools import lru_cache

TOP_KEY = "top:suspicious:1h"
WINDOW_MINUTES = 60
SOCKET_TIMEOUT_S = 1.0


def live_enabled() -> bool:
    """Chỉ đọc Redis khi ứng dụng đang chạy ở chế độ mongo (cùng quy tắc `get_repository`)."""
    mode = os.environ.get("SCAMRADAR_DATA") or (
        "mongo" if os.environ.get("MONGODB_URI") else "sample"
    )
    return mode == "mongo"


@lru_cache(maxsize=2)
def _client(url: str):
    import redis

    return redis.Redis.from_url(
        url,
        socket_connect_timeout=SOCKET_TIMEOUT_S,
        socket_timeout=SOCKET_TIMEOUT_S,
        decode_responses=True,
    )


def get_client():
    """Client Redis từ `REDIS_URL`, hoặc None khi tắt/thiếu cấu hình/lỗi."""
    url = os.environ.get("REDIS_URL")
    if not live_enabled() or not url:
        return None
    try:
        return _client(url)
    except Exception:  # noqa: BLE001 - URL sai định dạng cũng chỉ làm mất phần live
        return None


def minute_keys(brand: str, now: datetime, minutes: int = WINDOW_MINUTES) -> list[str]:
    """`cnt:{brand}:{YYYYMMDDHHMM}` (UTC) cho `minutes` phút gần nhất, gồm cả phút hiện tại."""
    now = now.astimezone(UTC)
    return [
        f"cnt:{brand}:{(now - timedelta(minutes=i)).strftime('%Y%m%d%H%M')}" for i in range(minutes)
    ]


def top_suspicious(n: int = 10, client=None) -> list[tuple[str, int]]:
    """n domain điểm cao nhất trong `top:suspicious:1h` (domain thô, chưa vô hiệu hoá)."""
    client = client if client is not None else get_client()
    if client is None:
        return []
    try:
        pairs = client.zrevrange(TOP_KEY, 0, n - 1, withscores=True)
        return [(str(domain), int(score)) for domain, score in pairs]
    except Exception:  # noqa: BLE001
        return []


def brand_counts(
    brands: list[str], now: datetime | None = None, client=None
) -> dict[str, int] | None:
    """Tổng chứng chỉ khớp từng thương hiệu trong 60 phút qua; khoá thiếu tính là 0.

    Trả None khi Redis không dùng được (khác với {brand: 0}).
    """
    if not brands:
        return {}
    client = client if client is not None else get_client()
    if client is None:
        return None
    now = now or datetime.now(UTC)
    keys = [k for b in brands for k in minute_keys(b, now)]
    try:
        values = client.mget(keys)
    except Exception:  # noqa: BLE001
        return None
    totals = dict.fromkeys(brands, 0)
    for key, value in zip(keys, values, strict=True):
        if value is not None:
            try:
                totals[key.split(":")[1]] += int(value)
            except ValueError:
                continue
    return totals
