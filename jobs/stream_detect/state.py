"""Trạng thái theo domain gốc: chỉ phát cảnh báo khi domain mới hoặc điểm tăng.

Hàm `detect` dùng cho `applyInPandasWithState`; viết thuần Python/pandas (nhận GroupState) nên test
được mà không cần Spark. State mỗi domain: lần đầu thấy, số chứng chỉ, điểm của cảnh báo gần nhất.
State bị xoá khi domain im lặng quá `STATE_TTL_MS` (timeout theo event time, cần watermark).
"""

from __future__ import annotations

from collections.abc import Iterator

import pandas as pd

ALERT_SCHEMA = (
    "domain string, brand_id string, score int, reasons array<string>, fqdn string, sha256 string, "
    "alert_type string, prev_score int, alert_ts long, first_seen_ts long, cert_count long, "
    "rule_version string"
)
STATE_SCHEMA = "first_seen_ts long, cert_count long, last_alert_score int"
ALERT_COLUMNS = [f.split()[0] for f in ALERT_SCHEMA.replace("array<string>", "array").split(", ")]

DEFAULT_TTL_MS = 24 * 3600 * 1000


def empty_alerts() -> pd.DataFrame:
    return pd.DataFrame({c: pd.Series(dtype="object") for c in ALERT_COLUMNS})


def make_detect(rule_version: str, ttl_ms: int = DEFAULT_TTL_MS):
    """Hàm cho applyInPandasWithState (khoá là tuple một phần tử: domain gốc)."""

    def detect(key, pdf_iter: Iterator[pd.DataFrame], state) -> Iterator[pd.DataFrame]:
        domain = key[0]
        if state.hasTimedOut:
            state.remove()
            yield empty_alerts()
            return
        rows = pd.concat(list(pdf_iter), ignore_index=True)
        if rows.empty:
            yield empty_alerts()
            return
        rows = rows.sort_values(["seen_ts", "sha256"], kind="stable").reset_index(drop=True)
        if state.exists:
            first_seen, cert_count, last_score = state.get
        else:
            first_seen, cert_count, last_score = None, 0, -1
        batch_first = int(rows["seen_ts"].min())
        first_seen = batch_first if first_seen is None else min(int(first_seen), batch_first)
        cert_count = int(cert_count) + int(rows["sha256"].nunique())
        best = rows.loc[rows["score"].idxmax()]  # cùng điểm thì chứng chỉ sớm nhất
        best_score = int(best["score"])
        alerts = empty_alerts()
        if last_score < 0 or best_score > last_score:
            alerts = pd.DataFrame(
                [
                    {
                        "domain": domain,
                        "brand_id": best["brand_id"],
                        "score": best_score,
                        "reasons": list(best["reasons"]),
                        "fqdn": best["fqdn"],
                        "sha256": best["sha256"],
                        "alert_type": "new_domain" if last_score < 0 else "score_increase",
                        "prev_score": None if last_score < 0 else int(last_score),
                        # lấy từ dữ liệu, không từ đồng hồ: chạy lại batch ra cùng cảnh báo
                        "alert_ts": int(best["seen_ts"]),
                        "first_seen_ts": int(first_seen),
                        "cert_count": int(cert_count),
                        "rule_version": rule_version,
                    }
                ],
                columns=ALERT_COLUMNS,
            )
            last_score = best_score
        state.update((int(first_seen), int(cert_count), int(last_score)))
        state.setTimeoutTimestamp(
            max(int(rows["seen_ts"].max()), state.getCurrentWatermarkMs()) + ttl_ms
        )
        yield alerts

    return detect


def track_domains(scored, rule_version: str, ttl_ms: int = DEFAULT_TTL_MS):
    """DataFrame điểm theo tên -> cảnh báo theo domain gốc (applyInPandasWithState, event time)."""
    return scored.groupBy("domain").applyInPandasWithState(
        make_detect(rule_version, ttl_ms),
        outputStructType=ALERT_SCHEMA,
        stateStructType=STATE_SCHEMA,
        outputMode="Append",  # mỗi dòng ra là cảnh báo đã chốt, không bao giờ bị sửa lại
        timeoutConf="EventTimeTimeout",
    )
