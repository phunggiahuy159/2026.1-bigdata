"""Đánh giá cảnh báo bằng mẫu đã gán nhãn (data/labels/manual_labels.csv + alert_sample_scores.csv).

Mẫu lấy ngẫu nhiên (seed 20261220) từ MongoDB thật ngày 12/12/2026:
- tầng S: 120 domain trong 8.419 domain có cảnh báo speed, để ước lượng precision của cảnh báo;
- tầng B: 80 domain trong 664 domain có cả điểm speed và điểm batch, để so sánh hai điểm.
Nhãn: LLM gán theo labeling/RULES.md chỉ từ tên domain (không mở domain),
một thành viên duyệt từng dòng.

Chạy: python labeling/eval_alerts.py
"""

from __future__ import annotations

import csv
import math
from collections import Counter
from pathlib import Path

DATA = Path(__file__).resolve().parents[1] / "data" / "labels"


def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    """Khoảng tin cậy Wilson 95% cho tỉ lệ k/n."""
    if n == 0:
        return (0.0, 0.0)
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (max(0.0, c - h), min(1.0, c + h))


def average_precision(scores: list[float], positive: list[bool]) -> float:
    """AP như sklearn: tính tại mỗi ngưỡng điểm khác nhau, điểm bằng nhau đi cùng một bước."""
    total = sum(positive)
    if total == 0:
        return 0.0
    ap, tp, seen, prev_recall = 0.0, 0, 0, 0.0
    for t in sorted(set(scores), reverse=True):
        group = [p for s, p in zip(scores, positive, strict=True) if s == t]
        tp += sum(group)
        seen += len(group)
        recall = tp / total
        ap += (recall - prev_recall) * (tp / seen)
        prev_recall = recall
    return ap


def band(score: int, edges: tuple[int, ...]) -> str:
    """Nhãn khoảng điểm, ví dụ edges (50, 60) -> '<50', '50-59', '60+'."""
    lo = None
    for e in edges:
        if score < e:
            return f"<{e}" if lo is None else f"{lo}-{e - 1}"
        lo = e
    return f"{lo}+"


def load() -> list[dict]:
    labels = {r["domain"]: r for r in csv.DictReader((DATA / "manual_labels.csv").open())}
    rows = []
    for r in csv.DictReader((DATA / "alert_sample_scores.csv").open()):
        lab = labels[r["domain"]]
        rows.append({**r, "label": lab["label"], "llm_label": lab["llm_label"]})
    return rows


def report(rows: list[dict]) -> str:
    out = []
    changed = sum(r["label"] != r["llm_label"] for r in rows)
    out.append(
        f"Nhãn: {dict(Counter(r['label'] for r in rows))}; người duyệt đổi {changed}/{len(rows)}"
    )
    s = [r for r in rows if r["stratum"] == "S"]
    k = sum(r["label"] == "phishing" for r in s)
    k2 = sum(r["label"] in ("phishing", "suspicious") for r in s)
    for name, kk in (("phishing", k), ("phishing hoặc suspicious", k2)):
        lo, hi = wilson(kk, len(s))
        out.append(
            f"S: precision ({name}) {kk}/{len(s)} = {kk / len(s):.2f} (95% CI {lo:.2f}-{hi:.2f})"
        )
    for b in sorted({band(int(r["speed_score"]), (50, 60)) for r in s}):
        g = [r for r in s if band(int(r["speed_score"]), (50, 60)) == b]
        kp = sum(r["label"] == "phishing" for r in g)
        out.append(f"S: speed {b}: {kp}/{len(g)} phishing")
    b_rows = [r for r in rows if r["stratum"] == "B"]
    pos = [r["label"] == "phishing" for r in b_rows]
    out.append(
        f"B: {sum(pos)}/{len(b_rows)} phishing (AP ngẫu nhiên = {sum(pos) / len(b_rows):.3f})"
    )
    for col in ("speed_score", "batch_score"):
        ap = average_precision([float(r[col]) for r in b_rows], pos)
        out.append(f"B: AP theo {col} = {ap:.3f}")
    return "\n".join(out)


if __name__ == "__main__":
    print(report(load()))
