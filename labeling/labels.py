"""Ánh xạ nhãn tay (CSV, ba giá trị) sang nhãn của silver.labels (phishing | benign)."""

from __future__ import annotations

CSV_LABELS = {"phishing", "suspicious", "clean", "skip"}
_TO_SILVER = {"phishing": "phishing", "clean": "benign"}


def to_silver_label(csv_label: str) -> str | None:
    """Trả về nhãn ghi vào silver.labels, hoặc None nếu dòng không được ghi."""
    label = csv_label.strip().lower()
    if label not in CSV_LABELS:
        raise ValueError(f"nhãn không hợp lệ: {csv_label!r}")
    return _TO_SILVER.get(label)


SB_BENIGN_CONFIDENCE = (
    0.7  # "không bị đánh dấu" là bằng chứng yếu, thấp hơn nhãn phishing của Google
)
SB_PHISHING_CONFIDENCE = 1.0


def verdict_to_label(is_phishing: bool, benign_sample: bool) -> tuple[str, float] | None:
    """Nhãn silver.labels (label, confidence) từ kết quả Safe Browsing, hoặc None.

    - bị đánh dấu SOCIAL_ENGINEERING/MALWARE -> phishing;
    - không bị đánh dấu: chỉ là `benign` khi domain thuộc mẫu lành (domain chính chủ hoặc không có
      tín hiệu mạo danh); với domain ứng viên (có cảnh báo) thì KHÔNG ghi gì, vì chưa bị Google
      đánh dấu không có nghĩa là sạch.
    """
    if is_phishing:
        return "phishing", SB_PHISHING_CONFIDENCE
    return ("benign", SB_BENIGN_CONFIDENCE) if benign_sample else None
