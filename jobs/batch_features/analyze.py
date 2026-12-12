"""Đặc trưng từ vựng và thương hiệu của một domain gốc (hàm Python thuần, dùng trong UDF).

Dùng scamradar_core để khớp hệt speed layer: `parse`, `lexical_features`, `match_brand`. Danh mục
thương hiệu nạp một lần mỗi tiến trình (worker Python của executor) từ SCAMRADAR_BRANDS hoặc
data/reference/brands.yaml.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache

from scamradar_core import load_brands, match_brand, parse
from scamradar_core.features import lexical_features
from scamradar_core.matching import build_index

MAX_SUBDOMAINS = 50  # chỉ xét tối đa 50 subdomain (sắp theo thứ tự chữ) để UDF có chi phí chặn trên


@dataclass(frozen=True)
class Catalog:
    index: list
    official: dict  # domain -> brand_id (chính chủ đã xác minh)
    unverified: dict  # domain -> brand_id (other_domains, chưa xác minh nhưng vẫn coi là chính chủ)


@lru_cache(maxsize=1)
def catalog() -> Catalog:
    brands = load_brands()
    return Catalog(
        build_index(brands),
        {d: b.brand_id for b in brands for d in b.official_domains},
        {d: b.brand_id for b in brands for d in b.other_domains},
    )


def analyze(registered: str, subdomains: list[str] | None) -> dict:
    """Đặc trưng của domain gốc `registered` (ASCII) cùng các subdomain đã thấy trong ngày.

    Trả dict khớp struct của `FEATURE_SCHEMA`. Domain chính chủ có brand_id là thương hiệu sở hữu,
    is_official_domain true và brand_match_kind NULL (không bao giờ là domain mạo danh).
    """
    p = parse(registered)
    subs = sorted({s for s in (subdomains or []) if s})[:MAX_SUBDOMAINS]
    cat = catalog()
    f = lexical_features(p.label, p.suffix, p.is_idn, ".".join(subs))
    out = {
        "label_length": f.length,
        "hyphen_count": f.hyphens,
        "digit_ratio": f.digit_ratio,
        "label_entropy": f.entropy,
        "is_idn": f.is_idn,
        "has_confusables": f.has_confusables,
        "risky_tld": f.risky_tld,
        "keyword_hits": list(f.keywords),
        "brands": [],
        "brand_id": None,
        "brand_match_kind": None,
        "brand_distance": None,
        "is_official_domain": False,
    }
    owner = cat.official.get(p.registered) or cat.unverified.get(p.registered)
    if owner:
        out.update(brands=[owner], brand_id=owner, is_official_domain=True)
        return out

    found: dict[str, None] = {}  # giữ thứ tự: khớp nhãn đăng ký trước
    m = match_brand(p.label, cat.index)
    if m:
        found[m.brand_id] = None
        out.update(brand_id=m.brand_id, brand_match_kind=m.kind)
        out["brand_distance"] = m.distance if m.kind == "fuzzy" else None
    for sub in subs:
        sm = match_brand(_unicode_subdomain(sub), cat.index)
        if (
            sm and sm.kind != "fuzzy"
        ):  # như Scorer: subdomain chỉ tính khớp nguyên văn hoặc đồng hình
            found.setdefault(sm.brand_id, None)
            if out["brand_id"] is None:
                out.update(brand_id=sm.brand_id, brand_match_kind=sm.kind)
    out["brands"] = list(found)
    return out


def _unicode_subdomain(sub: str) -> str:
    return parse(f"{sub}.example.com").subdomain or sub
