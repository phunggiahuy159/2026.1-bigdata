"""scamradar_core: chuẩn hoá domain và chấm điểm mạo danh thương hiệu (dùng chung stream, batch)."""

from .brands import Brand, load_brands, load_brands_text
from .domain import DomainParts, parse, refang, registered_domain, to_ascii, to_unicode
from .features import edit_distance, entropy, lexical_features
from .matching import match_brand
from .scoring import Scorer, ScoreResult, score_domain

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "Brand",
    "DomainParts",
    "ScoreResult",
    "Scorer",
    "edit_distance",
    "entropy",
    "lexical_features",
    "load_brands",
    "load_brands_text",
    "match_brand",
    "parse",
    "refang",
    "registered_domain",
    "score_domain",
    "to_ascii",
    "to_unicode",
]
