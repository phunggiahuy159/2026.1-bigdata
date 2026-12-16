"""Bộ lọc rẻ chạy phía JVM, đặt trước UDF chấm điểm (tuỳ chọn PREFILTER).

Chỉ tên có thể khớp thương hiệu mới vào Python. Regex sinh từ brands.yaml theo đúng luật của
`scamradar_core.matching`: từ khoá ngắn (< 5 ký tự, alias) cần có nguyên từ khoá; từ khoá 5-11 ký
tự cần khớp trọn với tối đa một lần sửa (thay, xoá, chèn); từ khoá >= 12 ký tự (cho sai 2) cần có
ÍT NHẤT MỘT trong 3 đoạn nguyên vẹn (nguyên lý chuồng bồ câu như `match_brand`). Mỗi ký tự được
nới theo bảng nhầm lẫn (số giả chữ, `rn`~m, `vv`~w, `cl`~d), nên lọc là tập cha của khớp exact,
homoglyph và fuzzy. Tên có `xn--` hoặc ký tự ngoài ASCII luôn được giữ.

Giới hạn: tên KHÔNG khớp thương hiệu nhưng điểm >= MIN_SCORE nhờ từ khoá lừa đảo, TLD rủi ro...
(trần 60) bị lọc bỏ; xem docs/benchmarks/streaming.md.
"""

from __future__ import annotations

import re

from pyspark.sql import Column
from pyspark.sql import functions as F
from scamradar_core import load_brands_text
from scamradar_core.matching import build_index

# ký tự khung -> các dạng có thể đứng ở vị trí đó trong tên (xem confusables.skeletons)
_ALT = {
    "o": "o0", "e": "e3", "a": "a4", "s": "s5", "t": "t7", "b": "b8", "g": "g9",
    "l": "l1", "i": "i1",
}  # fmt: skip
_MULTI = {"m": "m|rn", "w": "w|vv", "d": "d|cl|c1|cl"}


def _char(c: str) -> str:
    if c in _MULTI:
        return "(?:" + _MULTI[c] + ")"
    if c in _ALT:
        return "[" + _ALT[c] + "]"
    return re.escape(c)


def _trie_regex(words: set[tuple[str, ...]]) -> str:
    """Gộp các dãy token thành một regex dạng trie (chung tiền tố) để Java quét nhanh."""

    def build(ws: list[tuple[str, ...]]) -> str:
        if any(len(w) == 0 for w in ws):  # một từ đã kết thúc: tìm chuỗi con nên khớp luôn
            return ""
        groups: dict[str, list[tuple[str, ...]]] = {}
        for w in ws:
            groups.setdefault(w[0], []).append(w[1:])
        alts = [head + build(rest) for head, rest in sorted(groups.items())]
        return alts[0] if len(alts) == 1 else "(?:" + "|".join(alts) + ")"

    return build(sorted(words))


def build_prefilter_regex(brands_yaml: str) -> str:
    """Regex (cú pháp Java) chạy trên tên đã bỏ `-`, `_`, `.`."""
    parts: set[tuple[str, ...]] = set()
    for kw, _bid, mode in build_index(load_brands_text(brands_yaml)):
        cs = tuple(_char(c) for c in kw)
        n = len(kw)
        if mode != "sub5":
            parts.add(cs)
        elif n < 12:  # lim = 1: khớp trọn tên với một lần sửa (thay, xoá, chèn)
            parts.add(cs)
            for i in range(n):
                parts.add(cs[:i] + (".",) + cs[i + 1 :])
                parts.add(cs[:i] + cs[i + 1 :])
                parts.add(cs[:i] + (".",) + cs[i:])
        else:  # lim = 2: ít nhất một trong 3 đoạn còn nguyên
            for i in range(3):
                parts.add(cs[i * n // 3 : (i + 1) * n // 3])
    return _trie_regex(parts)


def prefilter_condition(fqdn: Column, regex: str) -> Column:
    flat = F.regexp_replace(fqdn, r"[-_.]", "")
    return fqdn.contains("xn--") | flat.rlike(r"[^\x00-\x7f]") | flat.rlike(regex)
