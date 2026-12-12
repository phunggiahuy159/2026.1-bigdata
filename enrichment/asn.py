"""Tra ASN, tên tổ chức và quốc gia của một IP từ bảng iptoasn (ip2asn-combined.tsv[.gz]).

Bảng tải về một lần và ghim phiên bản (enrichment/asn-version.txt, tải bằng download_asn.sh); không
tải trong lúc chạy. Nạp vào `array` thay vì danh sách đối tượng để giữ RAM thấp (khoảng 20 MB cho
~720 nghìn dòng). Khoảng "Not routed" (ASN 0) coi như không tra được.
"""

from __future__ import annotations

import bisect
import gzip
import ipaddress
from array import array
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class AsnInfo:
    asn: int
    country: str | None
    org: str | None


class _Ranges:
    """Các khoảng không giao nhau, sắp theo đầu khoảng; v4 lưu trong array('I') cho gọn."""

    def __init__(self, wide: bool):
        # IPv6 cần 128 bit nên dùng list int; IPv4 dùng array 32 bit
        self.starts = [] if wide else array("I")
        self.ends = [] if wide else array("I")
        self.asn = array("I")
        self.country = array("H")  # chỉ số vào bảng quốc gia
        self.org = array("I")  # chỉ số vào bảng tổ chức

    def find(self, ip: int) -> int | None:
        i = bisect.bisect_right(self.starts, ip) - 1
        if i >= 0 and ip <= self.ends[i]:
            return i
        return None


class AsnDatabase:
    def __init__(self) -> None:
        self._v4 = _Ranges(wide=False)
        self._v6 = _Ranges(wide=True)
        self._countries: list[str] = []
        self._orgs: list[str] = []
        self._country_idx: dict[str, int] = {}
        self._org_idx: dict[str, int] = {}
        self.rows = 0

    @staticmethod
    def _intern(value: str, table: list[str], index: dict[str, int]) -> int:
        i = index.get(value)
        if i is None:
            i = index[value] = len(table)
            table.append(value)
        return i

    def add(self, start: str, end: str, asn: int, country: str, org: str) -> None:
        if asn == 0:  # Not routed
            return
        lo, hi = ipaddress.ip_address(start), ipaddress.ip_address(end)
        r = self._v6 if lo.version == 6 else self._v4
        r.starts.append(int(lo))
        r.ends.append(int(hi))
        r.asn.append(asn)
        r.country.append(self._intern(country, self._countries, self._country_idx))
        r.org.append(self._intern(org, self._orgs, self._org_idx))
        self.rows += 1

    @classmethod
    def load(cls, path: str | Path) -> AsnDatabase:
        db = cls()
        for start, end, asn, country, org in _read_rows(Path(path)):
            db.add(start, end, asn, country, org)
        if db.rows == 0:
            raise ValueError(f"bảng ASN rỗng: {path}")
        return db

    def lookup(self, ip: str) -> AsnInfo | None:
        try:
            addr = ipaddress.ip_address(ip)
        except ValueError:
            return None
        r = self._v6 if addr.version == 6 else self._v4
        i = r.find(int(addr))
        if i is None:
            return None
        country = self._countries[r.country[i]]
        return AsnInfo(
            asn=r.asn[i],
            country=None if country in ("None", "") else country,
            org=self._orgs[r.org[i]] or None,
        )


def _read_rows(path: Path) -> Iterator[tuple[str, str, int, str, str]]:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 5 or line.startswith("#"):
                continue
            yield parts[0], parts[1], int(parts[2]), parts[3], parts[4]
