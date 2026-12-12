"""Client DNS tối giản bằng stdlib, chỉ nói chuyện với resolver.

An toàn: module này chỉ mở socket UDP/TCP tới địa chỉ resolver truyền vào, không bao giờ tới domain
hay IP lấy từ dữ liệu. Không có HTTP, không có kết nối tới IP trả về. Domain nghi vấn xuất hiện duy
nhất trong gói truy vấn gửi cho resolver; log luôn dùng `defang`.

Không dùng dnspython vì image Spark chỉ có nó như phụ thuộc gián tiếp của pymongo.
"""

from __future__ import annotations

import ipaddress
import random
import socket
import struct
import time
from dataclasses import dataclass, field

A, NS, MX, AAAA = 1, 2, 15, 28
TYPE_NAMES = {A: "A", NS: "NS", MX: "MX", AAAA: "AAAA"}
RCODE_OK, RCODE_SERVFAIL, RCODE_NXDOMAIN, RCODE_REFUSED = 0, 2, 3, 5
_MAX_LABEL = 63
_MAX_NAME = 253
_MAX_POINTER_JUMPS = 20


class DnsError(Exception):
    """Phản hồi hỏng hoặc không khớp truy vấn."""


class DnsTimeout(DnsError):
    pass


def defang(domain: str) -> str:
    """abc.com -> abc[.]com, dùng cho mọi dòng log."""
    return domain.replace(".", "[.]")


def encode_name(name: str) -> bytes:
    name = name.rstrip(".")
    if not name or len(name) > _MAX_NAME:
        raise ValueError("tên domain không hợp lệ")
    out = bytearray()
    for label in name.split("."):
        raw = label.encode("ascii")  # domain đã là punycode
        if not raw or len(raw) > _MAX_LABEL:
            raise ValueError("nhãn domain không hợp lệ")
        out.append(len(raw))
        out += raw
    out.append(0)
    return bytes(out)


def build_query(name: str, qtype: int, qid: int) -> bytes:
    # cờ RD=1: nhờ resolver đệ quy; 1 câu hỏi, lớp IN
    return (
        struct.pack("!HHHHHH", qid, 0x0100, 1, 0, 0, 0)
        + encode_name(name)
        + struct.pack("!HH", qtype, 1)
    )


def read_name(msg: bytes, pos: int) -> tuple[str, int]:
    """Đọc tên có nén con trỏ; trả (tên viết thường, vị trí sau tên ở luồng gốc)."""
    labels: list[str] = []
    end = None
    jumps = 0
    while True:
        if pos >= len(msg):
            raise DnsError("tên vượt quá gói")
        n = msg[pos]
        if n == 0:
            pos += 1
            break
        if n & 0xC0 == 0xC0:
            if pos + 1 >= len(msg):
                raise DnsError("con trỏ cụt")
            if end is None:
                end = pos + 2
            pos = ((n & 0x3F) << 8) | msg[pos + 1]
            jumps += 1
            if jumps > _MAX_POINTER_JUMPS:
                raise DnsError("vòng lặp con trỏ")
            continue
        if n & 0xC0:
            raise DnsError("nhãn không hỗ trợ")
        if pos + 1 + n > len(msg):
            raise DnsError("nhãn vượt quá gói")
        labels.append(msg[pos + 1 : pos + 1 + n].decode("ascii", "replace").lower())
        pos += 1 + n
    return ".".join(labels), (end if end is not None else pos)


@dataclass
class Response:
    rcode: int
    truncated: bool
    records: list[str] = field(default_factory=list)  # chỉ bản ghi đúng loại đã hỏi


def parse_response(msg: bytes, qid: int, qtype: int) -> Response:
    if len(msg) < 12:
        raise DnsError("gói quá ngắn")
    rid, flags, qd, an, _ns, _ar = struct.unpack("!HHHHHH", msg[:12])
    if rid != qid:
        raise DnsError("sai ID")
    if not flags & 0x8000:
        raise DnsError("không phải phản hồi")
    resp = Response(rcode=flags & 0x0F, truncated=bool(flags & 0x0200))
    pos = 12
    for _ in range(qd):
        _, pos = read_name(msg, pos)
        pos += 4
    for _ in range(an):
        _, pos = read_name(msg, pos)
        if pos + 10 > len(msg):
            raise DnsError("bản ghi cụt")
        rtype, _cls, _ttl, rdlen = struct.unpack("!HHIH", msg[pos : pos + 10])
        pos += 10
        rdata_end = pos + rdlen
        if rdata_end > len(msg):
            raise DnsError("rdata cụt")
        if rtype == qtype:
            if rtype == A and rdlen == 4:
                resp.records.append(str(ipaddress.IPv4Address(msg[pos:rdata_end])))
            elif rtype == AAAA and rdlen == 16:
                resp.records.append(str(ipaddress.IPv6Address(msg[pos:rdata_end])))
            elif rtype == NS:
                _append_name(resp.records, read_name(msg, pos)[0])
            elif rtype == MX and rdlen > 2:
                _append_name(resp.records, read_name(msg, pos + 2)[0])  # bỏ preference
        pos = rdata_end
    return resp


def _append_name(records: list[str], name: str) -> None:
    if name:  # MX "." (RFC 7505, null MX) nghĩa là không nhận thư: không phải nameserver
        records.append(name)


def system_resolver() -> str:
    """Resolver đầu tiên trong /etc/resolv.conf (trong pod là CoreDNS của cụm)."""
    with open("/etc/resolv.conf", encoding="utf-8") as f:
        for line in f:
            parts = line.split()
            if len(parts) >= 2 and parts[0] == "nameserver":
                return parts[1]
    raise DnsError("không có nameserver trong /etc/resolv.conf")


class RateLimiter:
    """Token bucket đơn giản: tối đa `rate` truy vấn mỗi giây, đơn luồng."""

    def __init__(self, rate: float, clock=time.monotonic, sleep=time.sleep):
        self.interval = 1.0 / rate if rate > 0 else 0.0
        self._clock, self._sleep = clock, sleep
        self._next = 0.0

    def wait(self) -> None:
        now = self._clock()
        if now < self._next:
            self._sleep(self._next - now)
            now = self._next
        self._next = now + self.interval


class Resolver:
    """Gửi truy vấn tới đúng một resolver; UDP, chuyển TCP khi bị cắt (TC)."""

    def __init__(
        self,
        server: str,
        port: int = 53,
        timeout: float = 2.0,
        retries: int = 1,
        limiter: RateLimiter | None = None,
    ):
        ipaddress.ip_address(server)  # chỉ nhận IP của resolver, không phân giải thêm
        self.server, self.port, self.timeout, self.retries = server, port, timeout, retries
        self.limiter = limiter

    def query(self, name: str, qtype: int) -> Response:
        last: Exception = DnsTimeout("chưa gửi")
        for _ in range(self.retries + 1):
            if self.limiter:
                self.limiter.wait()
            qid = random.SystemRandom().randrange(65536)
            try:
                resp = self._udp(build_query(name, qtype, qid), qid, qtype)
                if resp.truncated:
                    resp = self._tcp(build_query(name, qtype, qid), qid, qtype)
                return resp
            except DnsTimeout as e:
                last = e
        raise last

    def _family(self) -> int:
        return socket.AF_INET6 if ":" in self.server else socket.AF_INET

    def _udp(self, packet: bytes, qid: int, qtype: int) -> Response:
        with socket.socket(self._family(), socket.SOCK_DGRAM) as s:
            s.settimeout(self.timeout)
            s.sendto(packet, (self.server, self.port))
            deadline = time.monotonic() + self.timeout
            while True:
                try:
                    data, addr = s.recvfrom(4096)
                except TimeoutError as e:
                    raise DnsTimeout("hết thời gian chờ") from e
                if addr[0] == self.server:
                    try:
                        return parse_response(data, qid, qtype)
                    except DnsError:
                        pass  # gói sai ID/hỏng: bỏ qua, chờ gói đúng đến hết hạn
                if time.monotonic() >= deadline:
                    raise DnsTimeout("hết thời gian chờ")
                s.settimeout(max(0.01, deadline - time.monotonic()))

    def _tcp(self, packet: bytes, qid: int, qtype: int) -> Response:
        try:
            with socket.create_connection((self.server, self.port), timeout=self.timeout) as s:
                s.settimeout(self.timeout)
                s.sendall(struct.pack("!H", len(packet)) + packet)
                head = _recv_exact(s, 2)
                data = _recv_exact(s, struct.unpack("!H", head)[0])
        except TimeoutError as e:
            raise DnsTimeout("hết thời gian chờ TCP") from e
        except OSError as e:
            raise DnsError(f"lỗi TCP tới resolver: {e}") from e
        return parse_response(data, qid, qtype)


def _recv_exact(s: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            raise DnsError("resolver đóng kết nối")
        buf += chunk
    return buf
