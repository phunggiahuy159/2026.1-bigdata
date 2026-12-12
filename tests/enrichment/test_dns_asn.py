"""Client DNS (gói tin, giả resolver UDP trên 127.0.0.1), bảng ASN, pipeline làm giàu."""

import socket
import struct
import threading
from datetime import UTC, datetime

import pytest

from enrichment import dnsclient as d
from enrichment.asn import AsnDatabase
from enrichment.pipeline import enrich_domain, enrich_domains

NOW = datetime(2026, 12, 12, 8, 0, tzinfo=UTC)
EXAMPLE = "abc.example"  # domain giả; chỉ nằm trong gói tin gửi cho resolver giả


def rr(name_ptr: int, rtype: int, rdata: bytes) -> bytes:
    """Bản ghi tài nguyên: tên là con trỏ nén về byte name_ptr, lớp IN, TTL 60."""
    return struct.pack("!HHHIH", 0xC000 | name_ptr, rtype, 1, 60, len(rdata)) + rdata


def reply(query: bytes, answers: list[tuple[int, bytes]], rcode: int = 0, flags: int = 0) -> bytes:
    qid = struct.unpack("!H", query[:2])[0]
    head = struct.pack("!HHHHHH", qid, 0x8180 | rcode | flags, 1, len(answers), 0, 0)
    question = query[12:]
    # tên trả lời trỏ về tên của câu hỏi (byte 12) bằng con trỏ nén
    body = b"".join(rr(12, t, data) for t, data in answers)
    return head + question + body


def name_wire(name: str) -> bytes:
    return d.encode_name(name)


def test_encode_and_parse_with_compression_and_mx_preference():
    q = d.build_query(EXAMPLE, d.MX, 7)
    mx = struct.pack("!H", 10) + name_wire("mail." + EXAMPLE)
    resp = d.parse_response(reply(q, [(d.MX, mx), (d.A, b"\x01\x02\x03\x04")]), 7, d.MX)
    assert resp.rcode == 0 and resp.records == ["mail." + EXAMPLE]  # chỉ giữ đúng loại đã hỏi


def test_null_mx_is_dropped():
    q = d.build_query(EXAMPLE, d.MX, 9)
    null_mx = struct.pack("!H", 0) + b"\x00"
    assert d.parse_response(reply(q, [(d.MX, null_mx)]), 9, d.MX).records == []


def test_parse_a_aaaa_ns():
    q = d.build_query(EXAMPLE, d.A, 1)
    a = d.parse_response(reply(q, [(d.A, bytes([203, 0, 113, 9]))]), 1, d.A)
    assert a.records == ["203.0.113.9"]
    q6 = d.build_query(EXAMPLE, d.AAAA, 2)
    ip6 = bytes.fromhex("20010db8000000000000000000000001")
    assert d.parse_response(reply(q6, [(d.AAAA, ip6)]), 2, d.AAAA).records == ["2001:db8::1"]
    qn = d.build_query(EXAMPLE, d.NS, 3)
    ns = d.parse_response(reply(qn, [(d.NS, name_wire("NS1.Host.Example"))]), 3, d.NS)
    assert ns.records == ["ns1.host.example"]


def test_malformed_and_wrong_id_rejected():
    q = d.build_query(EXAMPLE, d.A, 5)
    good = reply(q, [(d.A, b"\x01\x02\x03\x04")])
    with pytest.raises(d.DnsError):
        d.parse_response(good, 6, d.A)  # sai ID
    with pytest.raises(d.DnsError):
        d.parse_response(good[:20], 5, d.A)  # cụt
    loop = good[:12] + b"\xc0\x0c" + good[14:]  # tên trỏ vào chính nó
    with pytest.raises(d.DnsError):
        d.parse_response(loop, 5, d.A)
    with pytest.raises(ValueError):
        d.encode_name("a" * 64 + ".example")


def test_defang():
    assert d.defang("abc.example.vn") == "abc[.]example[.]vn"


def test_rate_limiter_spaces_queries():
    t = [0.0]
    sleeps = []

    def sleep(s):
        sleeps.append(s)
        t[0] += s

    lim = d.RateLimiter(10, clock=lambda: t[0], sleep=sleep)
    for _ in range(4):
        lim.wait()
    assert sum(sleeps) == pytest.approx(0.3)


class FakeUdpResolver:
    """Resolver giả trên 127.0.0.1, ghi lại mọi gói nhận được."""

    def __init__(self, handler):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        self.handler, self.received = handler, []
        self._t = threading.Thread(target=self._run, daemon=True)
        self._t.start()

    def _run(self):
        self.sock.settimeout(0.2)
        while self.sock.fileno() != -1:
            try:
                data, addr = self.sock.recvfrom(512)
            except (TimeoutError, OSError):
                continue
            self.received.append(data)
            out = self.handler(data)
            if out is not None:
                self.sock.sendto(out, addr)

    def close(self):
        self.sock.close()


def test_udp_query_goes_only_to_resolver():
    srv = FakeUdpResolver(lambda q: reply(q, [(d.A, bytes([198, 51, 100, 7]))]))
    try:
        connected = []
        real = socket.socket.sendto
        socket.socket.sendto = lambda self, data, addr: (
            connected.append(addr),
            real(self, data, addr),
        )[1]
        try:
            r = d.Resolver("127.0.0.1", port=srv.port, timeout=1.0)
            assert r.query(EXAMPLE, d.A).records == ["198.51.100.7"]
        finally:
            socket.socket.sendto = real
        assert connected[0] == ("127.0.0.1", srv.port)  # gói truy vấn tới đúng resolver
        assert {host for host, _ in connected} == {"127.0.0.1"}  # không có đích nào khác
    finally:
        srv.close()


def test_udp_timeout_retries_then_raises():
    srv = FakeUdpResolver(lambda q: None)
    try:
        r = d.Resolver("127.0.0.1", port=srv.port, timeout=0.15, retries=1)
        with pytest.raises(d.DnsTimeout):
            r.query(EXAMPLE, d.A)
        assert len(srv.received) == 2  # 1 lần đầu + 1 lần thử lại
    finally:
        srv.close()


def test_resolver_requires_ip_not_hostname():
    with pytest.raises(ValueError):
        d.Resolver("dns.example")


TSV = (
    "1.0.0.0\t1.0.0.255\t13335\tUS\tCLOUDFLARENET - Cloudflare, Inc.\n"
    "103.179.91.0\t103.179.94.255\t0\tNone\tNot routed\n"
    "198.51.100.0\t198.51.100.255\t64500\tVN\tEXAMPLE-AS Example\n"
    "2001:db8::\t2001:db8:ffff:ffff:ffff:ffff:ffff:ffff\t64501\tSG\tV6-AS v6 org\n"
)


@pytest.fixture
def asn_db(tmp_path):
    p = tmp_path / "asn.tsv"
    p.write_text(TSV, encoding="utf-8")
    return AsnDatabase.load(p)


def test_asn_lookup_v4_v6_and_misses(asn_db):
    assert asn_db.rows == 3  # dòng Not routed bị bỏ
    v4 = asn_db.lookup("198.51.100.7")
    assert (v4.asn, v4.country, v4.org) == (64500, "VN", "EXAMPLE-AS Example")
    assert asn_db.lookup("1.0.0.255").asn == 13335
    assert asn_db.lookup("1.0.1.0") is None  # ngay sau khoảng
    assert asn_db.lookup("103.179.92.1") is None  # Not routed
    assert asn_db.lookup("2001:db8::1").asn == 64501
    assert asn_db.lookup("not-an-ip") is None


def test_asn_loads_gzip(tmp_path):
    import gzip

    p = tmp_path / "asn.tsv.gz"
    with gzip.open(p, "wt", encoding="utf-8") as f:
        f.write(TSV)
    assert AsnDatabase.load(p).lookup("198.51.100.1").asn == 64500


class FakeResolver:
    def __init__(self, table):
        self.table, self.asked = table, []

    def query(self, name, qtype):
        self.asked.append((name, qtype))
        v = self.table.get((name, qtype), d.Response(rcode=0, truncated=False))
        if isinstance(v, Exception):
            raise v
        return v


def R(*records, rcode=0):
    return d.Response(rcode=rcode, truncated=False, records=list(records))


def test_enrich_domain_full_record(asn_db):
    res = FakeResolver(
        {
            (EXAMPLE, d.A): R("198.51.100.7", "9.9.9.9"),
            (EXAMPLE, d.AAAA): R("2001:db8::1"),
            (EXAMPLE, d.NS): R("ns2.x.example", "ns1.x.example"),
            (EXAMPLE, d.MX): R("mail.x.example"),
        }
    )
    row = enrich_domain(EXAMPLE, res, asn_db, NOW)
    assert row["dns_status"] == "ok" and row["lookup_ts"] == NOW
    assert row["ns_records"] == ["ns1.x.example", "ns2.x.example"]
    # asn/asn_org/country theo từng IP của a + aaaa, cùng thứ tự; IP không tra được là None
    assert row["a_records"] == ["198.51.100.7", "9.9.9.9"]
    assert row["asn"] == [64500, None, 64501]
    assert row["country"] == ["VN", None, "SG"]
    assert row["asn_org"] == ["EXAMPLE-AS Example", None, "V6-AS v6 org"]
    assert row["mx_records"] == ["mail.x.example"]


@pytest.mark.parametrize(
    ("answer", "status"),
    [
        (R(rcode=d.RCODE_NXDOMAIN), "nxdomain"),
        (R(rcode=d.RCODE_SERVFAIL), "servfail"),
        (R(rcode=d.RCODE_REFUSED), "refused"),
        (d.DnsTimeout("x"), "timeout"),
        (d.DnsError("x"), "error"),
    ],
)
def test_failed_a_query_stops_early(asn_db, answer, status):
    res = FakeResolver({(EXAMPLE, d.A): answer})
    row = enrich_domain(EXAMPLE, res, asn_db, NOW)
    assert row["dns_status"] == status and row["a_records"] == [] and row["asn"] == []
    assert res.asked == [(EXAMPLE, d.A)]  # không hỏi tiếp, không nhân thời gian chờ


def test_nodata_and_partial_failure(asn_db):
    assert enrich_domain(EXAMPLE, FakeResolver({}), asn_db, NOW)["dns_status"] == "nodata"
    res = FakeResolver({(EXAMPLE, d.A): R("198.51.100.7"), (EXAMPLE, d.NS): d.DnsTimeout("x")})
    row = enrich_domain(EXAMPLE, res, asn_db, NOW)
    assert row["dns_status"] == "timeout" and row["asn"] == [64500]  # giữ phần đã tra được


def test_enrich_domains_dedupes(asn_db):
    res = FakeResolver({(EXAMPLE, d.A): R("198.51.100.7")})
    rows = enrich_domains([EXAMPLE, EXAMPLE], res, asn_db, NOW)
    assert len(rows) == 1 and sum(1 for q in res.asked if q[1] == d.A) == 1


def test_logs_are_defanged(asn_db, caplog):
    import logging

    caplog.set_level(logging.INFO, logger="enrichment")
    enrich_domain(EXAMPLE, FakeResolver({(EXAMPLE, d.A): R(rcode=d.RCODE_NXDOMAIN)}), asn_db, NOW)
    assert "abc[.]example" in caplog.text and EXAMPLE not in caplog.text
