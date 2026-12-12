import pytest

from jobs.batch_features.analyze import analyze, catalog


def test_catalog_has_brands():
    cat = catalog()
    assert cat.index and cat.official


def test_official_domain_is_never_flagged():
    cat = catalog()
    domain, owner = next(iter(cat.official.items()))
    out = analyze(domain, ["login"])
    assert out["is_official_domain"] is True
    assert out["brand_id"] == owner and out["brands"] == [owner]
    assert out["brand_match_kind"] is None and out["brand_distance"] is None


def test_exact_brand_in_label():
    cat = catalog()
    brand = "vietcombank"
    assert any(b == brand for b in cat.official.values())
    out = analyze("vietcombank-xacthuc-fixture.top", None)
    assert out["brand_id"] == brand and out["brand_match_kind"] == "exact"
    assert out["brands"] == [brand]
    assert out["risky_tld"] is True
    assert "xacthuc" in out["keyword_hits"]
    assert out["hyphen_count"] == 2
    assert out["is_official_domain"] is False


def test_fuzzy_brand_has_distance():
    out = analyze("vietcombamk.top", None)
    assert out["brand_match_kind"] == "fuzzy" and out["brand_distance"] == 1


def test_brand_in_subdomain_only():
    out = analyze("fixture-shop.com", ["vietcombank", "www"])
    assert out["brand_id"] == "vietcombank"
    assert out["brands"] == ["vietcombank"]
    assert out["brand_match_kind"] == "exact"


def test_no_brand():
    out = analyze("fixture-gardening.com", None)
    assert out["brands"] == [] and out["brand_id"] is None
    assert out["brand_match_kind"] is None and out["is_official_domain"] is False
    assert out["label_length"] == len("fixture-gardening")
    assert 0 < out["label_entropy"] < 5
    assert out["digit_ratio"] == 0.0


def test_digits_and_idn():
    out = analyze("fixture123456.com", None)
    assert out["digit_ratio"] == pytest.approx(6 / 13)
    idn = analyze("xn--bnh-fixture-k7a.vn", None)
    assert idn["is_idn"] is True


def test_subdomain_cap_is_deterministic():
    subs = [f"s{i:03d}" for i in range(500)]
    assert analyze("fixture-a.com", subs) == analyze("fixture-a.com", list(reversed(subs)))


def test_empty_and_none_inputs():
    assert analyze("fixture-a.com", [])["brands"] == []
    assert analyze("fixture-a.com", [None, ""])["brands"] == []
