import pytest

from labeling.eval_alerts import average_precision, band, load, report, wilson


def test_wilson_interval_contains_rate_and_stays_in_bounds():
    lo, hi = wilson(25, 120)
    assert lo < 25 / 120 < hi
    assert wilson(0, 10)[0] == 0.0
    assert wilson(10, 10)[1] == pytest.approx(1.0)
    assert wilson(0, 0) == (0.0, 0.0)


def test_average_precision_handles_ties_like_sklearn():
    # thứ hạng hoàn hảo
    assert average_precision([3, 2, 1], [True, False, False]) == pytest.approx(1.0)
    # mọi điểm bằng nhau: AP = tỉ lệ dương
    assert average_precision([5, 5, 5, 5], [True, False, False, False]) == pytest.approx(0.25)
    # sklearn average_precision_score([1,0,1,0], [0.9,0.8,0.7,0.1]) = 0.8333
    assert average_precision([0.9, 0.8, 0.7, 0.1], [True, False, True, False]) == pytest.approx(
        5 / 6
    )
    assert average_precision([1, 2], [False, False]) == 0.0


def test_band_labels():
    assert band(45, (50, 60)) == "<50"
    assert band(55, (50, 60)) == "50-59"
    assert band(60, (50, 60)) == "60+"


def test_committed_sample_is_consistent():
    rows = load()
    assert len(rows) == 200
    assert sum(r["stratum"] == "S" for r in rows) == 120
    assert all("[.]" in r["domain"] for r in rows)  # domain luôn ở dạng vô hiệu hoá
    assert "precision" in report(rows)
