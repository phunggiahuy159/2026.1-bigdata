from datetime import UTC, datetime

from jobs.batch_timeseries.transforms import flag_spikes, hourly_counts

BASE = int(datetime(2026, 12, 11, 0, tzinfo=UTC).timestamp() * 1000)
HOUR = 3600 * 1000


def alerts(spark, per_hour: dict[int, int], brand="acb"):
    rows = [(brand, BASE + h * HOUR + i * 1000) for h, n in per_hour.items() for i in range(n)]
    return spark.createDataFrame(rows, "brand_id string, alert_ts long")


def test_hourly_counts_fills_gaps_with_zero(spark):
    out = hourly_counts(alerts(spark, {0: 2, 3: 1})).orderBy("hour_ts").collect()
    assert [r.alert_count for r in out] == [2, 0, 0, 1]


def test_null_brand_is_ignored(spark):
    df = spark.createDataFrame([(None, BASE), ("acb", BASE)], "brand_id string, alert_ts long")
    assert [r.brand_id for r in hourly_counts(df).collect()] == ["acb"]


def test_spike_detected_after_quiet_history(spark):
    quiet = {h: 1 + (h % 2) for h in range(12)}  # 1,2,1,2...
    out = flag_spikes(hourly_counts(alerts(spark, {**quiet, 12: 30}))).orderBy("hour_ts").collect()
    flags = [r.is_spike for r in out]
    assert flags[-1] is True and not any(flags[:-1])
    assert out[-1].z_score > 3


def test_no_flag_without_enough_history_or_small_count(spark):
    early = flag_spikes(hourly_counts(alerts(spark, {0: 1, 1: 40}))).collect()
    assert not any(r.is_spike for r in early)  # mới 1 giờ lịch sử
    small = {h: 0 for h in range(1, 12)} | {0: 1, 12: 4}  # tăng mạnh nhưng dưới min_count
    out = flag_spikes(hourly_counts(alerts(spark, small))).orderBy("hour_ts").collect()
    assert not out[-1].is_spike


def test_busy_baseline_not_flagged(spark):
    busy = {h: 20 + (h % 3) * 5 for h in range(24)}  # dao động tự nhiên 20..30
    out = flag_spikes(hourly_counts(alerts(spark, {**busy, 24: 32}))).orderBy("hour_ts").collect()
    assert out[-1].is_spike is False
