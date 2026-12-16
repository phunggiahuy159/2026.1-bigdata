from jobs.stream_detect.bench.detect_latency import parse_line, summarize


def _line(write_ms, alert_ms):
    return f'CreateTime:{write_ms}\t{{"domain":"abc.example","alert_ts":{alert_ms}}}'


def test_parse_line_ignores_garbage():
    assert parse_line(_line(5000, 2000)) == (5000, 2000)
    assert parse_line("Processed a total of 2 messages") is None
    assert parse_line("CreateTime:1\tkhong phai json") is None
    assert parse_line("CreateTime:1\t{}") is None


def test_summarize_percentiles_and_window():
    end = 1_000_000_000
    lines = [_line(end - i * 1000, end - i * 1000 - (i + 1) * 1000) for i in range(100)]
    lines.append(_line(end - 3_600_000, end - 3_700_000))  # ngoài cửa sổ 10 phút
    lines.append("rác")
    res = summarize(lines, minutes=10)
    assert res["alerts"] == 100 and res["records_read"] == 101
    assert res["p50_s"] == 51.0 and res["p95_s"] == 96.0 and res["max_s"] == 100.0
    assert res["negative"] == 0
    assert summarize([], 5) == {"alerts": 0}
    assert summarize(lines, 10, end_ms=end + 10**9) == {"alerts": 0, "records_read": 101}
