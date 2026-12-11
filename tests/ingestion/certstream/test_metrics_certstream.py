import json
import urllib.error
import urllib.request
from pathlib import Path

from ingestion.certstream.client import Collector
from ingestion.certstream.metrics import STALE_AFTER, healthy, render, serve_metrics

ROOT = Path(__file__).resolve().parents[3]
FRAMES = json.loads((ROOT / "tests/fixtures/certstream/frames.json").read_text(encoding="utf-8"))


class NullSink:
    errors = 3

    def emit(self, topic, key, value):
        pass

    def flush(self):
        pass

    def close(self):
        pass


def make():
    col = Collector(NullSink(), collector_id="m-1", clock=lambda: 1)
    for f in FRAMES:
        col.handle(json.dumps(f))
    col.handle("garbage")
    return col


def test_render_has_counters_and_labels():
    col = make()
    col.stats.connects, col.stats.reconnects = 4, 3
    text = render(col, col.sink, now=col.last_message + 2.5)
    assert 'ct_collector_certs_total{collector_id="m-1"} 5' in text
    assert 'ct_collector_dlq_total{collector_id="m-1"} 1' in text
    assert 'ct_collector_heartbeats_total{collector_id="m-1"} 1' in text
    assert 'ct_collector_reconnects_total{collector_id="m-1"} 3' in text
    assert 'ct_collector_connected{collector_id="m-1"} 0' in text
    assert 'ct_collector_last_message_age_seconds{collector_id="m-1"} 2.5' in text
    assert 'ct_collector_sink_errors_total{collector_id="m-1"} 3' in text
    assert "# TYPE ct_collector_certs_total counter" in text


def test_sink_without_errors_attribute_omits_metric():
    col = make()
    assert "sink_errors" not in render(col, object())


def test_healthz_goes_stale():
    col = make()
    assert healthy(col, now=col.last_message + 1)
    assert not healthy(col, now=col.last_message + STALE_AFTER + 1)


def test_http_endpoints():
    col = make()
    server = serve_metrics(col, col.sink, 0)
    port = server.server_address[1]
    try:
        body = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics").read().decode()
        assert "ct_collector_certs_total" in body
        assert urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz").status == 200
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/nope")
        except urllib.error.HTTPError as e:
            assert e.code == 404
    finally:
        server.shutdown()
