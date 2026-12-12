"""Metrics dạng Prometheus (text exposition) và healthz cho collector, chỉ dùng stdlib."""

from __future__ import annotations

import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

STALE_AFTER = 300.0  # quá ngần này giây không nhận khung nào thì healthz báo lỗi


def render(col, sink=None, now: float | None = None) -> str:
    now = time.monotonic() if now is None else now
    s = col.stats
    lab = f'{{collector_id="{col.collector_id}"}}'
    rows = [
        ("ct_collector_certs_total", "counter", "Chứng chỉ đã đẩy vào sink", s.certs),
        ("ct_collector_dlq_total", "counter", "Khung không parse được (ct.dlq)", s.dlq),
        ("ct_collector_heartbeats_total", "counter", "Heartbeat của CertStream", s.heartbeats),
        ("ct_collector_connects_total", "counter", "Lần thử kết nối WebSocket", s.connects),
        ("ct_collector_reconnects_total", "counter", "Lần kết nối lại sau khi mất", s.reconnects),
        ("ct_collector_connected", "gauge", "1 nếu đang kết nối", int(col.connected)),
        (
            "ct_collector_last_message_age_seconds",
            "gauge",
            "Giây kể từ khung gần nhất",
            round(now - col.last_message, 3),
        ),
    ]
    errors = getattr(sink, "errors", None)
    if errors is not None:
        rows.append(("ct_collector_sink_errors_total", "counter", "Lỗi giao nhận của sink", errors))
    out = []
    for name, kind, help_, value in rows:
        out += [f"# HELP {name} {help_}", f"# TYPE {name} {kind}", f"{name}{lab} {value}"]
    return "\n".join(out) + "\n"


def healthy(col, now: float | None = None) -> bool:
    now = time.monotonic() if now is None else now
    return now - col.last_message < STALE_AFTER


def serve_metrics(col, sink, port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            if self.path == "/metrics":
                code, body = 200, render(col, sink)
            elif self.path == "/healthz":
                ok = healthy(col)
                code, body = (200, "ok\n") if ok else (503, "stale\n")
            else:
                code, body = 404, "not found\n"
            data = body.encode()
            self.send_response(code)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
