"""Đo độ trễ từ lúc chứng chỉ được thấy tới lúc cảnh báo vào `alerts.v1`, trên cụm đang chạy.

Chỉ đọc: `kafka-console-consumer` (không commit offset) trong pod broker qua `kubectl exec`, dùng
KUBECONFIG hiện hành. Mỗi bản ghi `alerts.v1` có giờ ghi của Kafka (CreateTime, do executor đặt khi
ghi) và `alert_ts` (= `seen_ts` của chứng chỉ gây ra cảnh báo, do collector đặt); độ trễ là hiệu hai
số này, nên gồm cả đường collector -> Kafka -> Spark -> alerts.v1. Giả định đồng hồ các node
lệch nhau không đáng kể (cùng máy hoặc có NTP). Không in domain, chỉ in thống kê.

Chạy: python -m jobs.stream_detect.bench.detect_latency [--minutes 15] [--end now|latest]
          [--namespace kafka] [--pod bigd-kafka-broker-0] [--topic alerts.v1] [--file ra.txt]
`--end latest` lấy cửa sổ kết thúc ở bản ghi mới nhất (cho dữ liệu cũ); `--file` đọc đầu ra đã lưu
của `kafka-console-consumer --property print.timestamp=true` thay vì gọi kubectl.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time


def parse_line(line: str) -> tuple[int, int] | None:
    """`CreateTime:<ms>\\t<json>` -> (giờ ghi Kafka ms, alert_ts ms); dòng không hợp lệ -> None."""
    head, sep, body = line.partition("\t")
    if not sep or not head.startswith("CreateTime:"):
        return None
    try:
        return int(head.split(":", 1)[1]), int(json.loads(body)["alert_ts"])
    except (ValueError, KeyError, TypeError):
        return None


def pct(sorted_vals: list[int], q: float) -> int:
    return sorted_vals[min(len(sorted_vals) - 1, int(len(sorted_vals) * q))]


def summarize(lines, minutes: float, end_ms: int | None = None) -> dict:
    """Độ trễ (giây) của cảnh báo ghi trong `minutes` phút tới `end_ms` (mặc định: bản mới nhất)."""
    recs = [r for r in map(parse_line, lines) if r]
    if not recs:
        return {"alerts": 0}
    end = max(w for w, _ in recs) if end_ms is None else end_ms
    start = end - int(minutes * 60_000)
    lat = sorted(w - a for w, a in recs if start <= w <= end)
    if not lat:
        return {"alerts": 0, "records_read": len(recs)}
    return {
        "alerts": len(lat),
        "records_read": len(recs),
        "window_end_utc": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(end / 1000)),
        "p50_s": round(pct(lat, 0.5) / 1000, 1),
        "p95_s": round(pct(lat, 0.95) / 1000, 1),
        "max_s": round(lat[-1] / 1000, 1),
        "negative": sum(1 for x in lat if x < 0),  # nhiều thì đồng hồ node lệch
    }


def read_kafka(ns: str, pod: str, topic: str):
    cmd = [
        "kubectl", "exec", "-n", ns, pod, "--",
        "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server", "localhost:9092", "--topic", topic, "--from-beginning",
        "--timeout-ms", "20000", "--property", "print.timestamp=true",
        "--consumer-property", "enable.auto.commit=false",
    ]  # fmt: skip
    out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    return out.splitlines()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=15)
    ap.add_argument("--end", choices=["now", "latest"], default="now")
    ap.add_argument("--namespace", default="kafka")
    ap.add_argument("--pod", default="bigd-kafka-broker-0")
    ap.add_argument("--topic", default="alerts.v1")
    ap.add_argument("--file")
    a = ap.parse_args()
    if a.file:
        lines = open(a.file).read().splitlines()
    else:
        lines = read_kafka(a.namespace, a.pod, a.topic)
    end = int(time.time() * 1000) if a.end == "now" else None
    res = summarize(lines, a.minutes, end)
    print(json.dumps(res))
    if not res["alerts"]:
        sys.exit("không có cảnh báo trong cửa sổ (thử --end latest hoặc tăng --minutes)")


if __name__ == "__main__":
    main()
