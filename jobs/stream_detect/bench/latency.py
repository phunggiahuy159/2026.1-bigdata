"""Đo độ trễ end-to-end: lúc chứng chỉ vào topic thử `ct.lat` -> lúc cảnh báo vào `alerts.lat`.

produce <ct_raw_small.jsonl> <số mẫu> <msg/giây> [bỏ qua]
    in ra stdout các dòng JSON ct.raw rút gọn, mỗi giây đúng số dòng đã định, seen_ts = giờ hiện
    tại; đưa vào: ... | kubectl exec -i <broker> -- kafka-console-producer.sh --topic ct.lat
analyze <ct.lat.txt> <alerts.lat.txt>
    hai file là đầu ra của kafka-console-consumer với --property print.timestamp=true; ghép theo
    sha256 (cảnh báo mang sha256 của chứng chỉ gây ra nó), in p50/p95/p99 của chênh lệch
    timestamp (ms). Không có dữ liệu thật nào được mở hay gọi: chỉ chuỗi tên trong JSON.
"""

from __future__ import annotations

import json
import sys
import time


def produce(src: str, n: int, rate: int, skip: int = 0) -> None:
    sent = 0
    with open(src) as f:
        for _ in range(skip):
            next(f)
        t0 = time.time()
        for line in f:
            if sent >= n:
                break
            r = json.loads(line)
            r["seen_ts"] = int(time.time() * 1000)
            print(json.dumps(r), flush=True)
            sent += 1
            wait = t0 + sent / rate - time.time()
            if wait > 0:
                time.sleep(wait)


def _load(path: str) -> list[tuple[int, dict]]:
    out = []
    for line in open(path):
        head, _, body = line.partition("\t")
        if head.startswith("CreateTime:") and body.strip():
            out.append((int(head.split(":")[1]), json.loads(body)))
    return out


def pct(sorted_vals: list[float], q: float) -> float:
    return sorted_vals[min(len(sorted_vals) - 1, int(len(sorted_vals) * q))]


def analyze(ct_path: str, alerts_path: str, exclude_path: str | None = None) -> dict:
    skip = {v["sha256"] for _, v in _load(exclude_path)} if exclude_path else set()
    sent = {v["sha256"]: ts for ts, v in _load(ct_path) if v["sha256"] not in skip}
    lat = sorted(ts - sent[v["sha256"]] for ts, v in _load(alerts_path) if v["sha256"] in sent)
    return {
        "certs_sent": len(sent),
        "alerts_matched": len(lat),
        "p50_ms": pct(lat, 0.5),
        "p95_ms": pct(lat, 0.95),
        "p99_ms": pct(lat, 0.99),
        "max_ms": lat[-1],
    }


if __name__ == "__main__":
    cmd, args = sys.argv[1], sys.argv[2:]
    if cmd == "produce":
        produce(args[0], int(args[1]), int(args[2]), int(args[3]) if len(args) > 3 else 0)
    else:
        print(json.dumps(analyze(*args)))
