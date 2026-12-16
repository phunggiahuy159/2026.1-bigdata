"""Chép mô hình đã train giữa hai cụm: MinIO (bucket `models`) <-> một file tar.

    python -m jobs.batch_ml.model_transfer export --out ~/bigd/data/models/domain_clf-v1.tar
    python -m jobs.batch_ml.model_transfer import --tar ~/bigd/data/models/domain_clf-v1.tar

`export` chỉ ĐỌC từ MinIO; `import` ghi vào cụm đích (chọn bằng KUBECONFIG hoặc --context).
Khoá S3 lấy từ Secret `spark-s3` ở namespace `spark` qua kubectl, không in ra và không vào argv.
Kết nối qua `kubectl port-forward` do chính script mở và tắt. File tar nằm ngoài repo.
"""

from __future__ import annotations

import argparse
import base64
import io
import json
import os
import socket
import subprocess
import tarfile
import time
from contextlib import contextmanager
from pathlib import Path

BUCKET = "models"
PREFIX = "domain_clf/v1/"
SECRET_NS = "spark"
SECRET = "spark-s3"
MINIO_NS = "minio"
MINIO_SVC = "svc/minio"
DEFAULT_TAR = "~/bigd/data/models/domain_clf-v1.tar"


def kubectl(args: list[str], context: str | None = None) -> list[str]:
    """Lệnh kubectl; KUBECONFIG lấy từ môi trường, `--context` chỉ thêm khi được yêu cầu."""
    return ["kubectl", *(["--context", context] if context else []), *args]


def secret_cmd(context: str | None = None) -> list[str]:
    return kubectl(["-n", SECRET_NS, "get", "secret", SECRET, "-o", "json"], context)


def port_forward_cmd(port: int, context: str | None = None) -> list[str]:
    return kubectl(["-n", MINIO_NS, "port-forward", MINIO_SVC, f"{port}:9000"], context)


def parse_keys(secret_json: str) -> tuple[str, str]:
    data = json.loads(secret_json)["data"]
    return (
        base64.b64decode(data["AWS_ACCESS_KEY_ID"]).decode(),
        base64.b64decode(data["AWS_SECRET_ACCESS_KEY"]).decode(),
    )


def tar_names(keys: list[str]) -> list[str]:
    """Tên trong tar = khoá S3 (giữ `domain_clf/v1/...`); bỏ các "thư mục" rỗng."""
    return [k for k in keys if k and not k.endswith("/")]


def safe_member(name: str) -> bool:
    """Chỉ nạp thành viên nằm trong PREFIX, không có `..` hay đường tuyệt đối."""
    parts = Path(name).parts
    return name.startswith(PREFIX) and ".." not in parts and not name.startswith("/")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextmanager
def s3_client(context: str | None):
    import boto3  # noqa: PLC0415 - chỉ cần khi chạy thật, test dựng lệnh không cài boto3

    keys = subprocess.run(secret_cmd(context), check=True, capture_output=True, text=True).stdout
    access, secret = parse_keys(keys)
    port = free_port()
    pf = subprocess.Popen(
        port_forward_cmd(port, context), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        client = boto3.client(
            "s3",
            endpoint_url=f"http://127.0.0.1:{port}",
            aws_access_key_id=access,
            aws_secret_access_key=secret,
            region_name="us-east-1",
        )
        for _ in range(30):
            try:
                client.list_buckets()
                break
            except Exception:
                time.sleep(1)
        else:
            raise SystemExit("không nối được MinIO qua port-forward")
        yield client
    finally:
        pf.terminate()  # chỉ tiến trình do script này mở


def export_model(client, out: Path) -> tuple[int, int]:
    keys = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIX):
        keys += [o["Key"] for o in page.get("Contents", [])]
    names = tar_names(keys)
    if not names:
        raise SystemExit(f"không có mô hình ở s3://{BUCKET}/{PREFIX}")
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    with tarfile.open(tmp, "w") as tar:
        for name in names:
            body = client.get_object(Bucket=BUCKET, Key=name)["Body"].read()
            info = tarfile.TarInfo(name)
            info.size = len(body)
            info.mtime = int(time.time())
            tar.addfile(info, io.BytesIO(body))
    tmp.replace(out)
    return len(names), out.stat().st_size


def import_model(client, tar_path: Path) -> int:
    try:
        client.head_bucket(Bucket=BUCKET)
    except Exception:
        client.create_bucket(Bucket=BUCKET)
    n = 0
    with tarfile.open(tar_path, "r") as tar:
        for m in tar.getmembers():
            if not m.isfile() or not safe_member(m.name):
                continue
            client.put_object(Bucket=BUCKET, Key=m.name, Body=tar.extractfile(m).read())
            n += 1
    if n == 0:
        raise SystemExit("tar không chứa mô hình hợp lệ")
    return n


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--context", help="kube context (mặc định: theo KUBECONFIG hiện tại)")
    sub = p.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("export")
    e.add_argument("--out", default=DEFAULT_TAR)
    i = sub.add_parser("import")
    i.add_argument("--tar", default=DEFAULT_TAR)
    a = p.parse_args()
    with s3_client(a.context) as client:
        if a.cmd == "export":
            out = Path(os.path.expanduser(a.out))
            n, size = export_model(client, out)
            print(f"đã xuất {n} file, {size} byte -> {out}")
        else:
            n = import_model(client, Path(os.path.expanduser(a.tar)))
            print(f"đã nạp {n} file vào s3://{BUCKET}/{PREFIX}")


if __name__ == "__main__":
    main()
