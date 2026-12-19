"""In "<vai> <image>" cho từng image hệ thống cần có trên VM, lấy từ deploy/services.yaml.

Vai: all = cả 3 VM, kafka = mọi node Kafka, storage = VM lưu trữ, serving = VM serving.
Image operator Strimzi vào mọi VM (init container rack awareness dùng nó trên mọi node Kafka).
"""

import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
# tên dịch vụ trong services.yaml -> vai của image (airflow, trino, monitoring không được đẩy)
SERVICE_ROLES = {
    "strimzi-operator": ["all"],
    "kafka": ["kafka"],
    "minio": ["storage"],
    "iceberg-catalog": ["storage"],
    "spark-operator": ["storage"],
    "mongodb": ["serving"],
    "redis": ["serving"],
}


def system_images(data: dict) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for svc in data["services"]:
        for role in SERVICE_ROLES.get(svc["name"], []):
            for image in svc["images"]:
                # image operator (kèm trong dịch vụ kafka) cần ở mọi VM
                out.append(("all" if "/operator:" in image else role, image))
    for extra in data.get("extra_images", []):
        out.extend((role, extra["image"]) for role in extra["roles"])
    return sorted(set(out))


if __name__ == "__main__":
    data = yaml.safe_load((ROOT / "deploy/services.yaml").read_text())
    for role, image in system_images(data):
        sys.stdout.write(f"{role} {image}\n")
