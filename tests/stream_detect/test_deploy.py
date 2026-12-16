"""Manifest SparkApplication và image khớp nhau; không có secret trong repo."""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_manifest_is_consistent_with_job_and_image():
    text = (ROOT / "deploy/spark/stream-detect.yaml").read_text()
    spec = yaml.safe_load(text)["spec"]
    assert spec["image"] == "@SPARK_IMAGE@"
    assert (ROOT / "jobs/stream_detect/job.py").is_file()
    assert spec["mainApplicationFile"] == "local:///opt/app/jobs/stream_detect/job.py"
    assert spec["sparkConf"]["spark.sql.session.timeZone"] == "UTC"
    env = {e["name"]: e["value"] for e in spec["driver"]["env"]}
    assert env["CHECKPOINT_BASE"] == "s3a://checkpoints/stream_detect"
    refs = [r["secretRef"]["name"] for r in spec["driver"]["envFrom"]]
    assert refs == ["spark-s3", "stream-detect"]
    assert not re.search(r"(?i)(mongodb://|redis://|password\s*:)", text)


def test_image_has_python_deps_and_brands():
    docker = (ROOT / "docker/spark/Dockerfile").read_text()
    for pkg in ("pandas==", "pyarrow==", "pymongo==", "redis==", "pyyaml=="):
        assert pkg in docker
    assert "data/reference/brands.yaml" in docker
    assert "!data/reference/brands.yaml" in (ROOT / ".dockerignore").read_text()
    lock = (ROOT / "uv.lock").read_text()
    for pkg in re.findall(r"(pandas|pyarrow|pymongo|redis|pyyaml)==([\d.]+)", docker):
        assert f'name = "{pkg[0]}"\nversion = "{pkg[1]}"' in lock, pkg


def test_bench_manifest_has_image_placeholders():
    spec = yaml.safe_load((ROOT / "jobs/stream_detect/bench/stream-detect-lat.yaml").read_text())[
        "spec"
    ]
    assert spec["image"] == "@SPARK_IMAGE@"
    assert spec["imagePullPolicy"] == "@PULL_POLICY@"
