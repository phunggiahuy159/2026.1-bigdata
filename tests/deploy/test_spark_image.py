"""Image Spark dùng chung: jar ghim sha256, phiên bản khớp pyspark và Makefile."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOCKER = ROOT / "docker" / "spark"


def _jars():
    rows = [line.split() for line in (DOCKER / "jars.txt").read_text().splitlines() if line]
    return rows


def test_jars_are_pinned_with_sha256_and_maven_path():
    rows = _jars()
    assert rows
    for sha, path in rows:
        assert re.fullmatch(r"[0-9a-f]{64}", sha), path
        assert re.search(r"/\d+\.\d+[^/]*/[^/]+\.jar$", path), path


def test_required_components_present():
    names = " ".join(path for _, path in _jars())
    for part in (
        "iceberg-spark-runtime-3.5_2.12",
        "iceberg-aws-bundle",
        "spark-sql-kafka-0-10_2.12",
        "hadoop-aws",
        "aws-java-sdk-bundle",
        "graphframes-spark3_2.12",
        "graphframes-graphx-spark3_2.12",
    ):
        assert part in names, part


def test_dockerfile_matches_pyspark_and_java17():
    text = (DOCKER / "Dockerfile").read_text()
    assert re.search(r"^FROM apache/spark:3\.5\.9-scala2\.12-java17-python3", text, re.M)
    lock = (ROOT / "uv.lock").read_text()
    assert re.search(r'name = "pyspark"\nversion = "3\.5\.9"', lock)
    assert "PYTHONPATH=/opt/app" in text


def test_makefile_and_sample_use_same_image_tag():
    make = (ROOT / "Makefile").read_text()
    assert re.search(r"^SPARK_IMAGE := bigd/spark:\$\(SPARK_IMAGE_TAG\)", make, re.M)
    for target in ("build-spark:", "load-spark:", "deploy-spark-operator:", "smoke-spark:"):
        assert target in make
    sample = (ROOT / "deploy" / "spark" / "smoke-iceberg.yaml").read_text()
    assert "@SPARK_IMAGE@" in sample
    assert "spark.sql.defaultCatalog: lakekeeper" in sample
    assert "secretRef" in sample
    assert not re.search(r"(?i)(password|secret_access_key)\s*[:=]\s*\S{6,}", sample)


def test_dockerignore_keeps_env_and_venv_out_of_context():
    ignore = (ROOT / ".dockerignore").read_text().splitlines()
    assert ignore[0] == "*"
    assert "!.env" not in ignore
