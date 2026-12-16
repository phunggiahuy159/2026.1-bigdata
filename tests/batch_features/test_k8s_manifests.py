"""SparkApplication một lần: khớp mẫu smoke-iceberg.yaml, RAM nhỏ, không chạy lặp."""

from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / "deploy" / "spark" / "smoke-iceberg.yaml"
MANIFESTS = {
    "batch-silver": ROOT / "jobs" / "batch_silver" / "k8s" / "batch-silver.yaml",
    "batch-features": ROOT / "jobs" / "batch_features" / "k8s" / "batch-features.yaml",
    "batch-gold": ROOT / "jobs" / "batch_features" / "k8s" / "batch-gold.yaml",
    "batch-graph": ROOT / "jobs" / "batch_graph" / "k8s" / "batch-graph.yaml",
}
EXTRA_CONF = {"spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled", "spark.ui.enabled"}


def load(path, **subst):
    text = path.read_text(encoding="utf-8")
    for key, value in {"@SPARK_IMAGE@": "bigd/spark:3.5.9-2", "@DAY@": "2026-12-12",
                       "@HOURS@": "0-6", "@PULL_POLICY@": "Never", **subst}.items():  # fmt: skip
        text = text.replace(key, value)
    return yaml.safe_load(text)


@pytest.mark.parametrize("name", MANIFESTS)
def test_spark_conf_copies_smoke_template(name):
    spec = load(MANIFESTS[name])["spec"]
    template = load(TEMPLATE)["spec"]["sparkConf"]
    conf = spec["sparkConf"]
    assert {k: v for k, v in conf.items() if k not in EXTRA_CONF} == template
    assert set(conf) - set(template) <= EXTRA_CONF


@pytest.mark.parametrize("name", MANIFESTS)
def test_one_shot_small_memory(name):
    doc = load(MANIFESTS[name])
    spec = doc["spec"]
    assert doc["kind"] == "SparkApplication" and doc["metadata"]["name"] == name
    assert spec["restartPolicy"]["type"] == "Never"
    assert spec["driver"]["memory"] == "1g" and spec["executor"]["memory"] == "1g"
    assert spec["executor"]["instances"] == 1
    assert spec["image"] == "bigd/spark:3.5.9-2"
    assert spec["imagePullPolicy"] == "Never"
    assert "@PULL_POLICY@" in MANIFESTS[name].read_text(encoding="utf-8")
    assert spec["mainApplicationFile"].startswith("local:///opt/app/jobs/")
    assert "schedule" not in spec and "dynamicAllocation" not in spec
    for role in ("driver", "executor"):
        assert spec[role]["envFrom"] == [{"secretRef": {"name": "spark-s3"}}]


@pytest.mark.parametrize("name", MANIFESTS)
def test_main_file_exists_in_repo(name):
    spec = load(MANIFESTS[name])["spec"]
    rel = spec["mainApplicationFile"].replace("local:///opt/app/", "")
    assert (ROOT / rel).is_file()
    assert "2026-12-12" in spec["arguments"]


@pytest.mark.parametrize("name", MANIFESTS)
def test_pin_batch_sed_adds_node_selector(name):
    """Cùng phép sed với PIN_BATCH của Makefile: chèn nodeSelector ngay sau dòng `spec:`."""
    text = MANIFESTS[name].read_text(encoding="utf-8")
    assert "\nspec:\n" in text
    pinned = text.replace("\nspec:\n", '\nspec:\n  nodeSelector:\n    bigd.role/batch: "true"\n', 1)
    for key, value in {
        "@SPARK_IMAGE@": "i",
        "@DAY@": "d",
        "@HOURS@": "0-6",
        "@PULL_POLICY@": "Never",
    }.items():
        pinned = pinned.replace(key, value)
    assert yaml.safe_load(pinned)["spec"]["nodeSelector"] == {"bigd.role/batch": "true"}
