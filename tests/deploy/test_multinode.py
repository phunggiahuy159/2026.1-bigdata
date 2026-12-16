"""Biến STORAGE, KAFKA_REPLICAS, NODE_PIN: mặc định giữ kind như cũ, bật thì manifest đổi đúng."""

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
MULTI = ["STORAGE=local-path", "KAFKA_REPLICAS=3", "NODE_PIN=on"]


def _make_n(target: str, *variables: str) -> str:
    return subprocess.run(
        ["make", "-n", *variables, target], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout


def _rendered(target: str, *variables: str) -> list:
    """Chạy phần `sed ... | kubectl apply` của target, trả các tài liệu YAML sẽ được áp."""
    docs = []
    for line in _make_n(target, *variables).splitlines():
        if line.startswith("sed ") and "| kubectl apply" in line:
            script = line.split(" | kubectl apply")[0]
            out = subprocess.run(
                ["bash", "-c", script], cwd=ROOT, check=True, capture_output=True, text=True
            )
            docs += [d for d in yaml.safe_load_all(out.stdout) if d]
    return docs


def _kafka(*variables):
    docs = {d["kind"]: d for d in _rendered("deploy-kafka", *variables)}
    return docs["KafkaNodePool"], docs["Kafka"]


def test_defaults_match_committed_manifests():
    pool, kafka = _kafka()
    committed = {
        d["kind"]: d
        for d in yaml.safe_load_all((ROOT / "deploy/kafka/kafka-cluster.yaml").read_text())
        if d
    }
    assert pool == committed["KafkaNodePool"] and kafka == committed["Kafka"]
    topics = _rendered("deploy-topics")
    assert {t["spec"]["replicas"] for t in topics} == {1}
    assert "deploy/storage/bigd-data.yaml" in _make_n("deploy-storage")
    for target in ("deploy-minio", "deploy-catalog", "deploy-mongo", "deploy-redis"):
        out = _make_n(target)
        assert "--set" not in out and "deploy/pin" not in out, target
    for target in ("smoke-spark", "deploy-stream-detect", "deploy-airflow", "deploy-collector"):
        assert "nodeSelector" not in _make_n(target), target


def test_kafka_three_brokers_sets_replication_and_isr():
    pool, kafka = _kafka("KAFKA_REPLICAS=3")
    assert pool["spec"]["replicas"] == 3
    config = kafka["spec"]["kafka"]["config"]
    assert config["default.replication.factor"] == 3 and config["min.insync.replicas"] == 2
    assert config["offsets.topic.replication.factor"] == 3
    assert (
        config["transaction.state.log.replication.factor"] == 3
        and config["transaction.state.log.min.isr"] == 2
    )
    assert {t["spec"]["replicas"] for t in _rendered("deploy-topics", "KAFKA_REPLICAS=3")} == {3}


def test_local_path_drops_static_pv_and_selector():
    pool, _ = _kafka("STORAGE=local-path")
    assert (
        pool["spec"]["storage"]["class"] == "local-path"
        and "selector" not in pool["spec"]["storage"]
    )
    assert "deploy/storage/local-path.yaml" in _make_n("deploy-storage", "STORAGE=local-path")
    docs = list(yaml.safe_load_all((ROOT / "deploy/storage/local-path.yaml").read_text()))
    assert {d["kind"] for d in docs} == {"PersistentVolumeClaim"}
    assert {d["metadata"]["name"] for d in docs} == {
        "catalog-postgres-data",
        "mongodb-data",
        "redis-data",
    }
    assert all(
        d["spec"]["storageClassName"] == "local-path" and "volumeName" not in d["spec"]
        for d in docs
    )
    assert "persistence.storageClass=local-path" in _make_n("deploy-minio", "STORAGE=local-path")


def test_node_pin_adds_role_selectors():
    pool, kafka = _kafka("NODE_PIN=on")
    for pod in (pool["spec"]["template"]["pod"], kafka["spec"]["kafkaExporter"]["template"]["pod"]):
        term = pod["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"][
            "nodeSelectorTerms"
        ][0]
        assert term["matchExpressions"] == [
            {"key": "role", "operator": "In", "values": ["storage"]}
        ]
    smoke = _rendered("smoke-spark", "NODE_PIN=on")[0]
    assert smoke["spec"]["nodeSelector"] == {"role": "batch"}
    detect = _rendered("deploy-stream-detect", "NODE_PIN=on")[0]
    assert detect["spec"]["nodeSelector"] == {"role": "streaming"}
    collector = [
        d for d in _rendered("deploy-collector", "NODE_PIN=on") if d["kind"] == "Deployment"
    ][0]
    assert collector["spec"]["template"]["spec"]["nodeSelector"] == {"role": "serving"}
    airflow = [d for d in _rendered("deploy-airflow", "NODE_PIN=on") if d["kind"] == "Deployment"][
        0
    ]
    assert airflow["spec"]["template"]["spec"]["nodeSelector"] == {"role": "batch"}


@pytest.mark.parametrize(
    ("name", "role"),
    [
        ("minio", "storage"),
        ("iceberg-catalog", "storage"),
        ("mongodb", "serving"),
        ("redis", "serving"),
    ],
)
def test_pin_values_files_use_role_labels(name, role):
    values = yaml.safe_load((ROOT / f"deploy/pin/{name}.yaml").read_text())
    selectors = [v for p, v in _find(values) if p[-1] == "nodeSelector"]
    assert selectors and all(s == {"role": role} for s in selectors)
    assert f"-f deploy/pin/{name}.yaml" in _make_n(
        {
            "minio": "deploy-minio",
            "iceberg-catalog": "deploy-catalog",
            "mongodb": "deploy-mongo",
            "redis": "deploy-redis",
        }[name],
        "NODE_PIN=on",
    )


def _find(node, path=()):
    if isinstance(node, dict):
        for key, value in node.items():
            yield (*path, key), value
            yield from _find(value, (*path, key))


@pytest.mark.skipif(shutil.which("helm") is None, reason="cần helm và repo chart đã thêm")
def test_helm_template_with_multinode_values():
    cmd = [
        "helm", "template", "minio", "minio/minio", "--version", "5.4.0", "-n", "minio",
        "-f", "deploy/minio/values.yaml", "--set", "persistence.storageClass=local-path",
        "--set", "persistence.volumeName=null", "-f", "deploy/pin/minio.yaml",
    ]  # fmt: skip
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    if result.returncode != 0 and "not found" in result.stderr:
        pytest.skip("chưa có repo chart minio")
    assert result.returncode == 0, result.stderr
    assert 'storageClassName: "local-path"' in result.stdout and "volumeName" not in result.stdout
    assert "role: storage" in result.stdout
