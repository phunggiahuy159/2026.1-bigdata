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
        assert term["matchExpressions"] == [{"key": "bigd.role/storage", "operator": "Exists"}]
    smoke = _rendered("smoke-spark", "NODE_PIN=on")[0]
    assert smoke["spec"]["nodeSelector"] == {"bigd.role/batch": "true"}
    detect = _rendered("deploy-stream-detect", "NODE_PIN=on")[0]
    # webhook Spark Operator không cho trộn spec.nodeSelector với driver/executor
    assert "nodeSelector" not in detect["spec"]
    assert detect["spec"]["driver"]["nodeSelector"] == {
        "bigd.role/streaming": "true",
        "bigd.role/serving": "true",
    }
    assert detect["spec"]["executor"]["nodeSelector"] == {"bigd.role/streaming": "true"}
    collector = [
        d for d in _rendered("deploy-collector", "NODE_PIN=on") if d["kind"] == "Deployment"
    ][0]
    # collector không ghim cứng vào serving: ưu tiên cạnh certstream-server
    assert "nodeSelector" not in collector["spec"]["template"]["spec"]
    airflow = [d for d in _rendered("deploy-airflow", "NODE_PIN=on") if d["kind"] == "Deployment"][
        0
    ]
    assert airflow["spec"]["template"]["spec"]["nodeSelector"] == {"bigd.role/batch": "true"}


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
    assert selectors and all(s == {f"bigd.role/{role}": "true"} for s in selectors)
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
    assert 'bigd.role/storage: "true"' in result.stdout


def test_kind_multinode_config_labels_and_storageclass():
    config = yaml.safe_load((ROOT / "deploy/kind/bigd-mn.yaml").read_text())
    roles = [n["role"] for n in config["nodes"]]
    assert roles == ["control-plane", "worker", "worker"]
    labels = []
    for node in config["nodes"]:
        patch = yaml.safe_load(node["kubeadmConfigPatches"][0])
        labels.append(set(patch["nodeRegistration"]["kubeletExtraArgs"]["node-labels"].split(",")))
    assert labels == [
        {"bigd.role/storage=true", "bigd.role/kafka=true"},
        {"bigd.role/streaming=true", "bigd.role/serving=true", "bigd.role/kafka=true"},
        {"bigd.role/batch=true", "bigd.role/kafka=true"},
    ]
    assert (
        yaml.safe_load(config["nodes"][0]["kubeadmConfigPatches"][0])["nodeRegistration"]["taints"]
        == []
    )
    sc = yaml.safe_load((ROOT / "deploy/kind/local-path-storageclass.yaml").read_text())
    assert sc["metadata"]["name"] == "local-path" and sc["provisioner"] == "rancher.io/local-path"


def test_mn_targets_use_only_own_kubeconfig():
    out = _make_n("mn-up") + _make_n("mn-down") + _make_n("mn-deploy") + _make_n("mn-status")
    assert "config-mn" in out and "bigd-mn" in out
    kubeconfig = str(Path.home() / "bigd/kube/config")
    assert kubeconfig + " " not in out and not out.rstrip().endswith(kubeconfig)
    nested = False  # dòng trong make con kế thừa KUBECONFIG của dòng gọi (kiểm ở test riêng)
    for line in out.splitlines():
        nested = (nested or "Entering directory" in line) and "Leaving directory" not in line
        if not nested and line.lstrip().startswith(("kubectl", "helm")):
            raise AssertionError(f"lệnh thiếu KUBECONFIG riêng: {line}")
    assert "kind create cluster" in out and "--kubeconfig" in out
    assert "--cluster" not in out and "kind delete cluster --name bigd " not in out
    assert "MemAvailable" in _make_n("mn-up") and "14000000" in _make_n("mn-up")
    deploy = _make_n("mn-deploy")
    for variable in (
        "PROFILE=demo",
        "STORAGE=local-path",
        "NODE_PIN=on",
        "PULL_POLICY=IfNotPresent",
    ):
        assert variable in deploy
    assert "kind load docker-image" in _make_n("mn-load") and "--name bigd-mn" in _make_n("mn-load")


def test_node_pin_passes_spark_node_pin_to_airflow():
    def env(*variables):
        out = _make_n("deploy-airflow", *variables)
        line = next(x for x in out.splitlines() if x.startswith("sed ") and "airflow.yaml" in x)
        res = subprocess.run(
            ["bash", "-c", line.split(" | kubectl apply")[0]],
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
        )
        deployment = next(
            d for d in yaml.safe_load_all(res.stdout) if d and d["kind"] == "Deployment"
        )
        return {
            e["name"]: e["value"]
            for e in deployment["spec"]["template"]["spec"]["containers"][0]["env"]
        }

    assert env()["SPARK_NODE_PIN"] == "off"
    assert env("NODE_PIN=on")["SPARK_NODE_PIN"] == "on"
    assert env("NODE_PIN=on", "PROFILE=demo")["SPARK_PROFILE"] == "demo"


def test_mn_targets_load_and_deploy_serving_on_own_cluster():
    load = _make_n("mn-load")
    assert "-f serving/Makefile load-serving KIND_CLUSTER=bigd-mn" in load
    assert "kind load docker-image bigd/serving:" in load and "--name bigd-mn" in load
    deploy = _make_n("mn-deploy")
    line = next(x for x in deploy.splitlines() if "serving/Makefile" in x)
    for part in (
        "KUBECONFIG=" + str(Path.home() / "bigd/kube/config-mn"),
        "deploy-serving",
        "NODE_PIN=on",
        "PULL_POLICY=IfNotPresent",
        "KIND_CLUSTER=bigd-mn",
    ):
        assert part in line, part
    # nạp image sau khi nền tảng (và Secret mongodb-app) đã có
    assert deploy.index("deploy-collector") < deploy.index("serving/Makefile")


def test_serving_secret_script_with_fake_kubectl(tmp_path):
    """serving-secret đọc mongodb-app, không để mật khẩu trong argv, dùng KUBECTL từ môi trường."""
    log = tmp_path / "calls.log"
    fake = tmp_path / "kubectl"
    fake.write_text(
        '#!/usr/bin/env bash\necho "$@" >> "$FAKE_LOG"\n'
        'case "$*" in\n'
        '  "get namespace serving") exit 0;;\n'
        '  "get secret serving -n serving -o name --ignore-not-found") exit 0;;\n'
        '  *USERDB_USER*) printf "%s" "dXNlcg==";;\n'
        '  *USERDB_PASSWORD*) printf "%s" "c2VjcmV0cHc=";;\n'
        '  "create secret generic serving"*) ;;\n'
        "esac\n"
    )
    fake.chmod(0o755)
    env = {"PATH": "/usr/bin:/bin", "KUBECTL": str(fake), "FAKE_LOG": str(log)}
    subprocess.run(
        ["bash", str(ROOT / "serving/scripts/serving-secret.sh")], check=True, env=env, cwd=tmp_path
    )
    calls = log.read_text()
    assert "create secret generic serving -n serving --from-env-file=" in calls
    assert "secretpw" not in calls and "c2VjcmV0cHc=" not in calls


def _terms(pod: dict) -> list:
    required = pod["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
    return required["nodeSelectorTerms"][0]["matchExpressions"]


def test_kafka_three_brokers_pinned_get_own_label_anti_affinity_and_rack():
    pool, kafka = _kafka("KAFKA_REPLICAS=3", "NODE_PIN=on")
    pod = pool["spec"]["template"]["pod"]
    assert pool["spec"]["replicas"] == 3
    assert _terms(pod) == [{"key": "bigd.role/kafka", "operator": "Exists"}]
    anti = pod["affinity"]["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
    assert len(anti) == 1 and anti[0]["topologyKey"] == "kubernetes.io/hostname"
    selector = anti[0]["labelSelector"]["matchLabels"]
    assert selector == {"strimzi.io/cluster": "bigd-kafka", "strimzi.io/pool-name": "broker"}
    assert pool["metadata"]["name"] == selector["strimzi.io/pool-name"]
    assert pool["metadata"]["labels"]["strimzi.io/cluster"] == selector["strimzi.io/cluster"]
    exporter = kafka["spec"]["kafkaExporter"]["template"]["pod"]
    assert _terms(exporter) == [{"key": "bigd.role/storage", "operator": "Exists"}]
    assert "podAntiAffinity" not in exporter["affinity"]
    assert kafka["spec"]["kafka"]["rack"] == {"topologyKey": "kubernetes.io/hostname"}
    config = kafka["spec"]["kafka"]["config"]
    assert config["default.replication.factor"] == 3 and config["min.insync.replicas"] == 2
    assert pool["spec"]["roles"] == ["controller", "broker"]


def test_kafka_three_brokers_without_pin_has_rack_but_no_affinity():
    pool, kafka = _kafka("KAFKA_REPLICAS=3")
    assert kafka["spec"]["kafka"]["rack"] == {"topologyKey": "kubernetes.io/hostname"}
    assert "template" not in pool["spec"]


def test_kafka_single_broker_keeps_storage_label_and_no_rack():
    pool, kafka = _kafka("NODE_PIN=on")
    assert _terms(pool["spec"]["template"]["pod"]) == [
        {"key": "bigd.role/storage", "operator": "Exists"}
    ]
    assert "podAntiAffinity" not in pool["spec"]["template"]["pod"]["affinity"]
    assert "rack" not in kafka["spec"]["kafka"]
    default_pool, default_kafka = _kafka()
    assert "template" not in default_pool["spec"] and "rack" not in default_kafka["spec"]["kafka"]


def test_mn_deploy_kafka_replicas_is_opt_in():
    assert "KAFKA_REPLICAS=" not in _make_n("mn-deploy")
    assert "KAFKA_REPLICAS=3" in _make_n("mn-deploy", "MN_KAFKA_REPLICAS=3")


@pytest.mark.skipif(shutil.which("helm") is None, reason="cần helm và repo chart strimzi")
def test_strimzi_chart_grants_broker_clusterrole_for_rack_init():
    cmd = [
        "helm", "template", "strimzi", "strimzi/strimzi-kafka-operator", "--version", "1.3.0",
        "-n", "kafka", "-f", "deploy/kafka/strimzi-operator-values.yaml",
    ]  # fmt: skip
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    if result.returncode != 0:
        pytest.skip("chưa có repo chart strimzi")
    docs = [d for d in yaml.safe_load_all(result.stdout) if d]
    roles = {d["metadata"]["name"]: d for d in docs if d["kind"] == "ClusterRole"}
    broker = roles["strimzi-kafka-broker"]
    assert any("nodes" in r["resources"] and "get" in r["verbs"] for r in broker["rules"])
    global_role = roles["strimzi-cluster-operator-global"]
    assert any("clusterrolebindings" in r.get("resources", []) for r in global_role["rules"])
