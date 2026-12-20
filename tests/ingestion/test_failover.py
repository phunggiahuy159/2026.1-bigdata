"""Collector và certstream-server chuyển node được khi VM chết, mà vẫn ưu tiên ở cạnh nhau."""

import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
K8S = ROOT / "ingestion/k8s"


def _pod_spec(name: str) -> dict:
    docs = yaml.safe_load_all((K8S / name).read_text(encoding="utf-8"))
    dep = next(d for d in docs if d and d["kind"] == "Deployment")
    return dep["spec"]["template"]["spec"]


def _make_n(*args: str) -> str:
    return subprocess.run(
        ["make", "-n", *args], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout


def test_collector_prefers_certstream_node_but_is_not_pinned():
    spec = _pod_spec("collector.yaml")
    assert "nodeSelector" not in spec
    aff = spec["affinity"]["podAffinity"]
    assert "requiredDuringSchedulingIgnoredDuringExecution" not in aff
    (term,) = aff["preferredDuringSchedulingIgnoredDuringExecution"]
    assert term["podAffinityTerm"]["topologyKey"] == "kubernetes.io/hostname"
    assert term["podAffinityTerm"]["labelSelector"]["matchLabels"] == {"app": "certstream-server"}


def test_both_pods_leave_a_dead_node_after_30_seconds():
    for name in ("collector.yaml", "certstream-server.yaml"):
        tol = {t["key"]: t for t in _pod_spec(name)["tolerations"]}
        for key in ("node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable"):
            assert tol[key]["effect"] == "NoExecute" and tol[key]["tolerationSeconds"] == 30, name


def test_certstream_server_manifest_has_no_hard_pin():
    spec = _pod_spec("certstream-server.yaml")
    assert "nodeSelector" not in spec and "nodeAffinity" not in spec.get("affinity", {})


def test_make_commands_without_node_pin_have_no_selector():
    for target in ("deploy-collector", "deploy-certstream-server"):
        out = _make_n(target)
        assert "nodeSelector" not in out and "bigd.role" not in out, target
    assert "PIN_SERVING" not in _make_n("deploy-collector", "NODE_PIN=on")
    assert "nodeSelector" not in _make_n("deploy-collector", "NODE_PIN=on")
