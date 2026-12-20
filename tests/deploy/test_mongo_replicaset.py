"""MONGO_MODE=replicaset (PSA): mặc định giữ 1 node; bật thì values, ghim, Secret, URI đổi đúng.

Không cần cụm: so `make -n`, đọc values đã chồng lớp và chạy script Secret với kubectl giả.
"""

import os
import re
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
VM = ["VM1_SSH=u1@h1", "VM2_SSH=u2@h2", "VM3_SSH=u3@h3", "VM1_IP=100.64.0.1"]
RS = ["MONGO_MODE=replicaset", "STORAGE=local-path"]


def _make(*args: str) -> str:
    return subprocess.run(
        ["make", "-n", *args], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout


def _merge(a: dict, b: dict) -> dict:
    out = dict(a)
    for k, v in b.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _merge(out[k], v)
        elif v is None:
            out.pop(k, None)  # helm: null xoá khoá
        else:
            out[k] = v
    return out


def _helm_files(out: str) -> list[str]:
    line = next(x for x in out.splitlines() if "deploy/mongodb/values.yaml" in x)
    return re.findall(r"-f (\S+\.yaml)", line)


def _values(*vars_: str) -> dict:
    d: dict = {}
    for f in _helm_files(_make("deploy-mongo", *vars_)):
        d = _merge(d, yaml.safe_load((ROOT / f).read_text()))
    return d


def _mib(v: str) -> int:
    n, unit = re.fullmatch(r"(\d+)(Mi|Gi)", v).groups()
    return int(n) * (1024 if unit == "Gi" else 1)


def test_default_commands_have_no_replicaset_trace():
    for target, extra in (
        ("deploy-mongo", []),
        ("deploy-mongo", ["PROFILE=lite", "NODE_PIN=on", "STORAGE=local-path"]),
        ("secrets", []),
        ("secrets-stream-detect", []),
        ("vm-label", [*VM, "VM_PROFILE=lite"]),
        ("vm-deploy", [*VM, "MODEL_TAR=/etc/hostname"]),
    ):
        out = _make(target, *extra)
        assert "replicaset" not in out and "mongo-rs" not in out and "role/mongo" not in out, target
    assert _helm_files(_make("deploy-mongo")) == ["deploy/mongodb/values.yaml"]
    pinned = _helm_files(_make("deploy-mongo", "NODE_PIN=on"))
    assert pinned == ["deploy/mongodb/values.yaml", "deploy/pin/mongodb.yaml"]


def test_replicaset_helm_files_pin_and_lite_overlays():
    files = _helm_files(_make("deploy-mongo", *RS, "PROFILE=lite", "NODE_PIN=on"))
    assert files == [
        "deploy/mongodb/values.yaml",
        "deploy/profile/demo/mongodb.yaml",
        "deploy/profile/lite/mongodb.yaml",
        "deploy/pin/mongodb-replicaset.yaml",  # thay deploy/pin/mongodb.yaml (nhãn serving)
        "deploy/mongodb/replicaset.yaml",
    ]
    default = _helm_files(_make("deploy-mongo", *RS))
    assert default == ["deploy/mongodb/values.yaml", "deploy/mongodb/replicaset.yaml"]
    assert "cần STORAGE=local-path" in _make("deploy-mongo", *RS)


def test_replicaset_requires_local_path_storage():
    r = subprocess.run(
        ["make", "mongo-rs-check", "MONGO_MODE=replicaset"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert r.returncode != 0 and "STORAGE=local-path" in r.stdout
    ok = subprocess.run(
        ["make", "mongo-rs-check", *RS], cwd=ROOT, capture_output=True, text=True, check=True
    )
    assert ok.returncode == 0


def test_psa_values_three_members_one_per_node():
    v = _values(*RS, "PROFILE=lite", "NODE_PIN=on")
    rs = v["replicaSet"]
    assert rs["enabled"] and rs["secondaries"] == 1 and rs["arbiter"]["enabled"]  # P + S + A
    assert rs["keySecretName"] == "mongodb-keyfile" and rs["name"] == "rs0"
    for aff in (v["affinity"], rs["arbiter"]["affinity"]):
        (term,) = aff["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
        assert term["topologyKey"] == "kubernetes.io/hostname"
        assert term["labelSelector"]["matchLabels"] == {
            "app.kubernetes.io/name": "mongodb",
            "app.kubernetes.io/instance": "mongodb",
        }
    assert v["nodeSelector"] == {"bigd.role/mongo": "true"}
    assert rs["arbiter"]["nodeSelector"] == {"bigd.role/mongo": "true", "bigd.role/serving": "true"}
    # node dữ liệu tránh VM serving (nơi đặt arbiter) bằng nodeAffinity
    na = v["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
    assert na["nodeSelectorTerms"][0]["matchExpressions"] == [
        {"key": "bigd.role/serving", "operator": "DoesNotExist"}
    ]
    # PVC động theo pod, không dùng PVC tĩnh mongodb-data
    assert "persistentVolumeClaimName" not in v["storage"]
    assert v["storage"]["className"] == "local-path" and v["storage"]["requestedSize"]


def test_replicaset_resources_and_probes():
    v = _values(*RS, "PROFILE=lite")
    # secondary cùng StatefulSet với primary nên cùng limit 768Mi như chế độ 1 node
    assert v["resources"]["limits"]["memory"] == "768Mi"
    arb = v["replicaSet"]["arbiter"]["resources"]
    assert _mib(arb["limits"]["memory"]) == 256
    assert _mib(arb["requests"]["memory"]) == 128  # cùng mức ở lite và default
    for probe in ("customStartupProbe", "customLivenessProbe", "customReadinessProbe"):
        assert v[probe]["tcpSocket"] == {"port": 27017}, probe  # không sinh mongosh


def test_labels_and_inner_make_only_with_replicaset():
    labels = {}
    for ln in _make("vm-label", *VM, "VM_PROFILE=lite", "MONGO_MODE=replicaset").splitlines():
        if "kubectl label node" in ln:
            labels[ln.split("ssh ")[1].split(" ")[0]] = set(ln.split("--overwrite ")[1].split())
    assert all("bigd.role/mongo=true" in v for v in labels.values()) and len(labels) == 3
    deploy = _make("vm-deploy", *VM, "MODEL_TAR=/etc/hostname", "MONGO_MODE=replicaset")
    assert "MONGO_MODE=replicaset" in next(x for x in deploy.splitlines() if "deploy-core" in x)
    assert "MONGO_MODE=replicaset" in next(
        x for x in deploy.splitlines() if "serving/Makefile" in x
    )
    assert "MONGO_MODE=replicaset bash deploy/scripts/create-secrets.sh" in _make(
        "secrets", "MONGO_MODE=replicaset"
    )


FAKE_KUBECTL = """#!/usr/bin/env bash
echo "$@" >> "$FAKE_LOG"
case "$*" in
  "get namespace "*) exit 0;;
  "get secret serving -n serving -o name"*|"get secret stream-detect -n spark -o name"*) exit 0;;
  "get secret "*" -o name"*) exit 0;;
  *USERDB_USER*) printf "%s" "dXNlcg==";;
  *USERDB_PASSWORD*) printf "%s" "c2VjcmV0cHc=";;
  *redis-auth*) printf "%s" "cmVxdWlyZXBhc3MgcncK";;
esac
for arg in "$@"; do
  [[ "$arg" == --from-env-file=* ]] && cat "${arg#--from-env-file=}" >> "$FAKE_CAPTURE"
done
exit 0
"""


def _run_secret(tmp_path, script: str, mode: str | None) -> tuple[str, str]:
    kubectl = tmp_path / "kubectl"
    kubectl.write_text(FAKE_KUBECTL)
    kubectl.chmod(0o755)
    log, cap = tmp_path / "log", tmp_path / "cap"
    log.write_text("")
    cap.write_text("")
    env = {
        "PATH": "/usr/bin:/bin",
        "KUBECTL": str(kubectl),
        "FAKE_LOG": str(log),
        "FAKE_CAPTURE": str(cap),
    }
    if mode:
        env["MONGO_MODE"] = mode
    subprocess.run(["bash", str(ROOT / script)], check=True, env=env, cwd=tmp_path)
    return log.read_text(), cap.read_text()


def test_serving_secret_uri_standalone_and_replicaset(tmp_path):
    script = "serving/scripts/serving-secret.sh"
    calls, cap = _run_secret(tmp_path, script, None)
    assert (
        "MONGODB_URI=mongodb://user:secretpw@mongodb.data.svc:27017/scamradar?authSource=scamradar\n"
        in cap
    )
    assert "REDIS_URL=redis://:rw@redis.data.svc:6379/0\n" in cap
    calls, cap = _run_secret(tmp_path, script, "replicaset")
    uri = next(x for x in cap.splitlines() if x.startswith("MONGODB_URI=")).removeprefix(
        "MONGODB_URI="
    )
    assert "mongodb.data.svc" not in uri
    assert uri.startswith(
        "mongodb://user:secretpw@mongodb-0.mongodb-internal.data.svc.cluster.local:27017,"
    )
    assert ",mongodb-1.mongodb-internal.data.svc.cluster.local:27017/scamradar?" in uri
    for opt in ("replicaSet=rs0", "w=majority", "wtimeoutMS=10000", "authSource=scamradar"):
        assert opt in uri
    assert "secretpw" not in calls  # mật khẩu không nằm trong argv


def test_stream_detect_secret_uri_standalone_and_replicaset(tmp_path):
    script = "deploy/scripts/stream-detect-secret.sh"
    _, cap = _run_secret(tmp_path, script, None)
    assert (
        "MONGODB_URI=mongodb://user:secretpw@mongodb.data.svc:27017/scamradar?authSource=scamradar\n"
        in cap
    )
    calls, cap = _run_secret(tmp_path, script, "replicaset")
    line = next(x for x in cap.splitlines() if x.startswith("MONGODB_URI="))
    assert "replicaSet=rs0" in line and "w=majority" in line and "mongodb-1." in line
    assert "readPreference" not in line  # stream-detect ghi nhiều, đọc từ primary
    assert any(x.startswith("REDIS_URL=") for x in cap.splitlines())
    assert "secretpw" not in calls


def test_keyfile_secret_only_in_replicaset_mode(tmp_path):
    env_file = tmp_path / ".env"
    names = (
        "MINIO_ROOT_USER MINIO_ROOT_PASSWORD POSTGRES_DB POSTGRES_USER POSTGRES_PASSWORD "
        "POSTGRES_SUPERUSER_PASSWORD CATALOG_ENCRYPTION_KEY MONGODB_ROOT_PASSWORD "
        "MONGODB_APP_PASSWORD REDIS_PASSWORD GRAFANA_ADMIN_PASSWORD"
    ).split()
    env_file.write_text("".join(f"{n}=fake-{n.lower()}-v1\n" for n in names))
    kubectl = tmp_path / "kubectl"
    kubectl.write_text(FAKE_KUBECTL)
    kubectl.chmod(0o755)

    def run(mode):
        log, cap = tmp_path / "log", tmp_path / "cap"
        log.write_text("")
        cap.write_text("")
        env = {
            **os.environ,
            "ENV_FILE": str(env_file),
            "KUBECTL": str(kubectl),
            "FAKE_LOG": str(log),
            "FAKE_CAPTURE": str(cap),
        }
        env.pop("MONGO_MODE", None)
        if mode:
            env["MONGO_MODE"] = mode
        subprocess.run(
            ["bash", str(ROOT / "deploy/scripts/create-secrets.sh")], check=True, env=env
        )
        return log.read_text(), cap.read_text()

    log, cap = run(None)
    assert "mongodb-keyfile" not in log
    log, cap = run("replicaset")
    assert "create secret generic mongodb-keyfile -n data" in log
    key = next(x for x in cap.splitlines() if x.startswith("keyfile=")).removeprefix("keyfile=")
    assert re.fullmatch(r"[A-Za-z0-9+/=]{128}", key)  # chart: 6-1024 ký tự base64
    assert key not in log  # không nằm trong argv
