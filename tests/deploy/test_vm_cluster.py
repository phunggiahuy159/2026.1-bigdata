"""Cụm thật 3 VM (k3s): script cài, target vm-*, nhãn theo bố cục, kubeconfig riêng."""

import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
K3S = ROOT / "deploy/k3s"
VARS = ["VM1_SSH=u1@h1", "VM2_SSH=u2@h2", "VM3_SSH=u3@h3", "VM1_IP=100.64.0.1"]
KUBECONFIG_VM = str(Path.home() / "bigd/kube/config-vm")


def _make_n(target: str, *variables: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["make", "-n", *variables, target], cwd=ROOT, check=check, capture_output=True, text=True
    )


def _out(target: str, *variables: str) -> str:
    return _make_n(target, *variables).stdout


@pytest.mark.parametrize("script", sorted(K3S.glob("*.sh")), ids=lambda p: p.name)
def test_scripts_are_valid_bash_and_executable(script):
    subprocess.run(["bash", "-n", str(script)], check=True)
    assert os.access(script, os.X_OK)
    assert script.read_text().startswith("#!/usr/bin/env bash\n")
    assert "set -euo pipefail" in script.read_text()


def test_server_script_uses_tailscale_and_disables_traefik_servicelb():
    out = subprocess.run(
        [str(K3S / "install-server.sh"), "--node-ip", "100.64.0.1", "--version", "v1.0.0+k3s1",
         "--dry-run"],
        check=True, capture_output=True, text=True,
    ).stdout  # fmt: skip
    for part in (
        "server",
        "--node-ip 100.64.0.1",
        "--advertise-address 100.64.0.1",
        "--flannel-iface tailscale0",
        "--disable traefik",
        "--disable servicelb",
        "--tls-san 100.64.0.1",
        "INSTALL_K3S_VERSION=v1.0.0+k3s1",
    ):
        assert part in out, part
    extra = subprocess.run(
        [str(K3S / "install-server.sh"), "--node-ip", "1.2.3.4", "--version", "v", "--iface", "ts9",
         "--tls-san", "k3s.example", "--dry-run"],
        check=True, capture_output=True, text=True,
    ).stdout  # fmt: skip
    assert "--flannel-iface ts9" in extra and "--tls-san k3s.example" in extra


def test_agent_script_takes_token_from_file_or_env_never_argv(tmp_path):
    token = tmp_path / "token"
    token.write_text("s3cr3t-token\n")
    base = [str(K3S / "install-agent.sh"), "--url", "https://100.64.0.1:6443", "--node-ip",
            "100.64.0.2", "--version", "v1.0.0+k3s1", "--dry-run"]  # fmt: skip
    from_file = subprocess.run(
        [*base, "--token-file", str(token)],
        check=True,
        capture_output=True,
        text=True,
        env={"PATH": os.environ["PATH"]},
    ).stdout
    assert (
        "K3S_URL=https://100.64.0.1:6443" in from_file and "--flannel-iface tailscale0" in from_file
    )
    assert "agent --node-ip 100.64.0.2" in from_file
    assert "s3cr3t-token" not in from_file  # dry-run che token
    from_env = subprocess.run(
        base,
        check=True,
        capture_output=True,
        text=True,
        env={"PATH": os.environ["PATH"], "K3S_TOKEN": "x"},
    )
    assert from_env.returncode == 0
    missing = subprocess.run(base, capture_output=True, text=True, env={"PATH": os.environ["PATH"]})
    assert missing.returncode != 0 and "token" in missing.stderr
    no_token_arg = subprocess.run([*base, "--token", "abc"], capture_output=True, text=True)
    assert no_token_arg.returncode != 0  # không nhận token qua tham số


def test_scripts_require_version_pin():
    for name, args in (
        ("install-server.sh", ["--node-ip", "1.1.1.1"]),
        ("install-agent.sh", ["--url", "https://x:6443", "--node-ip", "1.1.1.1"]),
    ):
        res = subprocess.run(
            [str(K3S / name), *args, "--dry-run"], capture_output=True, text=True,
            env={"PATH": os.environ["PATH"], "K3S_TOKEN": "t"},
        )  # fmt: skip
        assert res.returncode != 0 and "version" in res.stderr, name


def test_vm_targets_only_use_own_kubeconfig():
    for target in ("vm-kubeconfig", "vm-label", "vm-load", "vm-deploy", "vm-status"):
        out = _out(target, *VARS)
        nested = False
        for line in out.splitlines():
            nested = (nested or "Entering directory" in line) and "Leaving directory" not in line
            if nested:
                continue
            if "kubectl" in line.split("&&")[-1] or line.lstrip().startswith(("kubectl", "helm")):
                assert f"KUBECONFIG={KUBECONFIG_VM}" in line, (target, line)
            assert str(Path.home() / "bigd/kube/config ") not in line, line
    assert "kubectl" not in _out("vm-load", *VARS)


def test_vm_targets_require_variables_and_hold_no_hosts_in_repo():
    for target, missing in (
        ("vm-kubeconfig", "VM1_IP"),
        ("vm-label", "VM2_SSH"),
        ("vm-load", "VM3_SSH"),
    ):
        given = [v for v in VARS if not v.startswith(missing + "=")]
        res = _make_n(target, *given, check=False)
        assert res.returncode != 0 and missing in res.stderr, target
    text = (ROOT / "Makefile").read_text() + "".join(p.read_text() for p in K3S.glob("*"))
    assert "100.64." not in text.replace(
        "100.64.0.1", ""
    )  # chỉ IP minh hoạ trong chú thích, nếu có
    for p in K3S.glob("*.sh"):
        assert "tskey" not in p.read_text()


def test_vm_kubeconfig_rewrites_loopback_to_tailscale_ip(tmp_path):
    out = _out("vm-kubeconfig", *VARS)
    ssh = next(x for x in out.splitlines() if x.startswith("umask 077 && ssh"))
    assert "ssh u1@h1 'sudo cat /etc/rancher/k3s/k3s.yaml'" in ssh
    sed_expr = ssh.split("| sed ")[1].split(" > ")[0].strip("'")
    result = subprocess.run(
        ["sed", sed_expr],
        input="server: https://127.0.0.1:6443\n",
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout == "server: https://100.64.0.1:6443\n"
    assert f"mv {KUBECONFIG_VM}.tmp {KUBECONFIG_VM}" in out
    assert "umask 077" in out  # file kubeconfig quyền 600


def test_vm_label_layout():
    labels = {}
    for line in _out("vm-label", *VARS).splitlines():
        if "kubectl label node" in line:
            host = line.split("ssh ")[1].split(" ")[0]
            labels[host] = set(line.split("--overwrite ")[1].split())
    assert labels == {
        "u1@h1": {"bigd.role/storage=true", "bigd.role/kafka=true"},
        "u2@h2": {f"bigd.role/{r}=true" for r in ("streaming", "serving", "batch", "kafka")},
        "u3@h3": {f"bigd.role/{r}=true" for r in ("batch", "streaming", "kafka")},
    }
    # mọi vai mà NODE_PIN dùng đều có ít nhất một node; kafka có đủ 3 node cho anti-affinity
    assert sum("bigd.role/kafka=true" in v for v in labels.values()) == 3
    for role in ("storage", "streaming", "serving", "batch"):
        assert any(f"bigd.role/{role}=true" in v for v in labels.values()), role


def test_vm_load_sends_images_only_where_needed():
    lines = [x for x in _out("vm-load", *VARS).splitlines() if "import-image.sh" in x]
    sent = [(x.split()[1], x.split()[2]) for x in lines]
    spark = {t for t, i in sent if i.startswith("bigd/spark:")}
    assert spark == {"u2@h2", "u3@h3"}
    assert {t for t, i in sent if i.startswith(("bigd/collector:", "bigd/serving:"))} == {"u2@h2"}
    assert all("u1@h1" != t for t, _ in sent)


def test_import_image_script_with_fake_ssh_and_docker(tmp_path):
    log = tmp_path / "calls.log"
    for name, body in (
        (
            "docker",
            'echo "docker $*" >> "$FAKE_LOG"; [ "$1" = save ] && printf image-bytes; exit 0',
        ),
        ("ssh", 'echo "ssh $*" >> "$FAKE_LOG"; cat > /dev/null; exit "${FAKE_SSH_RC:-0}"'),
    ):
        f = tmp_path / name
        f.write_text(f"#!/usr/bin/env bash\n{body}\n")
        f.chmod(0o755)
    env = {"PATH": f"{tmp_path}:{os.environ['PATH']}", "FAKE_LOG": str(log)}
    run = subprocess.run(
        [str(K3S / "import-image.sh"), "u2@h2", "bigd/spark:1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert run.returncode == 0, run.stderr
    calls = log.read_text()
    assert "docker save bigd/spark:1" in calls
    assert "gunzip | sudo k3s ctr -n k8s.io images import -" in calls
    # image đã có trên VM (ls trả đúng tên): bỏ qua, không docker save
    log.write_text("")
    (tmp_path / "ssh").write_text(
        '#!/usr/bin/env bash\necho "ssh $*" >> "$FAKE_LOG"\n'
        'case "$*" in *"images ls"*) echo docker.io/bigd/spark:1;; esac\n'
    )
    skipped = subprocess.run(
        [str(K3S / "import-image.sh"), "u2@h2", "bigd/spark:1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert "bỏ qua" in skipped.stdout and "docker save" not in log.read_text()


def test_vm_deploy_variables_and_steps():
    out = _out("vm-deploy", *VARS, f"MODEL_TAR={ROOT / 'Makefile'}")
    make_line = next(x for x in out.splitlines() if "deploy-core" in x)
    for part in (
        f"KUBECONFIG={KUBECONFIG_VM}",
        "PROFILE=demo", "STORAGE=local-path", "KAFKA_REPLICAS=3", "NODE_PIN=on",
        "PULL_POLICY=IfNotPresent", "SPARK_EXECUTORS=2", "STREAM_EXECUTORS=2",
        "deploy-stream-detect",
    ):  # fmt: skip
        assert part in make_line, part
    assert "deploy-certstream-server deploy-collector" in out
    assert "serving/Makefile deploy-serving" in out and "jobs/batch_ml/Makefile model-import" in out
    missing = _make_n("vm-deploy", *VARS, "MODEL_TAR=/nonexistent/model.tar")
    assert "model-export" in missing.stdout  # kiểm file mô hình trước khi chạy


def _services() -> dict:
    import yaml

    return yaml.safe_load((ROOT / "deploy/services.yaml").read_text())


def test_kafka_exporter_uses_broker_image_listed_in_services():
    import yaml

    docs = list(yaml.safe_load_all((ROOT / "deploy/kafka/kafka-cluster.yaml").read_text()))
    kafka = next(d for d in docs if d["kind"] == "Kafka")
    exporter_image = kafka["spec"]["kafkaExporter"]["image"]
    kafka_images = next(s for s in _services()["services"] if s["name"] == "kafka")["images"]
    assert exporter_image in kafka_images
    assert "image" not in kafka["spec"]["kafka"]  # broker dùng image mặc định của Strimzi


def test_system_images_roles_come_from_services_yaml():
    script = K3S / "system-images.py"
    out = subprocess.run(
        ["python3", str(script)], check=True, capture_output=True, text=True
    ).stdout.splitlines()
    pairs = [line.split(" ", 1) for line in out]
    roles = {}
    for role, image in pairs:
        roles.setdefault(image, set()).add(role)
    assert roles["quay.io/strimzi/operator:1.3.0"] == {"all"}  # cả 3 VM (rack awareness)
    assert roles["quay.io/strimzi/kafka:1.3.0-kafka-4.2.2"] == {"kafka"}
    assert roles["docker.io/mongo:8.3.18"] == roles["docker.io/redis:8.10.2"] == {"serving"}
    storage = {i for i, r in roles.items() if r == {"storage"}}
    for needle in (
        "pgsty/minio",
        "pgsty/mc",
        "postgres",
        "lakekeeper",
        "spark-operator",
        "certstream",
        "kubectl",
    ):
        assert any(needle in i for i in storage), needle
    assert not any("airflow" in i or "prometheus" in i or "trino" in i for i in roles)
    # mọi image đều có trong services.yaml (không viết cứng chỗ khác)
    data = _services()
    known = {i for s in data["services"] for i in s["images"]} | {
        e["image"] for e in data["extra_images"]
    }
    assert set(roles) <= known
    # certstream trong manifest khớp danh sách
    certstream = (ROOT / "ingestion/k8s/certstream-server.yaml").read_text()
    assert next(i for i in roles if "certstream" in i) in certstream


def test_vm_load_system_option():
    off = _out("vm-load", *VARS)
    assert "vm-load-system" not in off
    on = _out("vm-load", *VARS, "VM_LOAD_SYSTEM=on")
    assert "vm-load-system" in on
    system = _out("vm-load-system", *VARS)
    assert "system-images.py" in system and "import-system-image.sh" in system
    assert "u1@h1 u2@h2 u3@h3" in system  # image all và kafka vào cả 3 VM


def test_import_system_image_script_with_fakes(tmp_path):
    log = tmp_path / "calls.log"
    for name, body in (
        ("docker", 'echo "docker $*" >> "$FAKE_LOG"; [ "$1" = save ] && printf bytes; exit 0'),
        ("ssh", 'echo "ssh $*" >> "$FAKE_LOG"; cat > /dev/null 2>&1 || true; exit 0'),
    ):
        f = tmp_path / name
        f.write_text(f"#!/usr/bin/env bash\n{body}\n")
        f.chmod(0o755)
    env = {"PATH": f"{tmp_path}:{os.environ['PATH']}", "FAKE_LOG": str(log)}
    ref = "docker.io/pgsty/mc:T1@sha256:abc"
    res = subprocess.run(
        [str(K3S / "import-system-image.sh"), "u1@h1", ref], env=env, capture_output=True, text=True
    )
    assert res.returncode == 0, res.stderr
    calls = log.read_text()
    assert f"docker pull --platform linux/amd64 {ref}" in calls
    assert (
        "docker save docker.io/pgsty/mc:T1" in calls
        and "--platform" not in calls.split("docker save")[1]
    )
    assert "images tag 'docker.io/pgsty/mc:T1' 'docker.io/pgsty/mc@sha256:abc'" in calls


def test_vm_deploy_exposes_serving_nodeport_only_on_vm_cluster():
    out = _out("vm-deploy", *VARS, f"MODEL_TAR={ROOT / 'Makefile'}")
    assert '"type":"NodePort"' in out and '"nodePort":30851' in out
    custom = _out("vm-deploy", *VARS, f"MODEL_TAR={ROOT / 'Makefile'}", "SERVING_NODEPORT=31000")
    assert '"nodePort":31000' in custom
    assert "type: ClusterIP" in (ROOT / "serving/k8s/serving.yaml").read_text()  # kind giữ nguyên


def _fake_kubectl(tmp_path, drivers: dict[str, str], executors: dict[str, list[tuple[str, str]]]):
    log = tmp_path / "kubectl.log"
    cases = ['  "delete pod "*) exit 0;;']
    for app, sel in drivers.items():
        cases.append(f'  "get pod {app}-driver "*) printf "{sel}";;')
    for app, pods in executors.items():
        lines = "".join(f"{n} {s}\\n" for n, s in pods)
        cases.append(f'  *"app-name={app}"*) printf "{lines}";;')
    script = (
        '#!/usr/bin/env bash\necho "$*" >> "$FAKE_LOG"\ncase "$*" in\n'
        + "\n".join(cases)
        + "\n  *) exit 1;;\nesac\n"
    )
    f = tmp_path / "kubectl"
    f.write_text(script)
    f.chmod(0o755)
    return {"PATH": f"{tmp_path}:{os.environ['PATH']}", "FAKE_LOG": str(log)}, log


def test_stream_clean_deletes_only_orphan_executors(tmp_path):
    env, log = _fake_kubectl(
        tmp_path,
        {"stream-detect": "spark-new"},
        {"stream-detect": [("old-exec-1", "spark-old"), ("new-exec-1", "spark-new")]},
    )
    res = subprocess.run(
        [str(K3S / "stream-clean.sh")], env=env, capture_output=True, text=True, check=True
    )
    calls = log.read_text()
    assert (
        "delete pod old-exec-1 -n spark" in calls
        and "new-exec-1 -n spark" not in calls.split("delete")[-1]
    )
    assert "old-exec-1" in res.stdout and "stream-detect" in res.stdout
    assert "new-exec-1" not in res.stdout


def test_stream_clean_silent_when_nothing_to_delete_or_no_driver(tmp_path):
    env, log = _fake_kubectl(
        tmp_path,
        {"stream-detect": "spark-new"},
        {"stream-detect": [("new-exec-1", "spark-new")]},
    )
    res = subprocess.run(
        [str(K3S / "stream-clean.sh")], env=env, capture_output=True, text=True, check=True
    )
    assert res.stdout == "" and "delete" not in log.read_text()
    # không có pod driver: không đụng executor nào
    env2, log2 = _fake_kubectl(tmp_path, {}, {"stream-detect": [("old", "spark-old")]})
    res2 = subprocess.run(
        [str(K3S / "stream-clean.sh")], env=env2, capture_output=True, text=True, check=True
    )
    assert res2.stdout == "" and "delete" not in log2.read_text()


def test_stream_clean_dry_run_and_bronze(tmp_path):
    env, log = _fake_kubectl(
        tmp_path,
        {"stream-bronze": "b-new"},
        {"stream-bronze": [("b-old", "b-older")]},
    )
    res = subprocess.run(
        [str(K3S / "stream-clean.sh"), "--dry-run"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "sẽ xoá" in res.stdout and "b-old" in res.stdout and "delete" not in log.read_text()


def test_stream_clean_targets_use_own_kubeconfig():
    kc = f"KUBECONFIG={KUBECONFIG_VM}"
    assert f"{kc} deploy/k3s/stream-clean.sh" in _out("vm-stream-clean", *VARS)
    status = _out("vm-status", *VARS)
    assert f"{kc} deploy/k3s/stream-clean.sh --dry-run" in status  # chỉ báo
    deploy = _out("vm-deploy", *VARS, f"MODEL_TAR={ROOT / 'Makefile'}")
    assert (
        "make vm-stream-clean" in deploy.replace("$(MAKE)", "make") or "vm-stream-clean" in deploy
    )
    other = _out("vm-stream-clean", *VARS, "VM_KUBECONFIG=/tmp/kind-config")
    assert "KUBECONFIG=/tmp/kind-config deploy/k3s/stream-clean.sh" in other
