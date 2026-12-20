"""PROFILE=lite và VM_PROFILE=lite: default, demo không đổi; sed rút gọn; tổng request theo VM."""

import os
import re
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
VM = ["VM1_SSH=u1@h1", "VM2_SSH=u2@h2", "VM3_SSH=u3@h3", "VM1_IP=100.64.0.1"]
LITE = ["PROFILE=lite", "NODE_PIN=on", "STORAGE=local-path", "KAFKA_REPLICAS=3"]
PLACEHOLDERS = ["-e", "s/@NAME@/x/", "-e", "s/@ARGS@/[]/", "-e", "s/@DAY@/2026-01-01/g"]


def _make_n(target: str, *variables: str) -> str:
    return subprocess.run(
        ["make", "-n", *variables, target], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout


def _render(target: str, *variables: str, file: str | None = None) -> list[dict]:
    """Chạy phần `sed ... file` của target (bỏ `| kubectl apply`) và đọc YAML kết quả."""
    out = _make_n(target, *variables)
    lines = [x for x in out.splitlines() if x.startswith("sed ") and "| kubectl apply" in x]
    line = next(x for x in lines if file is None or file in x)
    script = line.split(" | kubectl apply")[0]
    if file is None:  # manifest có placeholder (jobs/*)
        script = (
            script.rsplit(" ", 1)[0] + " " + " ".join(PLACEHOLDERS) + " " + script.rsplit(" ", 1)[1]
        )
    res = subprocess.run(
        ["bash", "-c", script], cwd=ROOT, check=True, capture_output=True, text=True
    )
    return [d for d in yaml.safe_load_all(res.stdout) if d]


def _cpu(v) -> int:
    v = str(v)
    return int(v[:-1]) if v.endswith("m") else int(float(v) * 1000)


def _mem(v) -> int:
    """MiB; hỗ trợ Mi, Gi (k8s) và m, g (Spark)."""
    m = re.fullmatch(r"([\d.]+)(Mi|Gi|m|g)", str(v))
    assert m, v
    n, unit = float(m[1]), m[2]
    return round(n * (1024 if unit in ("Gi", "g") else 1))


def _merge(a: dict, b: dict) -> dict:
    out = dict(a)
    for k, v in b.items():
        out[k] = _merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out


def _values(base: str, *overlays: str) -> dict:
    d = yaml.safe_load((ROOT / base).read_text())
    for o in overlays:
        d = _merge(d, yaml.safe_load((ROOT / o).read_text()))
    return d


def _res(resources: dict) -> tuple[int, int, int, int]:
    """(cpu request, cpu limit, mem request, mem limit); cpu mCPU, mem MiB."""
    r, lim = resources["requests"], resources["limits"]
    return _cpu(r["cpu"]), _cpu(lim["cpu"]), _mem(r["memory"]), _mem(lim["memory"])


def _spark_pod(spec: dict) -> tuple[int, int, int, int]:
    mem = _mem(spec["memory"]) + _mem(spec.get("memoryOverhead", "384m"))
    return _cpu(spec.get("coreRequest", spec["cores"])), _cpu(spec["coreLimit"]), mem, mem


def _manifest_res(path: str) -> tuple[int, int, int, int]:
    doc = next(
        d for d in yaml.safe_load_all((ROOT / path).read_text()) if d["kind"] == "Deployment"
    )
    return _res(doc["spec"]["template"]["spec"]["containers"][0]["resources"])


def _per_vm() -> dict[str, dict[str, tuple[int, int, int, int]]]:
    """Từng pod của bản lite theo VM, tính từ manifest và values sau khi chồng profile."""
    kafka = _render("deploy-kafka", *LITE, file="kafka-cluster.yaml")
    pool = next(d for d in kafka if d["kind"] == "KafkaNodePool")
    broker = _res(pool["spec"]["resources"])
    k = next(d for d in kafka if d["kind"] == "Kafka")["spec"]
    exporter, topic_op = (
        _res(k["kafkaExporter"]["resources"]),
        _res(k["entityOperator"]["topicOperator"]["resources"]),
    )
    demo, lite = "deploy/profile/demo/", "deploy/profile/lite/"
    so = _values(
        "deploy/spark-operator/values.yaml",
        demo + "spark-operator.yaml",
        lite + "spark-operator.yaml",
    )
    cat = _values(
        "deploy/iceberg-catalog/values.yaml",
        demo + "iceberg-catalog.yaml",
        lite + "iceberg-catalog.yaml",
    )
    # vm-deploy lite: MinIO distributed (một pod mỗi VM) nên 2 executor x 1 core, mỗi VM một
    det = _render("deploy-stream-detect", *LITE, "STREAM_EXECUTORS=2", file="stream-detect.yaml")[
        0
    ]["spec"]
    assert det["executor"]["instances"] == 2
    minio = _res(
        _values(
            "deploy/minio/values.yaml",
            demo + "minio.yaml",
            lite + "minio.yaml",
            "deploy/minio/distributed.yaml",
        )["resources"]
    )
    return {
        "VM1": {
            "broker": broker,
            "kafkaExporter": exporter,
            "topicOperator": topic_op,
            "strimzi": _res(
                _values(
                    "deploy/kafka/strimzi-operator-values.yaml", lite + "strimzi-operator.yaml"
                )["resources"]
            ),
            "minio": minio,
            "lakekeeper": _res(cat["catalog"]["resources"]),
            "postgresql": _res(cat["postgresql"]["resources"]),
            "spark-operator controller": _res(so["controller"]["resources"]),
            "spark-operator webhook": _res(so["webhook"]["resources"]),
            "certstream-server": _manifest_res("ingestion/k8s/certstream-server.yaml"),
        },
        "VM2": {
            "broker": broker,
            "minio": minio,
            "mongodb": _res(
                _values("deploy/mongodb/values.yaml", demo + "mongodb.yaml", lite + "mongodb.yaml")[
                    "resources"
                ]
            ),
            "redis": _res(
                _values("deploy/redis/values.yaml", demo + "redis.yaml", lite + "redis.yaml")[
                    "resources"
                ]
            ),
            "collector": _manifest_res("ingestion/k8s/collector.yaml"),
            "serving": _manifest_res("serving/k8s/serving.yaml"),
            "stream-detect driver": _spark_pod(det["driver"]),
            "stream-detect executor": _spark_pod(det["executor"]),
        },
        "VM3": {
            "broker": broker,
            "minio": minio,
            "stream-detect executor": _spark_pod(det["executor"]),
        },
    }


def test_default_and_demo_unchanged_by_lite_variables():
    """Biến lite chỉ có tác dụng khi PROFILE=lite: không sed hay cờ helm thừa ở default và demo."""
    for profile in ("PROFILE=default", "PROFILE=demo"):
        for target in (
            "deploy-kafka",
            "deploy-stream-detect",
            "deploy-certstream-server",
            "smoke-spark",
        ):
            out = _make_n(target, profile, "NODE_PIN=on", "KAFKA_REPLICAS=3")
            for marker in ("coreRequest", "stream-exec", "profile/lite", "768Mi", "-Xms: 256m"):
                assert marker not in out, (profile, target, marker)
    assert "kubectl apply -f ingestion/k8s/certstream-server.yaml" in _make_n(
        "deploy-certstream-server", "PROFILE=demo", "NODE_PIN=on"
    )


def test_lite_kafka_broker_sed():
    pool = next(
        d
        for d in _render("deploy-kafka", *LITE, file="kafka-cluster.yaml")
        if d["kind"] == "KafkaNodePool"
    )
    s = pool["spec"]
    assert s["replicas"] == 3
    assert s["jvmOptions"] == {"-Xms": "256m", "-Xmx": "256m"}
    assert s["resources"]["requests"] == {"cpu": "200m", "memory": "768Mi"}
    assert s["resources"]["limits"]["memory"] == "768Mi"
    assert _cpu(s["resources"]["limits"]["cpu"]) <= 1000


def test_lite_stream_detect_driver_executor_and_pins():
    spec = _render("deploy-stream-detect", *LITE, file="stream-detect.yaml")[0]["spec"]
    d, e = spec["driver"], spec["executor"]
    assert d["memory"] == "512m" and d["coreRequest"] == "250m" and d["cores"] == 1
    assert d["nodeSelector"] == {"bigd.role/streaming": "true", "bigd.role/serving": "true"}
    assert "nodeSelector" not in spec
    # executor: giữ 2 core, 1g + 1536m như demo (từng OOMKilled), node stream-exec, một executor
    assert (e["cores"], e["coreLimit"], e["memory"], e["memoryOverhead"], e["instances"]) == (
        2, "2", "1g", "1536m", 1,
    )  # fmt: skip
    assert e["coreRequest"] == "500m"
    assert e["nodeSelector"] == {"bigd.role/streaming": "true", "bigd.role/stream-exec": "true"}
    assert "affinity" not in e


def test_stream_exec_pin_only_for_lite_with_node_pin():
    off = _render("deploy-stream-detect", "PROFILE=lite", file="stream-detect.yaml")[0]["spec"]
    assert "nodeSelector" not in off["executor"] and "nodeSelector" not in off["driver"]
    demo = _render(
        "deploy-stream-detect", "PROFILE=demo", "NODE_PIN=on", file="stream-detect.yaml"
    )[0]["spec"]
    assert demo["executor"]["nodeSelector"] == {"bigd.role/streaming": "true"}  # không stream-exec
    assert demo["driver"]["memory"] == "768m" and demo["executor"]["memory"] == "1g"


def test_lite_batch_sed_one_executor_512m_on_batch_node():
    path = "jobs/batch_silver/k8s/batch-silver.yaml"
    spec = _render("smoke-spark", "PROFILE=lite", "NODE_PIN=on", file="smoke-iceberg.yaml")[0][
        "spec"
    ]
    assert spec["nodeSelector"] == {"bigd.role/batch": "true"}
    assert spec["driver"]["memory"] == "512m" and spec["driver"]["coreRequest"] == "250m"
    assert spec["executor"]["memory"] == "512m" and spec["executor"]["instances"] == 1
    assert spec["executor"]["coreRequest"] == "500m" and "affinity" not in spec["executor"]
    script = " ".join(
        next(x for x in _make_n("smoke-spark", "PROFILE=lite").splitlines() if x.startswith("sed "))
        .split(" | kubectl")[0].split(" ")[:-1]
    )  # fmt: skip
    res = subprocess.run(
        ["bash", "-c", f"{script} {' '.join(PLACEHOLDERS)} {path}"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    job = yaml.safe_load(res.stdout)["spec"]
    assert (
        job["executor"]["memory"] == "512m" and job["executor"]["memoryOverhead"] == "1g"
    )  # overhead không đổi
    assert job["driver"]["memory"] == "512m"


def test_lite_bronze_maintenance_scheduled_indentation():
    out = _make_n("deploy-bronze-maintenance", "PROFILE=lite", "NODE_PIN=on")
    line = next(x for x in out.splitlines() if x.startswith("sed ")).split(" | kubectl")[0]
    res = subprocess.run(["bash", "-c", line], cwd=ROOT, check=True, capture_output=True, text=True)
    t = yaml.safe_load(res.stdout)["spec"]["template"]
    assert t["driver"]["coreRequest"] == "250m" and t["executor"]["coreRequest"] == "500m"


def test_lite_certstream_server_pinned_to_storage_node():
    docs = _render(
        "deploy-certstream-server", "PROFILE=lite", "NODE_PIN=on", file="certstream-server.yaml"
    )
    dep = next(d for d in docs if d["kind"] == "Deployment")
    spec = dep["spec"]["template"]["spec"]
    assert "nodeSelector" not in spec  # preferred, để pod chuyển node được khi VM lưu trữ chết
    pref = spec["affinity"]["nodeAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"]
    assert pref[0]["preference"]["matchExpressions"][0]["key"] == "bigd.role/storage"


def test_lite_helm_flags_overlay_demo_and_pin_operators():
    spark_op = _make_n("deploy-spark-operator", "PROFILE=lite")
    assert spark_op.index("profile/demo/spark-operator.yaml") < spark_op.index(
        "profile/lite/spark-operator.yaml"
    )
    assert "profile/lite/strimzi-operator.yaml" in _make_n("deploy-kafka", "PROFILE=lite")
    for target, name in (
        ("deploy-minio", "minio"),
        ("deploy-mongo", "mongodb"),
        ("deploy-redis", "redis"),
    ):
        out = _make_n(target, "PROFILE=lite")
        assert f"profile/demo/{name}.yaml" in out and f"profile/lite/{name}.yaml" in out, target
    assert "profile/lite" not in _make_n("deploy-minio", "PROFILE=demo")
    for name in ("spark-operator", "strimzi-operator"):
        assert yaml.safe_load((ROOT / f"deploy/profile/lite/{name}.yaml").read_text()) is not None
    so = yaml.safe_load((ROOT / "deploy/profile/lite/spark-operator.yaml").read_text())
    assert (
        so["controller"]["nodeSelector"]
        == so["webhook"]["nodeSelector"]
        == {"bigd.role/storage": "true"}
    )


def test_lite_request_cpu_fits_each_vm():
    vms = _per_vm()
    cpu = {vm: sum(p[0] for p in pods.values()) for vm, pods in vms.items()}
    # VM streaming + serving chỉ 2 CPU: chừa cho k3s agent, hệ điều hành và cao điểm
    assert cpu["VM2"] <= 1400, cpu  # thêm MinIO 100m; VM2 đo chỉ dùng khoảng 0,3 lõi
    assert cpu["VM1"] <= 2000 and cpu["VM3"] <= 2000, cpu


def test_lite_request_memory_fits_node_allocatable():
    vms = _per_vm()
    mem_request = {vm: sum(p[2] for p in pods.values()) for vm, pods in vms.items()}
    # allocatable khoảng RAM VM trừ 0,3 GiB: VM streaming + serving 4 GB, VM lưu trữ, batch 5 GB;
    # request vượt thì pod Pending
    # VM serving và VM batch khoảng 4,9 GB (allocatable chừa 100 MiB), VM lưu trữ 5 GB
    assert mem_request["VM2"] <= 4900 and mem_request["VM3"] <= 4900, mem_request
    assert mem_request["VM1"] <= 4900, mem_request
    for vm, pods in vms.items():
        for name, (cpu_r, cpu_l, mem_r, mem_l) in pods.items():
            assert cpu_r <= cpu_l and mem_r <= mem_l, (vm, name)


def test_lite_batch_on_vm3_pause_needed_only_with_three_executors():
    """Bố cục cũ (MinIO standalone, 3 executor, 2 ở VM batch) vượt allocatable khi chạy batch.
    Bố cục distributed (2 executor) có chỗ cho job smoke; job batch lớn hơn chưa tính (chưa đo)."""
    vm3 = _per_vm()["VM3"]
    spec = _render("smoke-spark", "PROFILE=lite", "NODE_PIN=on", file="smoke-iceberg.yaml")[0][
        "spec"
    ]
    batch = _spark_pod(spec["driver"])[2] + _spark_pod(spec["executor"])[2]
    executor = vm3["stream-detect executor"][2]
    old_running = vm3["broker"][2] + 2 * executor
    assert old_running + batch > 4900  # phải tạm dừng stream-detect
    assert vm3["broker"][2] + batch <= 4900
    assert sum(p[2] for p in vm3.values()) + batch <= 4900


def test_lite_broker_requests_equal_limits_memory():
    broker = _per_vm()["VM1"]["broker"]
    assert broker[2] == broker[3] == 768 and broker[0] == 200


def test_vm_profile_lite_make_variables_and_labels():
    full = _make_n("vm-deploy", *VM, "MODEL_TAR=/etc/hostname")
    assert "PROFILE=demo" in full and "SPARK_EXECUTORS=2 STREAM_EXECUTORS=2" in full
    lite = _make_n("vm-deploy", *VM, "VM_PROFILE=lite", "MODEL_TAR=/etc/hostname")
    line = next(x for x in lite.splitlines() if "deploy-core" in x)
    for part in (
        "PROFILE=lite",
        "STORAGE=local-path",
        "KAFKA_REPLICAS=3",
        "NODE_PIN=on",
        "SPARK_EXECUTORS=1",
        "STREAM_EXECUTORS=2",
        "MINIO_MODE=distributed",
        "MINIO_REPLICAS=3",
        "PULL_POLICY=IfNotPresent",
    ):
        assert part in line, part
    assert "airflow" not in lite.lower() and "monitoring" not in lite.lower()
    labels = {}
    for ln in _make_n("vm-label", *VM, "VM_PROFILE=lite").splitlines():
        if "kubectl label node" in ln:
            labels[ln.split("ssh ")[1].split(" ")[0]] = set(ln.split("--overwrite ")[1].split())
    assert labels["u3@h3"] == {
        f"bigd.role/{r}=true" for r in ("batch", "streaming", "stream-exec", "kafka", "minio")
    }
    assert labels["u2@h2"] == {
        f"bigd.role/{r}=true" for r in ("streaming", "serving", "stream-exec", "kafka", "minio")
    } | {"bigd.role/batch-"}
    assert labels["u1@h1"] == {
        "bigd.role/storage=true",
        "bigd.role/kafka=true",
        "bigd.role/minio=true",
    }
    # VM2 và VM3 mang stream-exec; chỉ VM3 mang batch
    assert sum("bigd.role/stream-exec=true" in v for v in labels.values()) == 2
    assert sum("bigd.role/batch=true" in v for v in labels.values()) == 1


def test_stream_pause_resume_targets_use_own_kubeconfig():
    kc = str(Path.home() / "bigd/kube/config-vm")
    pause = _make_n("vm-stream-pause", *VM)
    assert (
        f"KUBECONFIG={kc} kubectl delete sparkapplication stream-detect -n spark --ignore-not-found"
        in pause
    )
    resume = _make_n("vm-stream-resume", *VM, "VM_PROFILE=lite")
    assert (
        f"KUBECONFIG={kc}" in resume
        and "PROFILE=lite" in resume
        and "deploy-stream-detect" in resume
    )
    assert os.environ.get("HOME")


def test_lite_multi_executor_one_core_768m_heap_on_stream_exec_nodes():
    spec = _render("deploy-stream-detect", *LITE, "STREAM_EXECUTORS=3", file="stream-detect.yaml")[
        0
    ]["spec"]
    e = spec["executor"]
    assert (e["instances"], e["cores"], e["coreLimit"], e["coreRequest"]) == (3, 1, "1", "500m")
    assert (e["memory"], e["memoryOverhead"]) == ("768m", "1280m")
    assert e["nodeSelector"] == {"bigd.role/streaming": "true", "bigd.role/stream-exec": "true"}
    assert e["affinity"]["podAntiAffinity"]  # rải 2 VM (preferred)
    assert "nodeSelector" not in spec
    # demo và một executor không đổi heap 1g
    demo = _render(
        "deploy-stream-detect", "PROFILE=demo", "STREAM_EXECUTORS=2", file="stream-detect.yaml"
    )[0]
    assert demo["spec"]["executor"]["memory"] == "1g"


def test_ct_scored_topic_matches_pattern():
    docs = {
        d["metadata"]["name"]: d
        for d in yaml.safe_load_all((ROOT / "ingestion/kafka/topics.yaml").read_text())
    }
    spec = docs["ct.scored"]["spec"]
    assert spec["partitions"] == 6 and spec["replicas"] == 1
    assert spec["config"] == {"retention.ms": 24 * 3600 * 1000, "compression.type": "zstd"}
    kafka3 = _make_n("deploy-topics", "KAFKA_REPLICAS=3")
    assert "kafkatopic/ct.scored" in kafka3 and "replicas: 3" in kafka3


def _minio_helm(*variables: str) -> str:
    out = _make_n("deploy-minio", *variables)
    return next(x for x in out.splitlines() if "helm upgrade" in x or x.startswith("\t-f"))


def test_minio_standalone_is_default_and_unchanged():
    base = _make_n("deploy-minio", "STORAGE=local-path", "NODE_PIN=on")
    assert (
        _make_n("deploy-minio", "STORAGE=local-path", "NODE_PIN=on", "MINIO_MODE=standalone")
        == base
    )
    for marker in ("distributed", "replicas", "minio-distributed"):
        assert marker not in base
    assert "-f deploy/pin/minio.yaml" in base
    assert "distributed" not in _make_n("deploy-minio", "PROFILE=demo")
    assert "distributed" not in _make_n("vm-deploy", *VM, "MODEL_TAR=/etc/hostname")
    full = _make_n("vm-label", *VM)
    assert "minio" not in full


def test_minio_distributed_flags_and_replicas():
    out = _make_n(
        "deploy-minio",
        "STORAGE=local-path",
        "NODE_PIN=on",
        "MINIO_MODE=distributed",
        "PROFILE=lite",
    )
    assert "-f deploy/pin/minio-distributed.yaml" in out and "-f deploy/pin/minio.yaml" not in out
    assert out.index("profile/lite/minio.yaml") < out.index("deploy/minio/distributed.yaml")
    assert "--set replicas=3" in out
    two = _make_n(
        "deploy-minio", "STORAGE=local-path", "MINIO_MODE=distributed", "MINIO_REPLICAS=2"
    )
    assert (
        "--set replicas=2" in two and "minio-distributed" not in two
    )  # không ghim khi NODE_PIN=off
    bad = subprocess.run(
        ["make", "-n", "deploy-minio", "MINIO_MODE=distributed"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert bad.returncode != 0 and "STORAGE=local-path" in bad.stderr


def test_minio_distributed_values_drives_resources_and_anti_affinity():
    v = yaml.safe_load((ROOT / "deploy/minio/distributed.yaml").read_text())
    assert v["mode"] == "distributed" and v["drivesPerNode"] == 2
    assert v["persistence"]["storageClass"] == "local-path"
    r = v["resources"]
    assert _mem(r["requests"]["memory"]) == 256 and _mem(r["limits"]["memory"]) == 512
    pin = yaml.safe_load((ROOT / "deploy/pin/minio-distributed.yaml").read_text())
    assert pin["nodeSelector"] == {"bigd.role/minio": "true"}
    term = pin["affinity"]["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"][0]
    assert term["topologyKey"] == "kubernetes.io/hostname"
    assert term["labelSelector"]["matchLabels"] == {"app": "minio", "release": "minio"}
    # N pod x 2 ổ: 2 pod = 4 ổ, 3 pod = 6 ổ (erasure coding cần tối thiểu 4 ổ)
    assert 2 * v["drivesPerNode"] >= 4


def test_vm_minio_vms_limits_labels_and_replicas():
    out = _make_n(
        "vm-deploy", *VM, "VM_PROFILE=lite", "VM_MINIO_VMS=2 3", "MODEL_TAR=/etc/hostname"
    )
    assert "MINIO_REPLICAS=2" in out
    labels = _make_n("vm-label", *VM, "VM_PROFILE=lite", "VM_MINIO_VMS=2 3")
    lines = [x for x in labels.splitlines() if "kubectl label node" in x]
    assert "bigd.role/minio-" in lines[0] and "bigd.role/minio=true" not in lines[0]
    assert all("bigd.role/minio=true" in x for x in lines[1:])


def test_vm_lite_stream_executors_default_follows_minio_mode():
    dist = _make_n("vm-deploy", *VM, "VM_PROFILE=lite", "MODEL_TAR=/etc/hostname")
    assert "STREAM_EXECUTORS=2" in dist
    std = _make_n(
        "vm-deploy", *VM, "VM_PROFILE=lite", "VM_MINIO_MODE=standalone", "MODEL_TAR=/etc/hostname"
    )
    assert "STREAM_EXECUTORS=3" in std and "MINIO_MODE" not in std


def test_lite_minio_distributed_fits_vm_serving_and_batch():
    vms = _per_vm()
    for vm in ("VM1", "VM2", "VM3"):
        assert vms[vm]["minio"][2] == 256 and vms[vm]["minio"][3] == 512
    # VM3 (batch) trước đây 4864 MiB, sát trần 4900: thêm MinIO 256 MiB mà vẫn 2 executor thì vượt
    executor = vms["VM3"]["stream-detect executor"][2]
    assert 4864 + 256 > 4900
    assert sum(p[2] for p in vms["VM3"].values()) == 4864 + 256 - executor


# --- MONGO_MODE=replicaset (PSA): tách riêng ở cuối file để dễ gộp với thay đổi ngân sách khác ---
def test_lite_replicaset_psa_with_minio_distributed_fits_each_vm():
    """Lite mặc định có MinIO distributed; replica set: arbiter ở VM2, node dữ liệu ở VM1 và VM3."""
    vms = _per_vm()
    base = {vm: sum(p[2] for p in pods.values()) for vm, pods in vms.items()}
    cpu = {vm: sum(p[0] for p in pods.values()) for vm, pods in vms.items()}
    demo, lite = "deploy/profile/demo/", "deploy/profile/lite/"
    data = vms["VM2"]["mongodb"]  # 1 node ở VM2; secondary dùng cùng StatefulSet nên cùng resources
    assert data == _res(
        _values("deploy/mongodb/values.yaml", demo + "mongodb.yaml", lite + "mongodb.yaml")[
            "resources"
        ]
    )
    arb = _values("deploy/mongodb/replicaset.yaml")["replicaSet"]["arbiter"]["resources"]
    arbiter = (
        _cpu(arb["requests"]["cpu"]),
        _cpu(arb["limits"]["cpu"]),
        _mem(arb["requests"]["memory"]),
        _mem(arb["limits"]["memory"]),
    )
    assert data[3] == 768  # secondary cùng limit với primary
    assert arbiter[2] <= arbiter[3] <= 256
    # VM2 mất mongod 1 node, nhận arbiter; VM1 và VM3 mỗi VM một node dữ liệu
    rs = {
        "VM1": base["VM1"] + data[2],
        "VM2": base["VM2"] - data[2] + arbiter[2],
        "VM3": base["VM3"] + data[2],
    }
    assert rs == {"VM1": 3008, "VM2": 4480, "VM3": 3456}, rs
    assert all(v <= 4900 for v in rs.values()), rs
    # dù scheduler đặt khác (không ghim), mỗi VM vẫn vừa trần khi nhận một pod bất kỳ
    worst = {vm: base[vm] + max(data[2], arbiter[2]) for vm in ("VM1", "VM3")}
    assert all(v <= 4900 for v in worst.values()), worst
    assert base["VM2"] <= 4900  # đã gồm một mongod
    rs_cpu = {
        "VM1": cpu["VM1"] + data[0],
        "VM2": cpu["VM2"] - data[0] + arbiter[0],
        "VM3": cpu["VM3"] + data[0],
    }
    assert rs_cpu["VM2"] <= 1300 and rs_cpu["VM1"] <= 2000 and rs_cpu["VM3"] <= 2000, rs_cpu
