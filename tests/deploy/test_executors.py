"""SPARK_EXECUTORS, STREAM_EXECUTORS: mặc định 1 như cũ, N>1 đổi đúng khối executor và rải node."""

import copy
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
MANIFESTS = sorted(
    [*ROOT.glob("jobs/*/k8s/*.yaml"), ROOT / "deploy/spark/smoke-iceberg.yaml"]
    + [ROOT / "deploy/spark/stream-detect.yaml"]
)
PLACEHOLDERS = ["-e", "s/@NAME@/x/", "-e", "s/@ARGS@/[]/", "-e", "s/@DAY@/2026-01-01/g"]
ANTI = {
    "podAntiAffinity": {
        "preferredDuringSchedulingIgnoredDuringExecution": [
            {
                "weight": 100,
                "podAffinityTerm": {
                    "topologyKey": "kubernetes.io/hostname",
                    "labelSelector": {"matchLabels": {"spark-role": "executor"}},
                },
            }
        ]
    }
}


def _make_n(target: str, *variables: str) -> str:
    return subprocess.run(
        ["make", "-n", *variables, target], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout


def _sed_script(target: str, *variables: str) -> str:
    out = _make_n(target, *variables)
    line = next(x for x in out.splitlines() if x.startswith("sed ") and "| kubectl apply" in x)
    return line.split(" | kubectl apply")[0].rsplit(" ", 1)[0]  # bỏ đường dẫn file ở cuối


def _apply(script: str, path: Path) -> dict:
    cmd = f"{script} {' '.join(repr(a) for a in PLACEHOLDERS)} {path}"
    res = subprocess.run(["bash", "-c", cmd], cwd=ROOT, check=True, capture_output=True, text=True)
    return yaml.safe_load(res.stdout)


def _spec(doc: dict) -> dict:
    """SparkApplication: spec; ScheduledSparkApplication: spec.template."""
    return doc["spec"]["template"] if doc["kind"] == "ScheduledSparkApplication" else doc["spec"]


@pytest.mark.parametrize("path", MANIFESTS, ids=lambda p: str(p.relative_to(ROOT)))
def test_default_leaves_executor_block_unchanged(path):
    plain = _apply("sed -e ''", path)
    rendered = _apply(_sed_script("smoke-spark"), path)
    assert _spec(rendered)["executor"]["instances"] == _spec(plain)["executor"]["instances"] == 1
    assert "affinity" not in _spec(rendered)["executor"]


@pytest.mark.parametrize("path", MANIFESTS, ids=lambda p: str(p.relative_to(ROOT)))
def test_two_executors_change_only_instances_and_affinity(path):
    base = _apply(_sed_script("smoke-spark"), path)
    multi = _apply(_sed_script("smoke-spark", "SPARK_EXECUTORS=2"), path)
    executor = _spec(multi)["executor"]
    assert executor["instances"] == 2 and executor["affinity"] == ANTI
    expected = copy.deepcopy(base)
    _spec(expected)["executor"]["instances"] = 2
    _spec(expected)["executor"]["affinity"] = ANTI
    assert multi == expected


def test_demo_with_many_executors_uses_512m_heap_and_keeps_overhead():
    path = ROOT / "jobs/batch_silver/k8s/batch-silver.yaml"
    one = _spec(_apply(_sed_script("smoke-spark", "PROFILE=demo"), path))["executor"]
    two = _spec(_apply(_sed_script("smoke-spark", "PROFILE=demo", "SPARK_EXECUTORS=2"), path))
    assert one["memory"] == "768m"
    assert two["executor"]["memory"] == "512m"
    assert two["executor"]["memoryOverhead"] == one["memoryOverhead"]
    assert two["driver"]["memory"] == "768m"
    default2 = _spec(_apply(_sed_script("smoke-spark", "SPARK_EXECUTORS=2"), path))["executor"]
    assert default2["memory"] == "1g"


def test_stream_targets_use_stream_executors_only():
    detect = ROOT / "deploy/spark/stream-detect.yaml"
    bronze = ROOT / "jobs/stream_bronze/k8s/stream-bronze.yaml"
    for target, path in (("deploy-stream-detect", detect), ("deploy-stream-bronze", bronze)):
        ignored = _spec(_apply(_sed_script(target, "SPARK_EXECUTORS=3"), path))["executor"]
        assert ignored["instances"] == 1 and "affinity" not in ignored, target
        used = _spec(_apply(_sed_script(target, "STREAM_EXECUTORS=2"), path))["executor"]
        assert used["instances"] == 2 and used["affinity"] == ANTI, target
    # STREAM_EXECUTORS không đổi job batch; heap demo của stream-detect không bị hạ xuống 512m
    batch = ROOT / "jobs/batch_silver/k8s/batch-silver.yaml"
    assert (
        _spec(_apply(_sed_script("smoke-spark", "STREAM_EXECUTORS=2"), batch))["executor"][
            "instances"
        ]
        == 1
    )
    demo = _spec(
        _apply(_sed_script("deploy-stream-detect", "PROFILE=demo", "STREAM_EXECUTORS=2"), detect)
    )["executor"]
    assert demo["memory"] == "1g" and demo["instances"] == 2


def test_bronze_maintenance_scheduled_application_indentation():
    path = ROOT / "jobs/stream_bronze/k8s/bronze-maintenance.yaml"
    doc = _apply(_sed_script("deploy-bronze-maintenance", "SPARK_EXECUTORS=2"), path)
    assert doc["kind"] == "ScheduledSparkApplication"
    executor = doc["spec"]["template"]["executor"]
    assert executor["instances"] == 2 and executor["affinity"] == ANTI
    assert "affinity" not in doc["spec"]["template"]["driver"]
    assert "executor" not in doc["spec"]


def _airflow_env(*variables: str) -> dict:
    script = _sed_script("deploy-airflow", *variables)
    res = subprocess.run(
        ["bash", "-c", f"{script} deploy/airflow/airflow.yaml"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    deployment = next(d for d in yaml.safe_load_all(res.stdout) if d and d["kind"] == "Deployment")
    env = deployment["spec"]["template"]["spec"]["containers"][0]["env"]
    return {e["name"]: e["value"] for e in env}


def test_airflow_receives_spark_executors():
    assert _airflow_env()["SPARK_EXECUTORS"] == "1"
    assert _airflow_env("SPARK_EXECUTORS=2")["SPARK_EXECUTORS"] == "2"
    assert _airflow_env("STREAM_EXECUTORS=2")["SPARK_EXECUTORS"] == "1"


def _detect_executor(*variables: str) -> dict:
    path = ROOT / "deploy/spark/stream-detect.yaml"
    return _spec(_apply(_sed_script("deploy-stream-detect", *variables), path))["executor"]


def test_detect_demo_one_executor_unchanged_two_executors_one_core_each():
    one = _detect_executor("PROFILE=demo")
    assert (one["instances"], one["cores"], one["coreLimit"]) == (1, 2, "2")
    assert (one["memory"], one["memoryOverhead"]) == (
        "1g",
        "1536m",
    )  # như trước khi có STREAM_EXECUTORS
    two = _detect_executor("PROFILE=demo", "STREAM_EXECUTORS=2")
    assert two["instances"] == 2 and two["affinity"] == ANTI
    assert (two["cores"], two["coreLimit"]) == (1, "1")  # tổng 2 core như cũ
    assert (two["memory"], two["memoryOverhead"]) == ("1g", "1280m")


def test_detect_default_profile_ignores_multi_executor_memory_rules():
    two = _detect_executor("STREAM_EXECUTORS=2")
    assert (two["cores"], two["memory"], two["memoryOverhead"]) == (1, "1g", "1g")


def test_stream_driver_pinned_to_serving_node_only_when_node_pin_on():
    detect = ROOT / "deploy/spark/stream-detect.yaml"
    bronze = ROOT / "jobs/stream_bronze/k8s/stream-bronze.yaml"
    for target, path in (("deploy-stream-detect", detect), ("deploy-stream-bronze", bronze)):
        off = _spec(_apply(_sed_script(target), path))
        assert "nodeSelector" not in off["driver"], target
        assert "nodeSelector" not in off["executor"], target
        on = _spec(_apply(_sed_script(target, "NODE_PIN=on", "STREAM_EXECUTORS=2"), path))
        assert on["driver"]["nodeSelector"] == {
            "bigd.role/streaming": "true",
            "bigd.role/serving": "true",
        }, target
        assert "nodeSelector" not in on, target  # không trộn spec.nodeSelector với driver/executor
        assert on["executor"]["nodeSelector"] == {"bigd.role/streaming": "true"}, target
    # job batch không bị ghim driver theo serving
    batch = ROOT / "jobs/batch_silver/k8s/batch-silver.yaml"
    assert (
        "nodeSelector"
        not in _spec(_apply(_sed_script("smoke-spark", "NODE_PIN=on"), batch))["driver"]
    )


def _all_deploy_renders():
    """Mọi (target, biến, manifest) có sed ghim, chạy sed trên manifest thật."""
    combos = [
        ("smoke-spark", "deploy/spark/smoke-iceberg.yaml"),
        ("deploy-stream-detect", "deploy/spark/stream-detect.yaml"),
        ("deploy-stream-bronze", "jobs/stream_bronze/k8s/stream-bronze.yaml"),
        ("deploy-bronze-maintenance", "jobs/stream_bronze/k8s/bronze-maintenance.yaml"),
    ]
    variable_sets = [
        [],
        ["NODE_PIN=on"],
        ["NODE_PIN=on", "PROFILE=demo"],
        ["NODE_PIN=on", "PROFILE=lite"],
        ["NODE_PIN=on", "PROFILE=lite", "SPARK_EXECUTORS=2", "STREAM_EXECUTORS=2"],
    ]
    for target, file in combos:
        for variables in variable_sets:
            out = _make_n(target, *variables)
            line = next(x for x in out.splitlines() if x.startswith("sed ") and file in x)
            script = line.split(" | kubectl apply")[0]
            script = script.rsplit(" ", 1)[0] + " " + " ".join(PLACEHOLDERS) + " " + file
            res = subprocess.run(
                ["bash", "-c", script], cwd=ROOT, check=True, capture_output=True, text=True
            )
            yield target, variables, [d for d in yaml.safe_load_all(res.stdout) if d]


def test_no_manifest_mixes_spec_and_driver_executor_node_selector():
    """Webhook Spark Operator 2.5.2 từ chối nodeSelector ở cả spec lẫn driver/executor."""
    seen = 0
    for target, variables, docs in _all_deploy_renders():
        for doc in docs:
            spec = _spec(doc)
            if "nodeSelector" in spec:
                pods = [k for k in ("driver", "executor") if "nodeSelector" in spec[k]]
                assert not pods, (target, variables, pods)
            seen += 1
    assert seen >= 20


def test_dag_does_not_mix_node_selectors():
    text = (ROOT / "orchestration/dags/scamradar_daily.py").read_text()
    assert text.count('["nodeSelector"]') == 1 and '["spec"]["nodeSelector"]' in text
    assert '["driver"]["nodeSelector"]' not in text and '["executor"]["nodeSelector"]' not in text


def test_detect_enables_totals_in_every_profile():
    path = ROOT / "deploy/spark/stream-detect.yaml"
    for variables in (
        (),
        ("PROFILE=demo",),
        ("PROFILE=lite",),
        ("PROFILE=demo", "STREAM_EXECUTORS=2"),
    ):
        spec = _spec(_apply(_sed_script("deploy-stream-detect", *variables), path))
        env = {e["name"]: e["value"] for e in spec["driver"]["env"]}
        assert env["ENABLE_TOTALS"] == "1", variables
