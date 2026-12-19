"""DAG scamradar_daily: kiểm cấu trúc spec/tham số mà không cần Airflow (stub airflow.sdk)."""

import importlib.util
import sys
import types
from pathlib import Path

DAG_FILE = Path(__file__).parents[2] / "orchestration" / "dags" / "scamradar_daily.py"


def load():
    sdk = types.ModuleType("airflow.sdk")
    sdk.dag = lambda **kw: lambda f: lambda: None
    sdk.task = lambda **kw: lambda f: f
    sdk.get_current_context = lambda: {}
    sys.modules.setdefault("airflow", types.ModuleType("airflow"))
    sys.modules["airflow.sdk"] = sdk
    spec = importlib.util.spec_from_file_location("scamradar_daily", DAG_FILE)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_steps_order_and_arguments():
    m = load()
    assert [s[0] for s in m.STEPS] == [
        "silver", "features", "gold", "graph", "score", "campaigns", "timeseries",
    ]  # fmt: skip
    p = {"day": "2026-12-12", "hours": "6.0-6.1", "model": "s3a://m/x"}
    args = {s[0]: s[3](p) for s in m.STEPS}
    assert args["silver"] == ["--start", "2026-12-12", "--end", "2026-12-12", "--hours", "6.0-6.1"]
    assert args["graph"] == ["--run-date", "2026-12-12"]
    assert args["score"][:3] == ["score", "--day", "2026-12-12"]


def test_spec_small_ram_and_one_executor():
    m = load()
    body = m.spec("x", "batch_graph", [], "img", "384m", True)["spec"]
    assert body["driver"]["memory"] == "1g" and body["executor"]["memory"] == "1g"
    assert body["executor"]["instances"] == 1
    assert body["mainApplicationFile"] == "local:///opt/app/jobs/batch_graph/job.py"
    assert m.main_file("batch_features/gold_job.py").endswith("batch_features/gold_job.py")
    assert body["sparkConf"]["spark.sql.session.timeZone"] == "UTC"


def test_image_and_pull_policy_from_env(monkeypatch):
    monkeypatch.setenv("SPARK_IMAGE", "reg.local:5000/bigd/spark:3.5.9-2")
    monkeypatch.setenv("SPARK_PULL_POLICY", "IfNotPresent")
    m = load()
    body = m.spec("x", "batch_graph", [], m.DEFAULT_IMAGE, "384m", False)["spec"]
    assert body["image"] == "reg.local:5000/bigd/spark:3.5.9-2"
    assert body["imagePullPolicy"] == "IfNotPresent"


def test_defaults_without_env(monkeypatch):
    monkeypatch.delenv("SPARK_IMAGE", raising=False)
    monkeypatch.delenv("SPARK_PULL_POLICY", raising=False)
    m = load()
    assert m.DEFAULT_IMAGE == "bigd/spark:3.5.9-2" and m.PULL_POLICY == "Never"


def _drv_exec(m):
    body = m.spec("x", "batch_graph", [], "img", "384m", False)["spec"]
    return body["driver"], body["executor"]


def test_default_profile_keeps_1g(monkeypatch):
    monkeypatch.delenv("SPARK_PROFILE", raising=False)
    drv, exe = _drv_exec(load())
    assert drv["memory"] == "1g" and exe["memory"] == "1g"


def test_demo_profile_smaller_heap_same_overhead(monkeypatch):
    monkeypatch.setenv("SPARK_PROFILE", "demo")
    drv, exe = _drv_exec(load())
    assert drv["memory"] == "768m" and exe["memory"] == "768m"
    assert exe["memoryOverhead"] == "1g"  # 512m từng bị OOMKilled: không giảm
    assert drv["memoryOverhead"] == "384m" and exe["instances"] == 1


def test_unknown_profile_fails(monkeypatch):
    import pytest

    monkeypatch.setenv("SPARK_PROFILE", "tiny")
    with pytest.raises(KeyError):
        load()


def test_min_available_from_env(monkeypatch):
    monkeypatch.delenv("MIN_AVAILABLE_MB", raising=False)
    assert load().MIN_AVAILABLE_MB == 8192
    monkeypatch.setenv("MIN_AVAILABLE_MB", "4096")
    assert load().MIN_AVAILABLE_MB == 4096


def test_node_pin_off_has_no_node_selector(monkeypatch):
    monkeypatch.delenv("SPARK_NODE_PIN", raising=False)
    body = load().spec("x", "batch_graph", [], "img", "384m", False)["spec"]
    assert "nodeSelector" not in body


def test_node_pin_on_selects_batch_node(monkeypatch):
    monkeypatch.setenv("SPARK_NODE_PIN", "on")
    body = load().spec("x", "batch_graph", [], "img", "384m", False)["spec"]
    assert body["nodeSelector"] == {"bigd.role/batch": "true"}


def _executor(monkeypatch, n, profile="default"):
    monkeypatch.setenv("SPARK_EXECUTORS", n)
    monkeypatch.setenv("SPARK_PROFILE", profile)
    return load().spec("x", "batch_graph", [], "img", "768m", False)["spec"]["executor"]


def test_one_executor_changes_nothing(monkeypatch):
    for profile, heap in (("default", "1g"), ("demo", "768m")):
        exe = _executor(monkeypatch, "1", profile)
        assert exe["instances"] == 1 and exe["memory"] == heap and "affinity" not in exe


def test_two_executors_spread_with_preferred_anti_affinity(monkeypatch):
    exe = _executor(monkeypatch, "2")
    assert exe["instances"] == 2 and exe["memory"] == "1g"
    term = exe["affinity"]["podAntiAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"]
    assert len(term) == 1 and term[0]["weight"] == 100
    pod_term = term[0]["podAffinityTerm"]
    assert pod_term["topologyKey"] == "kubernetes.io/hostname"
    assert pod_term["labelSelector"] == {"matchLabels": {"spark-role": "executor"}}
    assert (
        "requiredDuringSchedulingIgnoredDuringExecution" not in exe["affinity"]["podAntiAffinity"]
    )


def test_demo_two_executors_total_ram_within_4_5_gib(monkeypatch):
    monkeypatch.setenv("SPARK_EXECUTORS", "2")
    monkeypatch.setenv("SPARK_PROFILE", "demo")
    m = load()

    def mib(text):
        return int(text[:-1]) * (1024 if text.endswith("g") else 1)

    worst = 0
    for _, _, _, drv_oh, _ in [(s[0], s[1], s[2], s[4], s[5]) for s in m.STEPS]:
        body = m.spec("x", "m", [], "img", drv_oh, False)["spec"]
        drv, exe = body["driver"], body["executor"]
        total = mib(drv["memory"]) + mib(drv["memoryOverhead"])
        total += exe["instances"] * (mib(exe["memory"]) + mib(exe["memoryOverhead"]))
        worst = max(worst, total)
        assert mib(exe["memoryOverhead"]) >= 1024  # 512m từng bị OOMKilled
    assert worst <= 4.5 * 1024


def test_executors_must_be_positive(monkeypatch):
    import pytest

    monkeypatch.setenv("SPARK_EXECUTORS", "0")
    with pytest.raises(ValueError):
        load()
