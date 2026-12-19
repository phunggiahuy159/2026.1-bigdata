"""PROFILE=demo: RAM phần luôn chạy nhỏ hơn mặc định, dưới ngân sách; mặc định không đổi."""

import re
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
DEMO = ROOT / "deploy/profile/demo"
# Ngân sách theo giới hạn (MiB): nền tảng luôn chạy, và thêm hai job streaming (cả overhead).
PLATFORM_BUDGET_MIB = 5 * 1024
# Nền tảng + stream-detect (speed layer); bronze chỉ bật khi trình diễn. Mỗi trần nới thêm 256 MiB
# vì limit MongoDB 512 -> 768Mi (probe mongosh làm 512Mi bị OOMKilled trên cụm 3 VM).
ALWAYS_ON_BUDGET_MIB = 8 * 1024 + 256
WITH_BRONZE_BUDGET_MIB = 11 * 1024 + 256


def _mib(text) -> float:
    match = re.fullmatch(r"(\d+(?:\.\d+)?)(Ki|Mi|Gi|m|g)", str(text))
    assert match, text
    value, unit = float(match[1]), match[2]
    return value * {"Ki": 1 / 1024, "Mi": 1, "Gi": 1024, "m": 1, "g": 1024}[unit]


def _merge(base, over):
    out = dict(base)
    for key, value in over.items():
        out[key] = (
            _merge(out[key], value)
            if isinstance(value, dict) and isinstance(out.get(key), dict)
            else value
        )
    return out


def _values(path: str, profile: str):
    base = yaml.safe_load((ROOT / "deploy" / path / "values.yaml").read_text())
    if profile == "demo":
        base = _merge(base, yaml.safe_load((DEMO / f"{Path(path).name}.yaml").read_text()))
    return base


def _render(target: str, profile: str, file_filter: str) -> list:
    out = subprocess.run(
        ["make", "-n", f"PROFILE={profile}", target],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    docs = []
    for line in out.splitlines():
        if line.startswith("sed ") and file_filter in line and "| kubectl apply" in line:
            script = line.split(" | kubectl apply")[0]
            res = subprocess.run(
                ["bash", "-c", script], cwd=ROOT, check=True, capture_output=True, text=True
            )
            docs += [d for d in yaml.safe_load_all(res.stdout) if d]
    return docs


def _limit(resources) -> float:
    return _mib(resources["limits"]["memory"])


def _spark_total(app: dict) -> float:
    spec = app["spec"]
    return sum(
        _mib(spec[r]["memory"]) + _mib(spec[r]["memoryOverhead"]) for r in ("driver", "executor")
    )


def _platform_mib(profile: str) -> dict:
    kafka = {d["kind"]: d for d in _render("deploy-kafka", profile, "kafka-cluster")}
    kspec = kafka["Kafka"]["spec"]
    catalog = _values("iceberg-catalog", profile)
    operator = _values("spark-operator", profile)
    parts = {
        "strimzi": _limit(
            yaml.safe_load((ROOT / "deploy/kafka/strimzi-operator-values.yaml").read_text())[
                "resources"
            ]
        ),
        "kafka": _limit(kafka["KafkaNodePool"]["spec"]["resources"]),
        "kafka-exporter": _limit(kspec["kafkaExporter"]["resources"]),
        "topic-operator": _limit(kspec["entityOperator"]["topicOperator"]["resources"]),
        "minio": _limit(_values("minio", profile)["resources"]),
        "lakekeeper": _limit(catalog["catalog"]["resources"]),
        "catalog-postgres": _limit(catalog["postgresql"]["resources"]),
        "mongodb": _limit(_values("mongodb", profile)["resources"]),
        "redis": _limit(_values("redis", profile)["resources"]),
        "spark-controller": _limit(operator["controller"]["resources"]),
        "spark-webhook": _limit(operator["webhook"]["resources"]),
    }
    return parts


def _streaming_mib(profile: str) -> float:
    detect = _render("deploy-stream-detect", profile, "stream-detect")[0]
    bronze = yaml.safe_load((ROOT / "jobs/stream_bronze/k8s/stream-bronze.yaml").read_text())
    return _spark_total(detect) + _spark_total(bronze)


def test_default_profile_is_unchanged():
    kafka = {d["kind"]: d for d in _render("deploy-kafka", "default", "kafka-cluster")}
    committed = {
        d["kind"]: d
        for d in yaml.safe_load_all((ROOT / "deploy/kafka/kafka-cluster.yaml").read_text())
        if d
    }
    assert kafka["KafkaNodePool"] == committed["KafkaNodePool"]
    detect = yaml.safe_load((ROOT / "deploy/spark/stream-detect.yaml").read_text())
    rendered = _render("deploy-stream-detect", "default", "stream-detect")[0]
    assert rendered["spec"]["driver"] == detect["spec"]["driver"]
    assert rendered["spec"]["executor"] == detect["spec"]["executor"]
    makefile = subprocess.run(
        ["make", "-n", "deploy-minio", "deploy-mongo", "deploy-redis", "deploy-catalog", "deploy-spark-operator"],  # noqa: E501
        cwd=ROOT, check=True, capture_output=True, text=True,
    ).stdout  # fmt: skip
    assert "deploy/profile" not in makefile


def test_demo_platform_memory_under_budget_and_smaller_than_default():
    demo, default = _platform_mib("demo"), _platform_mib("default")
    assert sum(demo.values()) <= PLATFORM_BUDGET_MIB, demo
    assert sum(demo.values()) < sum(default.values())
    for name in ("kafka", "minio", "mongodb", "spark-controller"):
        assert demo[name] < default[name], name
    assert demo["kafka"] == 1024 and demo["minio"] == 512 and demo["mongodb"] == 768
    assert demo["spark-controller"] == 512


def test_demo_kafka_heap_and_mongo_cache():
    pool = {d["kind"]: d for d in _render("deploy-kafka", "demo", "kafka-cluster")}["KafkaNodePool"]
    assert pool["spec"]["jvmOptions"] == {"-Xms": "512m", "-Xmx": "512m"}
    assert pool["spec"]["resources"]["requests"]["memory"] == "1Gi"
    assert "cacheSizeGB: 0.25" in _values("mongodb", "demo")["customConfig"]
    assert "maxmemory 128mb" in _values("redis", "demo")["redisConfig"]


def test_demo_always_on_platform_plus_stream_detect_fits_8_gib():
    detect = _render("deploy-stream-detect", "demo", "stream-detect")[0]
    assert sum(_platform_mib("demo").values()) + _spark_total(detect) <= ALWAYS_ON_BUDGET_MIB


def test_demo_streaming_jobs_fit_budget_and_keep_known_floors():
    demo, default = _streaming_mib("demo"), _streaming_mib("default")
    assert demo <= default + 512  # executor stream-detect demo 1g + 1536m (2 core) so với 1g + 1g
    assert sum(_platform_mib("demo").values()) + demo <= WITH_BRONZE_BUDGET_MIB
    # stream-bronze: executor 1536m + 512m là mức sau OOMKilled, profile demo không giảm
    bronze = yaml.safe_load((ROOT / "jobs/stream_bronze/k8s/stream-bronze.yaml").read_text())
    assert bronze["spec"]["executor"]["memory"] == "1536m"
    detect_executor = _render("deploy-stream-detect", "demo", "stream-detect")[0]["spec"][
        "executor"
    ]
    assert detect_executor["memory"] == "1g" and detect_executor["memoryOverhead"] == "1536m"


def test_demo_sed_rewrites_batch_job_heap_but_not_overhead(tmp_path):
    sample = ROOT / "jobs/batch_silver/k8s/batch-silver.yaml"
    out = subprocess.run(
        ["make", "-n", "PROFILE=demo", "smoke-spark"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    script = next(line for line in out.splitlines() if line.startswith("sed ")).split(
        " deploy/spark"
    )[0]
    rendered = yaml.safe_load(
        subprocess.run(
            ["bash", "-c", f"{script} {sample}"],
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    )
    original = yaml.safe_load(sample.read_text())
    assert (
        rendered["spec"]["driver"]["memory"] == "768m"
        and rendered["spec"]["executor"]["memory"] == "768m"
    )
    assert (
        rendered["spec"]["executor"]["memoryOverhead"]
        == original["spec"]["executor"]["memoryOverhead"]
    )


def _env(container: dict) -> dict:
    return {e["name"]: e["value"] for e in container["env"]}


def test_demo_enables_prefilter_default_keeps_it_off():
    default = _render("deploy-stream-detect", "default", "stream-detect")[0]
    demo = _render("deploy-stream-detect", "demo", "stream-detect")[0]
    assert _env(default["spec"]["driver"])["PREFILTER"] == "0"
    assert _env(demo["spec"]["driver"])["PREFILTER"] == "1"
    # ngoài PREFILTER và TRIGGER_SECONDS, env của driver giống nhau
    skip = ("PREFILTER", "TRIGGER_SECONDS")
    rest = {k: v for k, v in _env(demo["spec"]["driver"]).items() if k not in skip}
    assert rest == {k: v for k, v in _env(default["spec"]["driver"]).items() if k not in skip}


def _airflow_env(profile: str, *extra: str) -> dict:
    out = subprocess.run(
        ["make", "-n", f"PROFILE={profile}", *extra, "deploy-airflow"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    line = next(x for x in out.splitlines() if x.startswith("sed ") and "airflow.yaml" in x)
    res = subprocess.run(
        ["bash", "-c", line.split(" | kubectl apply")[0]],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    deployment = next(d for d in yaml.safe_load_all(res.stdout) if d and d["kind"] == "Deployment")
    return _env(deployment["spec"]["template"]["spec"]["containers"][0])


def test_airflow_demo_passes_spark_profile_and_min_available():
    default = _airflow_env("default")
    assert default["SPARK_PROFILE"] == "default" and default["MIN_AVAILABLE_MB"] == "8192"
    demo = _airflow_env("demo")
    assert demo["SPARK_PROFILE"] == "demo" and demo["MIN_AVAILABLE_MB"] == "2048"
    assert _airflow_env("demo", "DEMO_MIN_AVAILABLE_MB=3000")["MIN_AVAILABLE_MB"] == "3000"
    assert {k: v for k, v in demo.items() if k not in ("SPARK_PROFILE", "MIN_AVAILABLE_MB")} == {
        k: v for k, v in default.items() if k not in ("SPARK_PROFILE", "MIN_AVAILABLE_MB")
    }


def test_demo_detect_trigger_30s_and_two_core_executor():
    default = _render("deploy-stream-detect", "default", "stream-detect")[0]["spec"]
    demo = _render("deploy-stream-detect", "demo", "stream-detect")[0]["spec"]
    assert _env(default["driver"])["TRIGGER_SECONDS"] == "10"
    assert default["executor"]["cores"] == 1 and default["executor"]["coreLimit"] == "1"
    assert _env(demo["driver"])["TRIGGER_SECONDS"] == "30"
    assert demo["executor"]["cores"] == 2 and demo["executor"]["coreLimit"] == "2"
    assert demo["executor"]["memory"] == "1g" and demo["executor"]["memoryOverhead"] == "1536m"
    assert (
        demo["driver"]["cores"] == 1
        and demo["driver"]["coreLimit"] == default["driver"]["coreLimit"]
    )
