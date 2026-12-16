"""PROFILE=demo: RAM phần luôn chạy nhỏ hơn mặc định, dưới ngân sách; mặc định không đổi."""

import re
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
DEMO = ROOT / "deploy/profile/demo"
# Ngân sách theo giới hạn (MiB): nền tảng luôn chạy, và thêm hai job streaming (cả overhead).
PLATFORM_BUDGET_MIB = 5 * 1024
ALWAYS_ON_BUDGET_MIB = 8 * 1024  # nền tảng + stream-bronze; stream-detect chỉ bật khi trình diễn
WITH_DETECT_BUDGET_MIB = 10 * 1024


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
    assert demo["kafka"] == 1024 and demo["minio"] == 512 and demo["mongodb"] == 512
    assert demo["spark-controller"] == 512


def test_demo_kafka_heap_and_mongo_cache():
    pool = {d["kind"]: d for d in _render("deploy-kafka", "demo", "kafka-cluster")}["KafkaNodePool"]
    assert pool["spec"]["jvmOptions"] == {"-Xms": "512m", "-Xmx": "512m"}
    assert pool["spec"]["resources"]["requests"]["memory"] == "1Gi"
    assert "cacheSizeGB: 0.25" in _values("mongodb", "demo")["customConfig"]
    assert "maxmemory 128mb" in _values("redis", "demo")["redisConfig"]


def test_demo_always_on_fits_8_gib_without_stream_detect():
    bronze = yaml.safe_load((ROOT / "jobs/stream_bronze/k8s/stream-bronze.yaml").read_text())
    assert sum(_platform_mib("demo").values()) + _spark_total(bronze) <= ALWAYS_ON_BUDGET_MIB


def test_demo_streaming_jobs_fit_budget_and_keep_known_floors():
    demo, default = _streaming_mib("demo"), _streaming_mib("default")
    assert demo < default
    assert sum(_platform_mib("demo").values()) + demo <= WITH_DETECT_BUDGET_MIB
    # stream-bronze: executor 1536m + 512m là mức sau OOMKilled, profile demo không giảm
    bronze = yaml.safe_load((ROOT / "jobs/stream_bronze/k8s/stream-bronze.yaml").read_text())
    assert bronze["spec"]["executor"]["memory"] == "1536m"
    detect_executor = _render("deploy-stream-detect", "demo", "stream-detect")[0]["spec"][
        "executor"
    ]
    assert detect_executor["memory"] == "768m" and detect_executor["memoryOverhead"] == "768m"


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
