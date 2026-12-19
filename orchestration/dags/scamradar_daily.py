"""DAG batch hằng ngày: silver -> features -> gold -> chiến dịch (GraphFrames) -> chấm điểm ML
-> đồng bộ chiến dịch lên MongoDB -> time series.

DAG chỉ tạo SparkApplication (cùng cách với smoke_spark_application) và chờ kết quả; mọi logic biến
đổi nằm trong jobs/. Các bước chạy tuần tự (RAM nhỏ), mỗi bước xoá SparkApplication khi xong và
kiểm tra RAM trống của node trước khi chạy: dưới MIN_AVAILABLE_MB thì dừng cả chuỗi.

Lịch 01:00 UTC = 08:00 Việt Nam, xử lý ngày dữ liệu `ds` = ngày UTC liền trước
(collector tắt ban đêm).
Tham số khi trigger bằng tay (`airflow dags trigger scamradar_daily --conf '{...}'`):
  day    YYYY-MM-DD   ngày xử lý, mặc định `ds`
  hours  H0-H1        chỉ chạy lát giờ này của ngày (UTC) ở bước silver, ví dụ "6.0-6.1"
  image  tag image Spark (mặc định bigd/spark:3.5.9-2)
  model  đường dẫn mô hình (mặc định s3a://models/domain_clf/v1); rỗng thì bỏ bước score
  steps  danh sách bước, ví dụ "silver,features" để chạy một phần
Biến môi trường của pod Airflow: SPARK_IMAGE, SPARK_PULL_POLICY, SPARK_PROFILE (default|demo),
MIN_AVAILABLE_MB (mặc định 8192), SPARK_NODE_PIN (on|off, mặc định off),
SPARK_EXECUTORS (số executor mỗi job, mặc định 1).
"""

import os
import time
from datetime import datetime

from airflow.sdk import dag, get_current_context, task

NAMESPACE = "spark"
GROUP, VERSION, PLURAL = "sparkoperator.k8s.io", "v1beta2", "sparkapplications"
DEFAULT_IMAGE = os.environ.get("SPARK_IMAGE", "bigd/spark:3.5.9-2")
PULL_POLICY = os.environ.get("SPARK_PULL_POLICY", "Never")
DEFAULT_MODEL = "s3a://models/domain_clf/v1"
# Tên SparkApplication có tiền tố daily- để không xoá nhầm app cùng tên của người khác.
MIN_AVAILABLE_MB = int(os.environ.get("MIN_AVAILABLE_MB", "8192"))
# SPARK_PROFILE=demo khớp PROFILE=demo của Makefile (P1): heap driver và executor 768m, overhead giữ
# nguyên (overhead executor 512m từng bị OOMKilled nên không giảm; xem docs/benchmarks/batch.md).
SPARK_PROFILE = os.environ.get("SPARK_PROFILE", "default")
# SPARK_NODE_PIN=on: ghim driver và executor vào node có nhãn bigd.role/batch=true
# (cùng ý với NODE_PIN=on của Makefile).
NODE_PIN = os.environ.get("SPARK_NODE_PIN", "off") == "on"
HEAP = {"default": "1g", "demo": "768m"}[SPARK_PROFILE]  # profile lạ: lỗi ngay khi nạp DAG
# SPARK_EXECUTORS=N (mặc định 1 = như cũ). N>1: executor.instances = N và podAntiAffinity "ưu tiên"
# rải executor lên các node khác nhau (preferred, không ép nên vẫn chạy được khi thiếu node).
EXECUTORS = int(os.environ.get("SPARK_EXECUTORS", "1"))
if EXECUTORS < 1:
    raise ValueError("SPARK_EXECUTORS phải >= 1")
# Demo với nhiều executor: heap mỗi executor 512m (overhead giữ 1g, vì 512m từng bị OOMKilled)
# để một job gồm driver 768m + overhead 768m (bước ML, tệ nhất) và 2 executor 512m + 1g có tổng
# 4608 MiB (4,5 GiB).
# Chưa thử dưới tải. Spark yêu cầu heap tối thiểu khoảng 450 MiB nên 512m là mức nhỏ nhất dùng được.
EXECUTOR_HEAP = "512m" if SPARK_PROFILE == "demo" and EXECUTORS > 1 else HEAP
EXECUTOR_AFFINITY = {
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
TIMEOUT_S = 40 * 60

# Khối sparkConf giống deploy/spark/smoke-iceberg.yaml và manifest trong jobs/*/k8s/.
SPARK_CONF = {
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.defaultCatalog": "lakekeeper",
    "spark.sql.catalog.lakekeeper": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lakekeeper.type": "rest",
    "spark.sql.catalog.lakekeeper.uri": "http://iceberg-catalog-lakekeeper.iceberg.svc:8181/catalog",
    "spark.sql.catalog.lakekeeper.warehouse": "bigd",
    "spark.sql.catalog.lakekeeper.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.lakekeeper.s3.endpoint": "http://minio.minio.svc:9000",
    "spark.sql.catalog.lakekeeper.s3.path-style-access": "true",
    "spark.sql.catalog.lakekeeper.client.region": "us-east-1",
    "spark.sql.session.timeZone": "UTC",
    "spark.hadoop.fs.s3a.endpoint": "http://minio.minio.svc:9000",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    "spark.hadoop.fs.s3a.aws.credentials.provider": (
        "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"
    ),
    "spark.sql.shuffle.partitions": "4",
    "spark.sql.adaptive.enabled": "true",
    "spark.ui.enabled": "false",
}

# (bước, tên SparkApplication, module/file, hàm tạo arguments, overhead driver, cần Mongo)
STEPS = [
    ("silver", "daily-silver", "batch_silver", lambda p: ["--start", p["day"], "--end", p["day"]]
        + (["--hours", p["hours"]] if p["hours"] else []), "384m", False),
    ("features", "daily-features", "batch_features",
        lambda p: ["--start", p["day"], "--end", p["day"]], "384m", False),
    ("gold", "daily-gold", "batch_features/gold_job.py",
        lambda p: ["--start", p["day"], "--end", p["day"]], "384m", False),
    ("graph", "daily-graph", "batch_graph", lambda p: ["--run-date", p["day"]], "384m", False),
    ("score", "daily-score", "batch_ml",
        lambda p: ["score", "--day", p["day"], "--model-path", p["model"]], "768m", True),
    ("campaigns", "daily-campaigns", "batch_ml",
        lambda p: ["campaigns", "--run-date", p["day"]], "768m", True),
    ("timeseries", "daily-timeseries", "batch_timeseries", lambda p: [], "384m", True),
]  # fmt: skip


def main_file(module: str) -> str:
    path = module if module.endswith(".py") else f"{module}/job.py"
    return f"local:///opt/app/jobs/{path}"


def available_mb() -> int:
    """MemAvailable của node (pod Airflow thấy /proc/meminfo của máy)."""
    with open("/proc/meminfo") as f:
        for line in f:
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) // 1024
    raise RuntimeError("không đọc được MemAvailable")


def spec(name: str, module: str, arguments: list[str], image: str, drv_oh: str, mongo: bool):
    env = [{"secretRef": {"name": "spark-s3"}}]
    if mongo:
        env.append({"secretRef": {"name": "mongodb-app-uri", "optional": True}})
    body = {
        "apiVersion": f"{GROUP}/{VERSION}",
        "kind": "SparkApplication",
        "metadata": {"name": name, "namespace": NAMESPACE},
        "spec": {
            "type": "Python",
            "mode": "cluster",
            "image": image,
            "imagePullPolicy": PULL_POLICY,
            "sparkVersion": "3.5.9",
            "mainApplicationFile": main_file(module),
            "arguments": arguments,
            "sparkConf": SPARK_CONF,
            "restartPolicy": {"type": "Never"},
            "driver": {
                "cores": 1, "coreLimit": "1", "memory": HEAP, "memoryOverhead": drv_oh,
                "serviceAccount": "spark-operator-spark", "envFrom": env,
            },
            "executor": {
                "instances": EXECUTORS, "cores": 1, "coreLimit": "1", "memory": EXECUTOR_HEAP,
                "memoryOverhead": "1g", "envFrom": env,
            },
        },
    }  # fmt: skip
    if EXECUTORS > 1:
        body["spec"]["executor"]["affinity"] = EXECUTOR_AFFINITY
    if NODE_PIN:
        body["spec"]["nodeSelector"] = {"bigd.role/batch": "true"}
    return body


def params() -> dict:
    ctx = get_current_context()
    conf = (ctx["dag_run"].conf or {}) if ctx.get("dag_run") else {}
    return {
        "day": conf.get("day") or ctx["ds"],
        "hours": conf.get("hours") or "",
        "image": conf.get("image") or DEFAULT_IMAGE,
        "model": conf.get("model", DEFAULT_MODEL),
        "steps": [s for s in (conf.get("steps") or "").split(",") if s],
    }


def run_step(step: str) -> str:
    from kubernetes import client, config
    from kubernetes.client.rest import ApiException

    p = params()
    if p["steps"] and step not in p["steps"]:
        return "SKIPPED"
    name, module, build, drv_oh, mongo = next(
        (n, m, b, o, g) for s, n, m, b, o, g in STEPS if s == step
    )
    if step == "score" and not p["model"]:
        return "SKIPPED"
    free = available_mb()
    if free < MIN_AVAILABLE_MB:
        raise RuntimeError(f"RAM trống {free} MB < {MIN_AVAILABLE_MB} MB, dừng chuỗi")
    config.load_incluster_config()
    api = client.CustomObjectsApi()
    try:  # chạy lại được: bỏ bản cũ nếu còn
        api.delete_namespaced_custom_object(GROUP, VERSION, NAMESPACE, PLURAL, name)
        time.sleep(10)
    except ApiException as e:
        if e.status != 404:
            raise
    body = spec(name, module, build(p), p["image"], drv_oh, mongo)
    api.create_namespaced_custom_object(GROUP, VERSION, NAMESPACE, PLURAL, body)
    state, started = "", time.time()
    try:
        while time.time() - started < TIMEOUT_S:
            time.sleep(10)
            if available_mb() < MIN_AVAILABLE_MB:
                state = "LOW_MEMORY"
                break
            obj = api.get_namespaced_custom_object(GROUP, VERSION, NAMESPACE, PLURAL, name)
            state = obj.get("status", {}).get("applicationState", {}).get("state", "")
            if state in ("COMPLETED", "FAILED", "SUBMISSION_FAILED"):
                break
    finally:  # không để job nào ở lại cụm
        api.delete_namespaced_custom_object(GROUP, VERSION, NAMESPACE, PLURAL, name)
    if state != "COMPLETED":
        raise RuntimeError(f"SparkApplication {name} kết thúc ở trạng thái {state!r}")
    return state


@dag(
    dag_id="scamradar_daily",
    schedule="0 1 * * *",  # 01:00 UTC = 08:00 VN
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["batch"],
)
def scamradar_daily():
    prev = None
    for step, *_ in STEPS:

        @task(task_id=step, retries=0)
        def run(step_name: str = step) -> str:
            return run_step(step_name)

        cur = run()
        if prev is not None:
            prev >> cur  # tuần tự: bước lỗi thì các bước sau không chạy
        prev = cur


scamradar_daily()
