"""DDL khớp contract, câu lệnh dọn bronze, manifest SparkApplication khớp mẫu của P1."""

import re
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import yaml

from jobs.stream_bronze import maintenance
from jobs.stream_bronze.ddl import CREATE_TABLE

ROOT = Path(__file__).resolve().parents[2]
K8S = ROOT / "jobs/stream_bronze/k8s"
NOW = datetime(2026, 12, 12, 15, 30, 45, tzinfo=UTC)


def norm(sql: str) -> str:
    sql = "\n".join(line for line in sql.splitlines() if not line.startswith("--"))
    return re.sub(r"\s+", " ", sql).strip().rstrip(";")


def test_ddl_matches_contract():
    contract = (ROOT / "contracts/iceberg/bronze.ct_certs.sql").read_text(encoding="utf-8")
    assert norm(CREATE_TABLE) == norm(contract)


def test_cutoff_is_utc_midnight():
    assert maintenance.cutoff(NOW, 3) == datetime(2026, 12, 9, tzinfo=UTC)
    assert maintenance.cutoff(NOW, 0) == datetime(2026, 12, 12, tzinfo=UTC)


def test_maintenance_statements():
    delete, rewrite, expire, orphans = maintenance.statements(
        "bronze.ct_certs", "lakekeeper", NOW, 3
    )
    assert delete == "DELETE FROM bronze.ct_certs WHERE seen_ts < TIMESTAMP '2026-12-09 00:00:00'"
    assert "rewrite_data_files" in rewrite and "lakekeeper.system" in rewrite
    # giữ đủ snapshot cho khoá chống ghi lặp của stream_bronze
    assert f"retain_last => {maintenance.RETAIN_LAST}" in expire and maintenance.RETAIN_LAST >= 10
    assert "2026-12-12 13:30:45" in expire
    assert "2026-12-11 15:30:45" in orphans


def test_size_query():
    q = maintenance.size_query("bronze.ct_certs")
    assert "bronze.ct_certs.files" in q and "file_size_in_bytes" in q


def load(name):
    return next(yaml.safe_load_all((K8S / name).read_text(encoding="utf-8")))


def test_stream_bronze_spark_conf_copied_from_template():
    smoke = yaml.safe_load((ROOT / "deploy/spark/smoke-iceberg.yaml").read_text(encoding="utf-8"))
    app = load("stream-bronze.yaml")
    for key, value in smoke["spec"]["sparkConf"].items():
        assert app["spec"]["sparkConf"].get(key) == value, key
    assert app["spec"]["image"] == "@SPARK_IMAGE@"  # make thay bằng tag chung của main
    assert app["spec"]["mainApplicationFile"] == "local:///opt/app/jobs/stream_bronze/job.py"


def test_stream_bronze_env_and_restart():
    app = load("stream-bronze.yaml")["spec"]
    env = {e["name"]: e["value"] for e in app["driver"]["env"]}
    assert env["CHECKPOINT_LOCATION"] == "s3a://checkpoints/stream_bronze"
    assert env["KAFKA_BOOTSTRAP"].startswith("bigd-kafka-kafka-bootstrap.kafka.svc:")
    assert app["restartPolicy"]["type"] == "Always"
    assert app["driver"]["envFrom"][0]["secretRef"]["name"] == "spark-s3"


def test_maintenance_schedule():
    app = load("bronze-maintenance.yaml")
    assert app["kind"] == "ScheduledSparkApplication"
    assert app["spec"]["concurrencyPolicy"] == "Forbid"
    t = app["spec"]["template"]
    assert t["mainApplicationFile"].endswith("/jobs/stream_bronze/maintenance.py")
    assert t["arguments"] == ["--keep-days", "3"]
    assert t["sparkConf"]["spark.sql.defaultCatalog"] == "lakekeeper"
    # remove_orphan_files cần Hadoop FS cho scheme s3:// của đường dẫn Iceberg
    assert t["sparkConf"]["spark.hadoop.fs.s3.impl"].endswith("S3AFileSystem")


def test_image_placeholder_substituted_by_make():
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    assert "@SPARK_IMAGE@" in load("bronze-maintenance.yaml")["spec"]["template"]["image"]
    for target in ("deploy-stream-bronze", "deploy-bronze-maintenance"):
        body = makefile.split(f"\n{target}:\n", 1)[1].split("\n\n", 1)[0]
        assert "$(SED_IMAGE) " in body and "jobs/stream_bronze/k8s/" in body, target
    for name in ("stream-bronze", "bronze-maintenance", "eos-test", "eos-check"):
        text = (ROOT / "jobs/stream_bronze/k8s" / f"{name}.yaml").read_text(encoding="utf-8")
        assert 'imagePullPolicy: "@PULL_POLICY@"' in text, name


def test_driver_state_bounded_and_executors_cleaned():
    conf = load("stream-bronze.yaml")["spec"]["sparkConf"]
    assert int(conf["spark.ui.retainedJobs"]) <= 50 and int(conf["spark.ui.retainedStages"]) <= 50
    assert int(conf["spark.sql.streaming.numRecentProgressUpdates"]) <= 20
    assert conf["spark.dynamicAllocation.enabled"] == "false"
    assert conf["spark.kubernetes.executor.deleteOnTermination"] == "true"


def _rendered(target: str, *variables: str) -> list:
    """Chạy phần `sed ... | kubectl apply` của `make -n`, trả các tài liệu YAML sẽ được áp."""
    out = subprocess.run(
        ["make", "-n", *variables, target], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout
    docs = []
    for line in out.splitlines():
        if line.startswith("sed ") and "| kubectl apply" in line:
            script = line.split(" | kubectl apply")[0]
            res = subprocess.run(
                ["bash", "-c", script], cwd=ROOT, check=True, capture_output=True, text=True
            )
            docs += [d for d in yaml.safe_load_all(res.stdout) if d]
    return docs


def test_pin_off_adds_no_node_selector():
    for target in ("deploy-stream-bronze", "deploy-bronze-maintenance", "deploy-collector"):
        assert (
            "nodeSelector"
            not in subprocess.run(
                ["make", "-n", target], cwd=ROOT, check=True, capture_output=True, text=True
            ).stdout
        ), target


def test_pin_on_stream_bronze_selects_streaming_node():
    (app,) = _rendered("deploy-stream-bronze", "NODE_PIN=on")
    assert app["kind"] == "SparkApplication"
    # driver và executor ghim riêng (webhook Spark Operator không cho trộn với spec.nodeSelector)
    assert "nodeSelector" not in app["spec"]
    assert app["spec"]["driver"]["nodeSelector"]["bigd.role/streaming"] == "true"
    assert app["spec"]["executor"]["nodeSelector"] == {"bigd.role/streaming": "true"}
    assert app["spec"]["imagePullPolicy"] == "Never"


def test_pin_on_maintenance_selects_batch_node_inside_template():
    (app,) = _rendered("deploy-bronze-maintenance", "NODE_PIN=on")
    assert app["kind"] == "ScheduledSparkApplication"
    assert app["spec"]["template"]["nodeSelector"] == {"bigd.role/batch": "true"}
    assert "nodeSelector" not in app["spec"]


def test_pin_on_collector_selects_serving_node():
    docs = _rendered("deploy-collector", "NODE_PIN=on")
    dep = next(d for d in docs if d["kind"] == "Deployment")
    assert dep["spec"]["template"]["spec"]["nodeSelector"] == {"bigd.role/serving": "true"}
