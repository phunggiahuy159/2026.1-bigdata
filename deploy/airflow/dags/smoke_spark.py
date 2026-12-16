"""DAG thử: tạo một SparkApplication nhỏ (Pi) trong namespace spark, chờ xong rồi xoá.

Chỉ để kiểm quyền và đường chạy Airflow -> Spark Operator. DAG thật của chuỗi batch do P4 viết
(orchestration/), dùng cùng cách tạo SparkApplication.
"""

import os
import time
from datetime import datetime

from airflow.sdk import dag, task

NAMESPACE = "spark"
NAME = "airflow-smoke-pi"
IMAGE = os.environ.get("SPARK_IMAGE", "bigd/spark:3.5.9-2")
PULL_POLICY = os.environ.get("SPARK_PULL_POLICY", "Never")
GROUP, VERSION, PLURAL = "sparkoperator.k8s.io", "v1beta2", "sparkapplications"


def _spec():
    pod = {"cores": 1, "coreLimit": "1", "memory": "512m", "memoryOverhead": "256m"}
    return {
        "apiVersion": f"{GROUP}/{VERSION}",
        "kind": "SparkApplication",
        "metadata": {"name": NAME, "namespace": NAMESPACE},
        "spec": {
            "type": "Python",
            "mode": "cluster",
            "image": IMAGE,
            "imagePullPolicy": PULL_POLICY,
            "sparkVersion": "3.5.9",
            "mainApplicationFile": "local:///opt/spark/examples/src/main/python/pi.py",
            "arguments": ["2"],
            "restartPolicy": {"type": "Never"},
            "driver": {**pod, "serviceAccount": "spark-operator-spark"},
            "executor": {**pod, "instances": 1},
        },
    }


@dag(
    dag_id="smoke_spark_application",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["smoke"],
)
def smoke_spark_application():
    @task
    def run_spark_pi() -> str:
        from kubernetes import client, config
        from kubernetes.client.rest import ApiException

        config.load_incluster_config()
        api = client.CustomObjectsApi()
        try:  # chạy lại được: bỏ bản cũ nếu còn
            api.delete_namespaced_custom_object(GROUP, VERSION, NAMESPACE, PLURAL, NAME)
            time.sleep(5)
        except ApiException as e:
            if e.status != 404:
                raise
        api.create_namespaced_custom_object(GROUP, VERSION, NAMESPACE, PLURAL, _spec())
        state = ""
        for _ in range(60):  # tối đa ~10 phút
            time.sleep(10)
            obj = api.get_namespaced_custom_object(GROUP, VERSION, NAMESPACE, PLURAL, NAME)
            state = obj.get("status", {}).get("applicationState", {}).get("state", "")
            if state in ("COMPLETED", "FAILED", "SUBMISSION_FAILED"):
                break
        api.delete_namespaced_custom_object(GROUP, VERSION, NAMESPACE, PLURAL, NAME)
        if state != "COMPLETED":
            raise RuntimeError(f"SparkApplication {NAME} kết thúc ở trạng thái {state!r}")
        return state

    run_spark_pi()


smoke_spark_application()
