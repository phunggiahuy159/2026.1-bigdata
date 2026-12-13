"""Kiểm tra deploy/: phiên bản ghim, requests/limits, tổng tài nguyên, volume, không secret thật."""

import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
DEPLOY = ROOT / "deploy"
CATALOG = yaml.safe_load((DEPLOY / "services.yaml").read_text())
SERVICES = CATALOG["services"]
WEEK1 = [s for s in SERVICES if s["week"] == 1]
SEMVER = re.compile(r"^\d+\.\d+\.\d+$")


def _load_all(path: Path) -> list:
    return [d for d in yaml.safe_load_all(path.read_text()) if d]


def _walk(node, path=()):
    yield path, node
    if isinstance(node, dict):
        for key, value in node.items():
            yield from _walk(value, (*path, key))
    elif isinstance(node, list):
        for index, value in enumerate(node):
            yield from _walk(value, (*path, index))


def _total(services, section, field):
    return sum(s[section][field] for s in services)


@pytest.mark.parametrize("service", SERVICES, ids=lambda s: s["name"])
def test_versions_are_pinned(service):
    if service["chart"]:
        assert SEMVER.match(service["chart"]["version"]), service["name"]
    assert service["images"], service["name"]
    for image in service["images"]:
        name, _, tag = image.rpartition(":")
        assert name and tag, f"{image}: thiếu tag"
        assert tag not in {"latest", "stable", "main"}, image
    assert service["images_checked"] is True, f"{service['name']}: chưa kiểm image kéo được"


@pytest.mark.parametrize("service", SERVICES, ids=lambda s: s["name"])
def test_requests_do_not_exceed_limits(service):
    for field in ("cpu", "memory"):
        assert 0 < service["requests"][field] <= service["limits"][field], service["name"]


def test_week1_services_have_files_with_resources_everywhere():
    for service in WEEK1:
        path = ROOT / (service.get("values") or service["manifest"])
        assert path.is_file(), path
        found = 0
        for doc in _load_all(path):
            for _, node in _walk(doc):
                if not isinstance(node, dict):
                    continue
                for key in ("resources", "initResources"):
                    if key in node:
                        found += 1
                        for section in ("requests", "limits"):
                            for field in ("cpu", "memory"):
                                assert node[key][section][field], (path, key)
        assert found, f"{path}: không đặt resources"


def test_platform_requests_fit_the_machine():
    machine = CATALOG["machine"]
    available = machine["memory_mib"] - machine["reserved_mib"]
    assert _total(SERVICES, "requests", "memory") <= 0.7 * available
    assert _total(WEEK1, "requests", "memory") <= 0.25 * available
    assert _total(SERVICES, "requests", "cpu") <= machine["threads"] * 1000 * 0.5
    assert _total(SERVICES, "limits", "memory") <= machine["memory_mib"]


def test_makefile_versions_match_services():
    makefile = (ROOT / "Makefile").read_text()
    pins = dict(re.findall(r"^(\w+_VERSION) := (\S+)$", makefile, re.MULTILINE))
    by_name = {s["name"]: s["chart"]["version"] for s in SERVICES if s["chart"]}
    assert pins == {
        "STRIMZI_VERSION": by_name["strimzi-operator"],
        "MINIO_VERSION": by_name["minio"],
        "LAKEKEEPER_VERSION": by_name["iceberg-catalog"],
        "MONGODB_VERSION": by_name["mongodb"],
        "REDIS_VERSION": by_name["redis"],
        "SPARK_OPERATOR_VERSION": by_name["spark-operator"],
    }


def test_image_tags_in_values_match_services():
    images = {s["name"]: s["images"] for s in SERVICES}
    minio = yaml.safe_load((DEPLOY / "minio/values.yaml").read_text())
    for key in ("image", "mcImage"):
        assert f"{minio[key]['repository']}:{minio[key]['tag']}" in images["minio"]
    catalog = yaml.safe_load((DEPLOY / "iceberg-catalog/values.yaml").read_text())
    assert (
        f"quay.io/lakekeeper/catalog:{catalog['catalog']['image']['tag']}"
        in images["iceberg-catalog"]
    )
    assert (
        f"docker.io/postgres:{catalog['postgresql']['image']['tag']}" in images["iceberg-catalog"]
    )
    strimzi = yaml.safe_load((DEPLOY / "kafka/strimzi-operator-values.yaml").read_text())
    assert f"quay.io/strimzi/operator:{strimzi['defaultImageTag']}" in images["strimzi-operator"]


def test_volume_sizes_match_declared_disk():
    docs = _load_all(DEPLOY / "storage/bigd-data.yaml")
    volumes = {
        d["metadata"]["labels"]["bigd.volume"]: d for d in docs if d["kind"] == "PersistentVolume"
    }
    disk = {s["name"]: s["disk_gib"] for s in SERVICES}
    sizes = {
        n: int(v["spec"]["capacity"]["storage"].removesuffix("Gi")) for n, v in volumes.items()
    }
    assert sizes == {
        "kafka": disk["kafka"],
        "minio": disk["minio"],
        "catalog-postgres": disk["iceberg-catalog"],
        "mongodb": disk["mongodb"],
        "redis": disk["redis"],
    }


def test_kafka_image_matches_cluster_version():
    kafka = next(d for d in _load_all(DEPLOY / "kafka/kafka-cluster.yaml") if d["kind"] == "Kafka")
    version = kafka["spec"]["kafka"]["version"]
    images = next(s for s in SERVICES if s["name"] == "kafka")["images"]
    assert any(image.endswith(f"-kafka-{version}") for image in images)


def test_third_party_minio_images_are_pinned_by_digest():
    images = next(s for s in SERVICES if s["name"] == "minio")["images"]
    assert len(images) == 2
    for image in images:
        assert re.search(r"@sha256:[0-9a-f]{64}$", image), image


def test_catalog_migration_is_not_a_post_install_hook():
    values = yaml.safe_load((DEPLOY / "iceberg-catalog/values.yaml").read_text())
    assert values["helmWait"] is True


def test_deploy_topics_target_applies_all_contract_topics():
    makefile = (ROOT / "Makefile").read_text()
    target = makefile.split("deploy-topics:\n", 1)[1].split("\n\n", 1)[0]
    assert "ingestion/kafka/topics.yaml" in target
    topics = [d["metadata"]["name"] for d in _load_all(ROOT / "ingestion/kafka/topics.yaml")]
    for topic in topics:
        assert f"kafkatopic/{topic}" in target
    assert "deploy-topics" in makefile.split("deploy-core:", 1)[1].splitlines()[0]


def test_gitignore_covers_egg_info():
    assert "*.egg-info/" in (ROOT / ".gitignore").read_text().splitlines()


def test_bootstrap_script_keeps_s3_keys_out_of_argv():
    script = (DEPLOY / "scripts/bootstrap-catalog.sh").read_text()
    assert "--data @" in script
    for line in script.splitlines():
        if line.lstrip().startswith("curl"):
            assert "SECRET_KEY" not in line and "ACCESS_KEY" not in line
    for line in script.splitlines():
        assert not line.lstrip().startswith(("source ", ". ")), line


@pytest.mark.parametrize("name", ["mongodb", "redis"])
def test_data_services_use_secrets_and_their_own_volume(name):
    values = yaml.safe_load((DEPLOY / name / "values.yaml").read_text())
    assert values["storage"]["persistentVolumeClaimName"] == f"{name}-data"
    service = next(s for s in SERVICES if s["name"] == name)
    assert (
        f"docker.io/{'mongo' if name == 'mongodb' else name}:{values['image']['tag']}"
        in (service["images"])
    )
    assert service["resources_source"] == "values"
    assert values["resources"]["limits"]["memory"] and values["initResources"]["limits"]["memory"]
    secret_ref = (
        values["extraEnvSecrets"] if name == "mongodb" else values["extraSecretRedisConfigs"]
    )
    assert secret_ref
    if name == "mongodb":
        assert "mongodb-app" in secret_ref


def test_monitoring_and_airflow_manifests_have_limits_within_budget():
    for path, cap in (("monitoring/monitoring.yaml", 512), ("airflow/airflow.yaml", 1536)):
        docs = [d for d in yaml.safe_load_all((DEPLOY / path).read_text()) if d]
        for d in docs:
            if d["kind"] != "Deployment":
                continue
            spec = d["spec"]["template"]["spec"]
            for c in spec.get("initContainers", []) + spec["containers"]:
                res = c["resources"]
                assert res["requests"] and res["limits"], (path, c["name"])
                limit = res["limits"]["memory"]
                mib = int(limit[:-2]) * (1024 if limit.endswith("Gi") else 1)
                assert mib <= (512 if "prometheus" in c["name"] else cap), (path, c["name"])
    airflow = next(
        d
        for d in yaml.safe_load_all((DEPLOY / "airflow/airflow.yaml").read_text())
        if d and d["kind"] == "Deployment"
    )
    assert airflow["spec"]["replicas"] == 0  # bật bằng make airflow-up


def test_dashboard_json_is_valid_and_provisioned():
    import json

    dash = json.loads((DEPLOY / "monitoring/dashboards/bigd-ops.json").read_text())
    assert dash["uid"] == "bigd-ops" and len(dash["panels"]) >= 8
    assert "grafana-dashboards" in (DEPLOY / "monitoring/monitoring.yaml").read_text()
