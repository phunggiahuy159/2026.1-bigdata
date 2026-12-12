"""Manifest collector và certstream-server: image ghim digest, resources, URL khớp Service."""

import re
from pathlib import Path
from urllib.parse import urlparse

import yaml

K8S = Path(__file__).resolve().parents[2] / "ingestion" / "k8s"


def load(name):
    docs = yaml.safe_load_all((K8S / name).read_text(encoding="utf-8"))
    return {(d["kind"], d["metadata"]["name"]): d for d in docs}


SERVER = load("certstream-server.yaml")
COLLECTOR = load("collector.yaml")


def container(docs, name):
    return docs[("Deployment", name)]["spec"]["template"]["spec"]["containers"][0]


def test_server_image_pinned_by_digest():
    image = container(SERVER, "certstream-server")["image"]
    assert re.fullmatch(r"ghcr\.io/reloading01/certstream-server-rust@sha256:[0-9a-f]{64}", image)


def test_resources_requests_and_limits_set():
    for docs, name in ((SERVER, "certstream-server"), (COLLECTOR, "collector")):
        res = container(docs, name)["resources"]
        assert {"cpu", "memory"} <= set(res["requests"]) and {"cpu", "memory"} <= set(res["limits"])


def test_server_hardened_and_state_in_writable_volume():
    c = container(SERVER, "certstream-server")
    sc = c["securityContext"]
    assert (
        sc["readOnlyRootFilesystem"] and sc["runAsNonRoot"] and not sc["allowPrivilegeEscalation"]
    )
    env = {e["name"]: e["value"] for e in c["env"]}
    mount = c["volumeMounts"][0]["mountPath"]
    assert env["CERTSTREAM_CT_LOG_STATE_FILE"].startswith(mount + "/")


def test_collector_url_points_at_server_service():
    svc = SERVER[("Service", "certstream-server")]
    args = container(COLLECTOR, "collector")["args"]
    url = urlparse(next(a.split("=", 1)[1] for a in args if a.startswith("--url=")))
    ns = svc["metadata"]["namespace"]
    assert url.scheme == "ws"
    assert url.hostname == f"{svc['metadata']['name']}.{ns}.svc"
    assert url.port == svc["spec"]["ports"][0]["port"]
    assert COLLECTOR[("Deployment", "collector")]["spec"]["replicas"] == 1
    assert "certstream.dev" not in " ".join(args)


def test_collector_writes_kafka_in_cluster():
    args = container(COLLECTOR, "collector")["args"]
    assert "--sink=kafka:bigd-kafka-kafka-bootstrap.kafka.svc:9092" in args
