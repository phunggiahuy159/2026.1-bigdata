"""Dựng lệnh và đường tar của model_transfer; không cần cụm, không cần boto3."""

import base64
import io
import json
import subprocess
import tarfile
from pathlib import Path

import pytest

from jobs.batch_ml import model_transfer as mt

ROOT = Path(__file__).resolve().parents[2]


def test_kubectl_commands_follow_context():
    assert mt.secret_cmd()[:3] == ["kubectl", "-n", "spark"]
    assert "--context" not in mt.secret_cmd()
    assert mt.secret_cmd("kind-x")[:3] == ["kubectl", "--context", "kind-x"]
    assert mt.port_forward_cmd(19000)[-1] == "19000:9000"
    assert "svc/minio" in mt.port_forward_cmd(19000)


def test_parse_keys_not_in_argv():
    raw = json.dumps(
        {
            "data": {
                "AWS_ACCESS_KEY_ID": base64.b64encode(b"ak").decode(),
                "AWS_SECRET_ACCESS_KEY": base64.b64encode(b"sk").decode(),
            }
        }
    )
    assert mt.parse_keys(raw) == ("ak", "sk")
    for cmd in (mt.secret_cmd(), mt.port_forward_cmd(1)):
        assert "ak" not in cmd and "sk" not in cmd


def test_tar_names_and_safe_member():
    assert mt.tar_names(["domain_clf/v1/", "domain_clf/v1/a", ""]) == ["domain_clf/v1/a"]
    assert mt.safe_member("domain_clf/v1/stages/0/data/p.parquet")
    assert not mt.safe_member("domain_clf/v1/../../etc/x")
    assert not mt.safe_member("/etc/passwd")
    assert not mt.safe_member("other/v1/a")


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)

    def get_paginator(self, _):
        outer = self

        class P:
            def paginate(self, Bucket, Prefix):  # noqa: N803
                yield {"Contents": [{"Key": k} for k in outer.objects if k.startswith(Prefix)]}

        return P()

    def get_object(self, Bucket, Key):  # noqa: N803
        return {"Body": io.BytesIO(self.objects[Key])}

    def head_bucket(self, Bucket):  # noqa: N803
        pass

    def put_object(self, Bucket, Key, Body):  # noqa: N803
        self.objects[Key] = Body


def test_export_then_import_roundtrip(tmp_path):
    src = FakeS3({"domain_clf/v1/stages/a": b"1", "domain_clf/v1/metadata/b": b"22", "x/y": b"no"})
    n, size = mt.export_model(src, tmp_path / "m.tar")
    assert n == 2 and size > 0
    dst = FakeS3({})
    assert mt.import_model(dst, tmp_path / "m.tar") == 2
    assert dst.objects == {"domain_clf/v1/stages/a": b"1", "domain_clf/v1/metadata/b": b"22"}


def test_export_without_model_fails(tmp_path):
    with pytest.raises(SystemExit):
        mt.export_model(FakeS3({}), tmp_path / "m.tar")


def test_import_skips_unsafe_members(tmp_path):
    p = tmp_path / "bad.tar"
    with tarfile.open(p, "w") as t:
        info = tarfile.TarInfo("../evil")
        info.size = 1
        t.addfile(info, io.BytesIO(b"x"))
    with pytest.raises(SystemExit):
        mt.import_model(FakeS3({}), p)


def make(*args):
    return subprocess.run(
        ["make", "-n", "-f", "jobs/batch_ml/Makefile", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def test_make_export_and_import_use_tar_outside_repo():
    out = make("model-export", "MODEL_TAR=/data/m.tar")
    assert "model_transfer export --out /data/m.tar" in out
    assert "model_transfer import --tar /data/m.tar" in make(
        "model-import", "MODEL_TAR=/data/m.tar"
    ) or "không thấy" in make("model-import", "MODEL_TAR=/data/m.tar")


def test_make_demo_train_default_and_pinned():
    out = make("demo-train", "DAY=2026-12-16")
    assert "#bigd/spark:3.5.9" in out
    assert '["label","--start","2026-12-16","--end","2026-12-16"]' in out
    assert '["train","--model-path","s3a://models/domain_clf/v1"]' in out
    assert "#Never#" in out and "nodeSelector" not in out
    pinned = make(
        "demo-train",
        "DAY=2026-12-16",
        "NODE_PIN=on",
        "REGISTRY=reg.local:5000/",
        "PULL_POLICY=IfNotPresent",
    )
    assert "reg.local:5000/bigd/spark:" in pinned and "#IfNotPresent#" in pinned
    assert 'bigd.role/batch: "true"' in pinned
