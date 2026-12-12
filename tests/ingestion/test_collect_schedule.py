"""CronJob bật/tắt thu thập: lịch giờ VN, RBAC hẹp, image ghim digest."""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
DOCS = list(
    yaml.safe_load_all((ROOT / "ingestion/k8s/collect-schedule.yaml").read_text(encoding="utf-8"))
)
BY = {(d["kind"], d["metadata"]["name"]): d for d in DOCS}
TARGETS = {"certstream-server", "collector"}


def args(cron):
    return cron["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["args"]


def test_schedule_is_0100_to_0700_vietnam_time():
    on, off = BY["CronJob", "collect-on"]["spec"], BY["CronJob", "collect-off"]["spec"]
    assert (on["schedule"], off["schedule"]) == ("0 1 * * *", "0 7 * * *")
    assert on["timeZone"] == off["timeZone"] == "Asia/Ho_Chi_Minh"


def test_scale_targets_and_replicas():
    for name, replicas in (("collect-on", "1"), ("collect-off", "0")):
        a = args(BY["CronJob", name])
        assert f"--replicas={replicas}" in a and a[0] == "scale"
        assert {x.split("/")[1] for x in a if x.startswith("deployment/")} == TARGETS
        assert a[a.index("-n") + 1] == "ingestion"


def test_rbac_only_scales_the_two_deployments():
    rules = BY["Role", "collect-scaler"]["rules"]
    for r in rules:
        assert set(r["resourceNames"]) == TARGETS
        assert r["resources"] in (["deployments"], ["deployments/scale"])
        assert not {"delete", "create", "list", "watch", "*"} & set(r["verbs"])
    assert BY["RoleBinding", "collect-scaler"]["roleRef"]["name"] == "collect-scaler"


def test_image_pinned_by_digest_and_small():
    for name in ("collect-on", "collect-off"):
        c = BY["CronJob", name]["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]
        assert re.search(r"@sha256:[0-9a-f]{64}$", c["image"])
        assert c["resources"]["limits"]["memory"] == "64Mi"


def test_make_targets_exist():
    mk = (ROOT / "Makefile").read_text(encoding="utf-8")
    for t in ("deploy-collect-schedule", "collect-on", "collect-off"):
        assert f"\n{t}:\n" in mk
