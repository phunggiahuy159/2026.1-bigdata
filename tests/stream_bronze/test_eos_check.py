"""Thí nghiệm exactly-once: so sánh, manifest không đụng bảng thật, ensure_table cho bảng thử."""

from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

from jobs.stream_bronze import eos_check as eos
from jobs.stream_bronze.ddl import CREATE_TABLE, ensure_table

K8S = Path(__file__).resolve().parents[2] / "jobs/stream_bronze/k8s"
START, END = {0: 10, 1: 20}, {0: 15, 1: 30}  # 5 + 10 = 15 bản ghi
GOOD_T = {
    "rows": 15, "distinct_offsets": 15, "distinct_sha256": 14,
    "sha_missing_from_table": 0, "sha_not_in_kafka": 0, "double_commits": 0,
}  # fmt: skip
GOOD_K = {"rows": 15, "distinct_sha256": 14}


def test_offsets_and_total():
    assert eos.parse_offsets('{"0": 10, "1": 20}') == START
    assert eos.expected_total(START, END) == 15


def test_verify_passes_when_equal():
    assert eos.verify(GOOD_T, GOOD_K, 15) == []


@pytest.mark.parametrize(
    ("change", "word"),
    [
        ({"rows": 16}, "trùng"),
        ({"rows": 14, "distinct_offsets": 14}, "mất"),
        ({"distinct_sha256": 13}, "sha256"),
        ({"sha_missing_from_table": 2}, "lệch"),
        ({"double_commits": 1}, "commit"),
    ],
)
def test_verify_detects_loss_duplicates_and_double_commit(change, word):
    problems = eos.verify({**GOOD_T, **change}, GOOD_K, 15)
    assert problems and any(word in p for p in problems)


def test_verify_detects_wrong_kafka_range():
    assert eos.verify(GOOD_T, {**GOOD_K, "rows": 14}, 15)


def test_checker_refuses_the_real_table(monkeypatch):
    monkeypatch.setattr("sys.argv", ["x", "--table", "bronze.ct_certs", "--cleanup-only"])
    with pytest.raises(SystemExit):
        eos.main()


def test_test_manifest_never_targets_real_table():
    app = yaml.safe_load((K8S / "eos-test.yaml").read_text(encoding="utf-8"))["spec"]
    env = {e["name"]: e["value"] for e in app["driver"]["env"]}
    assert env["BRONZE_TABLE"] == "bronze_test.ct_certs_eos"
    assert env["CHECKPOINT_LOCATION"] == "s3a://checkpoints/eos_test"
    assert env["STARTING_OFFSETS"] == "@STARTING@"
    assert app["executor"]["instances"] == 1 and app["driver"]["memory"] == "768m"


def test_ensure_table_for_test_table_uses_same_schema():
    spark = MagicMock()
    ensure_table(spark, "bronze_test.ct_certs_eos")
    calls = [c.args[0] for c in spark.sql.call_args_list]
    assert calls[0] == "CREATE NAMESPACE IF NOT EXISTS bronze_test"
    assert "bronze_test.ct_certs_eos" in calls[1] and "bronze.ct_certs " not in calls[1]
    assert calls[1].replace("bronze_test.ct_certs_eos", "bronze.ct_certs", 1) == CREATE_TABLE
