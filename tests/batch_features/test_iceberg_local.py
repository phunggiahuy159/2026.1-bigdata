import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
JAR = os.environ.get("ICEBERG_JAR")


@pytest.mark.skipif(
    not JAR or not Path(JAR).is_file(), reason="đặt ICEBERG_JAR để chạy với Iceberg thật"
)
def test_silver_then_features_against_local_iceberg():
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "libs")])}
    out = subprocess.run(
        [sys.executable, str(ROOT / "tests/batch_features/iceberg_local_check.py")],
        env=env,
        capture_output=True,
        text=True,
        timeout=900,
    )
    assert out.returncode == 0, out.stdout[-2000:] + out.stderr[-4000:]
    assert "ICEBERG_LOCAL_OK" in out.stdout
