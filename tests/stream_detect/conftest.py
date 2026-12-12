import os
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
# worker Python của Spark là tiến trình con: cần PYTHONPATH để import jobs.* và scamradar_core
os.environ["PYTHONPATH"] = os.pathsep.join(
    [str(ROOT), str(ROOT / "libs"), os.environ.get("PYTHONPATH", "")]
)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("test_stream_detect")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()
