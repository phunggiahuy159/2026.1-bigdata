import os
from pathlib import Path

import pytest

JARS = os.environ.get("GRAPHFRAMES_JARS")  # hai jar graphframes cách nhau bởi dấu phẩy


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    root = Path(__file__).resolve().parents[2]
    paths = [str(root), str(root / "libs"), os.environ.get("PYTHONPATH", "")]
    os.environ["PYTHONPATH"] = os.pathsep.join(p for p in paths if p)
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("test_batch_graph")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
    )
    if JARS:
        builder = builder.config("spark.jars", JARS)
    session = builder.getOrCreate()
    yield session
    session.stop()


needs_graphframes = pytest.mark.skipif(not JARS, reason="đặt GRAPHFRAMES_JARS để chạy GraphFrames")


@pytest.fixture(autouse=True)
def _jars_loaded(request):
    """SparkContext là singleton của tiến trình: nếu module khác khởi tạo trước mà không có jar thì
    bỏ qua thay vì lỗi (chạy riêng `pytest tests/batch_graph` để kiểm GraphFrames)."""
    if request.node.get_closest_marker("skipif") and JARS:
        from pyspark import SparkContext

        sc = SparkContext._active_spark_context
        if sc is not None and "graphframes" not in sc.getConf().get("spark.jars", ""):
            pytest.skip(
                "SparkContext đã khởi tạo không kèm jar GraphFrames; chạy riêng tests/batch_graph"
            )
