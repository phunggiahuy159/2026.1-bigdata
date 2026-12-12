"""Job thử: tạo namespace và bảng Iceberg trong warehouse bigd, ghi rồi đọc lại, xoá bảng.

Chạy bằng deploy/spark/smoke-iceberg.yaml (make smoke-spark). Thoát khác 0 nếu đọc lại sai.
"""

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("smoke-iceberg").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS smoke")
spark.sql("DROP TABLE IF EXISTS smoke.ping")
spark.sql("CREATE TABLE smoke.ping (id BIGINT, ts TIMESTAMP, note STRING) USING iceberg")
spark.sql("INSERT INTO smoke.ping VALUES (1, TIMESTAMP '2026-01-01 00:00:00', 'a'), (2, NULL, 'b')")
rows = spark.table("smoke.ping").orderBy("id").collect()
print("SMOKE rows:", [tuple(r) for r in rows], flush=True)
assert [r.id for r in rows] == [1, 2], rows
snaps = spark.sql("SELECT count(*) FROM smoke.ping.snapshots").first()[0]
print("SMOKE snapshots:", snaps, flush=True)
spark.sql("DROP TABLE smoke.ping")
spark.sql("DROP NAMESPACE smoke")
print("SMOKE OK", flush=True)
spark.stop()
