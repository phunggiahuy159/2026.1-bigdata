# Image Spark dùng chung: bigd/spark:<tag>. Spark 3.5.9 (Scala 2.12, Java 17, Python 3.10) khớp
# pyspark 3.5.9 trong uv.lock. Jar ghim trong jars.txt (sha256 + đường dẫn Maven Central); thêm jar
# phải sửa jars.txt và báo cả nhóm. Build: `make build-spark` từ thư mục gốc repo.
FROM apache/spark:3.5.9-scala2.12-java17-python3-ubuntu

USER root
COPY docker/spark/jars.txt /tmp/jars.txt
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && while read -r sha path; do \
         f="/opt/spark/jars/$(basename "$path")"; \
         curl -fsSL --retry 3 -o "$f" "https://repo1.maven.org/maven2/$path" \
         && echo "$sha  $f" | sha256sum -c - || exit 1; \
       done < /tmp/jars.txt \
    && apt-get purge -y curl && rm -rf /var/lib/apt/lists/* /tmp/jars.txt

# GraphFrames (Python API) khớp jar graphframes-spark3_2.12 0.12.3; typing-extensions cho Python 3.10
RUN pip install --no-cache-dir graphframes-py==0.12.3 typing-extensions==4.15.0 numpy==1.26.4

# Job stream_detect (P3): applyInPandasWithState cần pandas + pyarrow; ghi MongoDB và Redis từ executor
# cần pymongo + redis; scamradar_core đọc brands.yaml bằng PyYAML. Phiên bản khớp uv.lock.
RUN pip install --no-cache-dir pandas==2.1.4 pyarrow==14.0.2 pymongo==4.18.3 redis==5.3.1 pyyaml==6.0.3

# Code của nhóm: /opt/app chứa jobs/ và libs/; PYTHONPATH để `import jobs.<module>` và `scamradar_core`
COPY jobs /opt/app/jobs
COPY libs /opt/app/libs
COPY data/reference/brands.yaml /opt/app/data/reference/brands.yaml
COPY docker/spark/smoke_iceberg.py /opt/app/smoke_iceberg.py
ENV PYTHONPATH=/opt/app:/opt/app/libs

USER 185
