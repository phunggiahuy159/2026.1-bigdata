# Image collector CertStream. Build từ gốc repo: docker build -f ingestion/Dockerfile -t bigd/collector:<tag> .
# (make build-collector). Chỉ cần websockets và confluent-kafka; không kèm test hay dữ liệu.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN pip install --no-cache-dir "websockets>=13" "confluent-kafka>=2.5" \
    && useradd --uid 10001 --no-create-home collector
WORKDIR /app
COPY ingestion/__init__.py ingestion/__init__.py
COPY ingestion/certstream ingestion/certstream
USER 10001
EXPOSE 9100
ENTRYPOINT ["python", "-m", "ingestion.certstream"]
