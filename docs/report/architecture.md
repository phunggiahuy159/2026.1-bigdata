# Architecture (P1)

Lambda architecture for detecting phishing sites that impersonate Vietnamese brands, running on a single-node kind cluster (`bigd`) on zenai-cpu1. Versions and resources: `deploy/services.yaml`; deployment order: `deploy/README.md`. Boxes marked `[not built]` were dropped to save resources.

## Data flow

```
 CT logs (public)
      |  read directly (no hosted feed)
      v
 certstream-server-rust --ws--> collector          namespace ingestion, runs 01:00-07:00 VN
                                   |  key = sha256, acks=all, zstd
                                   v
 +------------------------------ Kafka (Strimzi, KRaft, 1 broker) -----------------------------+
 |  ct.raw (6 part.)        ct.dlq (6)                 alerts.v1 (3, key = eTLD+1)               |
 +--------+--------------------^---------------------------^-------------------^---------------+
          |                    |                           |                   |
          |  SPEED LAYER       | bad records               | alerts            | reads alerts
          v                    |                           |                   |
   stream_bronze --------------+                    stream_detect          enrichment (DNS, ASN)
   (Spark Structured Streaming,                     (Spark Structured        short batch job
    exactly-once via snapshot                        Streaming; scores        -> silver.enrichment
    properties query_id+batch_id)                    0-100 + reasons[])
          |                                           |        |
          | append                                    | upsert | counters / top-k with TTL
          v                                           v        v
 +--------------------------------+          +--------------+  +---------+
 | Iceberg on MinIO               |          |  MongoDB     |  |  Redis  |
 | REST catalog: Lakekeeper       |          |  scamradar   |  | volatile|
 | (+PostgreSQL), warehouse bigd  |          |  domains,    |  |  -lru   |
 |                                |          |  alerts,     |  +----+----+
 |  bronze.ct_certs  (days(seen)) |          |  campaigns   |       |
 |  silver.*  gold.*              |          +------+-------+       |
 +----+---------------------^-----+                 ^               |
      |  BATCH LAYER        |                       | batch score   |
      v                     | silver / gold         | overwrites    |
 batch_silver --> batch_features --> batch_graph --> batch_ml        |
 (cert_domains)   (domain_features)  (GraphFrames,   (model, scores)|
      ^                              campaigns)                     |
      |                                                  |          |
 labeling (Safe Browsing API,                            v          v
 hand labels -> silver.labels)                  +---------------------------+
                                                |  Streamlit (serving)      |
 Airflow (DAG scamradar_daily, 01:00 UTC)       |  reads MongoDB and Redis  |
 creates the 7 batch SparkApplications         +---------------------------+
 in order; Trino [not built]

 Prometheus + Grafana (namespace monitoring) scrape the collector (:9100), Spark drivers (:4040)
 and kafka-exporter; dashboard "ScamRadar - vận hành" (10 panels).
```

## Layers

| Layer | Components | Where |
| --- | --- | --- |
| Source | CT logs read by `certstream-server-rust` (image pinned by digest), `collector` | `ingestion/` |
| Transport | Kafka topics `ct.raw`, `ct.dlq`, `alerts.v1` | `ingestion/kafka/topics.yaml`, `contracts/kafka/` |
| Speed | `stream_bronze` (raw to Iceberg, bad records to `ct.dlq`), `stream_detect` (score, alerts, MongoDB speed fields, Redis counters) | `jobs/stream_bronze/`, `jobs/stream_detect/` |
| Batch | `batch_silver`, `batch_features`, `batch_graph` (GraphFrames, `gold.campaigns`), `batch_ml` and `batch_timeseries` (labels, model, scores, time series), enrichment, Iceberg maintenance | `jobs/batch_*/`, `enrichment/` |
| Storage | Iceberg tables on MinIO (`warehouse`, `checkpoints`, `models` buckets) via Lakekeeper; MongoDB for current state; Redis for short-lived counters | `deploy/`, `contracts/iceberg/` |
| Serving | Streamlit app | `serving/` |
| Orchestration | Airflow in one pod (`airflow standalone`, LocalExecutor, replicas 0 by default); DAG `scamradar_daily` runs silver, features, gold, graph, score, campaigns, time series one after another, each as a SparkApplication, and stops if free node RAM drops below 8 GB | `deploy/airflow/`, `orchestration/dags/` |
| Monitoring | Prometheus (2 days retention, no Alertmanager) and Grafana; sources are the collector, Spark drivers with PrometheusServlet, and `kafka-exporter` | `deploy/monitoring/` |
| Platform | kind, Helm, Spark Operator, image `bigd/spark:3.5.9-2`, CI | `deploy/`, `docker/`, `.github/` |

## Rules that hold the design together

- Key for domains is the registered domain (eTLD+1); time is UTC in milliseconds; `score` is 0-100 with `reasons[]`.
- MongoDB `domains`: speed fields are written by `stream_detect`, batch fields by the batch layer; a batch score overwrites the speed score when it exists.
- Streaming jobs have their own checkpoint on MinIO and write to sinks that tolerate a replayed batch. Batch jobs take a date range and rewrite whole partitions.
- Spark jobs get the catalog (`lakekeeper`, `spark.sql.defaultCatalog`) and S3 settings from the `sparkConf` of each SparkApplication; the shared image carries only pinned jars and the repository code on `PYTHONPATH`.
- Suspicious domains are never opened or fetched; only the Safe Browsing API is queried, from `labeling/`.

## Resources

Planned requests for the platform are 5.25 CPU and 16.9 GiB RAM (`deploy/services.yaml`), inside a 26 GiB budget. One measurement on 12 December 2026 with the speed layer running: the kind node used 9.2 GiB, the host 15 GiB of 30 GiB. Measured on 13 December 2026 (cgroup, while running): Airflow 1.1 GiB, Prometheus 58 MiB, Grafana 255 MiB (limit 384 MiB), kafka-exporter 29 MiB; Airflow is off unless needed. Details and what to stop before a batch run: `deploy/README.md`.

## Measured limits of the speed layer

End-to-end latency (certificate in `ct.lat` to alert in `alerts.lat`, test topics only): p50 12 s and p95 17 s at 10 certs/s; p50 17 s and p95 27 s at 30/s; overloaded at 100/s (p50 67 s). One core sustains about 10-30 certs/s while the live feed is about 320/s, so the live job needs more executors. Watermark 1 / 5 / 15 min drops 4.46% / 2.17% / 0.23% of injected late records and holds 70 / 230 / 305 MB of state. Source: `docs/report/speed-layer.md`, `docs/benchmarks/streaming.md`.
