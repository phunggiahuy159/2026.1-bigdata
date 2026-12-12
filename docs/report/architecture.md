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
 Airflow [not built]: batch jobs are run        |  reads MongoDB and Redis  |
 by hand; Trino [not built]                     +---------------------------+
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
| Platform | kind, Helm, Spark Operator, image `bigd/spark:3.5.9-2`, CI | `deploy/`, `docker/`, `.github/` |

## Rules that hold the design together

- Key for domains is the registered domain (eTLD+1); time is UTC in milliseconds; `score` is 0-100 with `reasons[]`.
- MongoDB `domains`: speed fields are written by `stream_detect`, batch fields by the batch layer; a batch score overwrites the speed score when it exists.
- Streaming jobs have their own checkpoint on MinIO and write to sinks that tolerate a replayed batch. Batch jobs take a date range and rewrite whole partitions.
- Spark jobs get the catalog (`lakekeeper`, `spark.sql.defaultCatalog`) and S3 settings from the `sparkConf` of each SparkApplication; the shared image carries only pinned jars and the repository code on `PYTHONPATH`.
- Suspicious domains are never opened or fetched; only the Safe Browsing API is queried, from `labeling/`.

## Resources

Planned requests for the platform are 5.25 CPU and 16.9 GiB RAM (`deploy/services.yaml`), inside a 26 GiB budget. One measurement on 12 December 2026 with the speed layer running: the kind node used 9.2 GiB, the host 15 GiB of 30 GiB. Details and what to stop before a batch run: `deploy/README.md`.
