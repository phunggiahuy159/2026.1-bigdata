# Data source and ingestion (P2)

All figures: `docs/benchmarks/ingestion.md`, measured on the `bigd` cluster in December 2026.

## Source
Certificate Transparency entries, delivered in CertStream "lite" format. The hosted CertStream.dev feed returned `HTTP 401` on 11 December and closes on 13 December 2026, so the system reads from a self-hosted `certstream-server-rust` (image pinned by digest, `ingestion/k8s/certstream-server.yaml:52`). A collector writes to Kafka `ct.raw` (key = sha256, idempotent producer, `acks=all`, zstd); unparsable records go to `ct.dlq`. Duplicates are accepted at the source and removed downstream by sha256.

## Volume and size
| Quantity | Measured value |
| --- | --- |
| Rate into `ct.raw` | about 320 cert/s (3.5-minute run); 367 cert/s on the hosted feed in a 60 s run |
| Raw JSONL | about 1,457 B/cert (22,114 certs, 60 s run) |
| Kafka on disk (zstd) | about 287 B/cert, about 90 KB/s |
| Bronze Parquet (zstd) | about 126 B/row (55.3 MB for 437 k rows); about 3.5 GB/day at full rate (extrapolated) |
| Inbound network at the server | 2.05 MB/s, about 177 GB/day; about 3 CT entries read per delivered certificate |
| Server / collector | CPU 7% / 1–7% of one core, RAM 25–38 MiB / about 37 MiB |

## Coverage of `.vn`
20 of 22,114 certificates (0.09%) in the 60 s sample had a `.vn` name (17 distinct names). The sample is short and was taken on the hosted feed; the share on the self-hosted source over a full day has not been measured. Tile share by log operator: Let's Encrypt 42%, Google 40%, Microsec 12%, Geomys 4%, IPng 1%.

## Quality at the entrance
First three bronze batches: 600, 232, 184 records (0.9–1.2%) went to the DLQ, all certificates with no names (empty CN and SAN). They are valid data and now go to bronze with an empty `all_domains`; afterwards batches 7–27 had 0 DLQ records. The `ct.raw` schema matched 19,974 of 22,114 records at first (precert poison flag typed as boolean) and 22,114 of 22,114 after the schema fix.

## Operating limits
Collection runs 01:00–07:00 Vietnam time (CronJobs in `ingestion/k8s/collect-schedule.yaml`), about 44 GB/day inbound instead of 177. `ct.raw` is capped at 5.25 GiB (`ingestion/kafka/topics.yaml:18-20`), about 17 hours at full rate. Lessons: `docs/lessons/01-data-ingestion.md`, `docs/lessons/11-fault-tolerance.md`.
