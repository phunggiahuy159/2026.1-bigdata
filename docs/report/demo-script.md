# Demo script (P5 part, about 5 minutes)

Preparation on a clean cluster (laptop or multi-node): the batch score needs a model in `s3a://models/domain_clf/v1`. Copy it from the `bigd` cluster with `make -f jobs/batch_ml/Makefile model-export`, then `KUBECONFIG=<target> make -f jobs/batch_ml/Makefile model-import` (a 50 KiB file, kept outside the repo), then `demo-score DAY=<a day with features>`; or `demo-train` to train on the spot. Details: `docs/deploy/multinode.md`, section "Mô hình cho cụm sạch".

Preparation (before the audience arrives): collection on (`make collect-on`), `stream-detect` running, `serving` pod ready, one `batch_ml score` run done so that `domains` has both `speed` and `batch`. Open the dashboard through `kubectl port-forward -n serving svc/serving 8501:8501`. Never open a domain shown on screen.

| Min | Show | Say |
| --- | --- | --- |
| 0:00 | Page **Feed cảnh báo**, score slider at 50, brand filter | Newest alerts from the speed layer, read from MongoDB `alerts`. Domains are defanged (`hxxps://abc[.]com`) and there is no link to click, by design. |
| 1:00 | Pick a brand, then raise the minimum score | Filtering is done in the MongoDB query (index `recent_alerts`), so it stays fast as alerts grow. |
| 1:45 | Page **Chi tiết cảnh báo** | One alert: score, reasons, full certificate name, and the effective score of the domain (batch overrides speed when present). |
| 2:30 | Page **Gộp điểm speed và batch** | Same domain scored twice: speed rule at issuance, batch model later. The column "Chênh" shows where they disagree; "Chỉ speed" lists domains the batch job has not scored yet. |
| 3:30 | Terminal: `kubectl -n spark get sparkapplication` and the `ML_REPORT` line of the last `batch-ml-train` log | Model v1 (LogisticRegression/GBT, CrossValidator on PR-AUC), saved to `s3a://models`. Honest framing: labels are rule-based, see the benchmark limits. |
| 4:15 | `gold.alert_hourly` rows with `is_spike` (or the spike table in `docs/benchmarks/ml.md`) | Alerts per brand per hour with a rolling z-score; spikes are flagged only after 6 hours of history and at least 5 alerts. |
| 5:00 | Questions | Likely: why not open the sites (safety); why weak labels (cost of manual labels, Safe Browsing key pending); what changes with real labels (metrics become comparable to the P3 rule baseline). |

Fallback if the cluster is slow: run the dashboard on sample data (`SCAMRADAR_DATA=sample`, no MongoDB needed) and show the benchmark file.
