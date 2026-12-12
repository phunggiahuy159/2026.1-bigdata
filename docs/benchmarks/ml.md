# ML benchmark (P5)

Measured on the `bigd` kind cluster, 12 December 2026, jobs `jobs/batch_ml/job.py` (label, train, score), Spark 3.5.9 with driver 1 g and one executor 1 g. Commands and raw `ML_REPORT` line are in the job log of `batch-ml-train`; the model itself is not committed (it lives in `s3a://models/domain_clf/v1`).

## Labels
Source: `silver.domain_features` through the rules in `jobs/batch_ml/autolabel.py` (`labeling/RULES.md`). Safe Browsing labels and the hand-labelled CSV do not exist yet, so every label is a **weak rule label**.

| `label_source` | `label` | Domains |
| --- | --- | --- |
| rule | benign | 177,249 |
| rule | phishing | 292 |

Positives are 0.16% of labelled domains. Domains with a brand match but no secondary signal, or with odd structure only, get no label (like `suspicious`/`skip` in RULES.md).

## Models
Training set: 141,982 labelled domain-days; test set 35,559 (62 positives). **Split mode: `domain_hash`** (about 20% of domains, disjoint from train), because only one feature date (2026-12-12) exists among labelled rows; a split by time needs at least two dates and will be used automatically when they exist. Numbers from the two split modes must not be compared. CrossValidator: 3 folds, metric PR-AUC, grid `regParam` {0.001, 0.01, 0.1} (LR) and `maxDepth` {3, 5} (GBT, 30 iterations); all preprocessing (median imputer, assembler, scaler) is inside the Pipeline.

| Model | Features | PR-AUC | ROC-AUC | Precision @0.5 | Recall @0.5 | Precision@50 |
| --- | --- | --- | --- | --- | --- | --- |
| LogisticRegression | full | 0.997 | 1.000 | 1.000 | 1.000 | 1.00 |
| GBT | full | 1.000 | 1.000 | 1.000 | 1.000 | 1.00 |
| LogisticRegression | no rule signals | 0.379 | 0.848 | 0.929 | 0.210 | 0.50 |

"full" includes `brand_matched`, `keyword_count`, `risky_tld`, `has_confusables`, `brand_distance`: exactly the conditions the labelling rules use. "No rule signals" keeps only structure and certificate behaviour (age, SAN count, entropy, hyphens, digit ratio, ...).

## How to read this
- The near-perfect "full" rows show that the model reproduces the rules, **not** that it detects real phishing. With labels made from the same features, any model can score 1.0. We do not claim these figures as detection accuracy.
- The "no rule signals" row is the more honest estimate of what structure alone gives against rule labels: it finds 13 of 62 positives (recall 0.21) at precision 0.93. It is weak, and it is still a rule-label result.
- 62 test positives is a small test set: one more or fewer positive moves recall by 1.6 points.
- Baseline of P3 (rule score in `scamradar_core`) on the same split is not measured yet. Real comparison needs Safe Browsing or hand labels (planned, see `labeling/RULES.md`).

## Scoring run
`batch_ml score` applies the saved model to the latest feature day, writes `gold.domain_scores` (score = round(probability x 100)) and the `batch` block of MongoDB `domains` by the merge rule in `contracts/mongodb/README.md`. 
Result on 2026-12-12 (model `gbt-v1`, best CrossValidator model by PR-AUC): 282,254 domains scored and written to `gold.domain_scores` and to the `batch` block of `domains`. Driver `memoryOverhead` had to be raised from 384m to 768m for the train step (two `OOMKilled` driver pods before; see Lesson 05-3). The scorer created many batch-only documents in `domains`; a score floor before writing is the next change.

## Time series (`jobs/batch_timeseries`)
Alerts per brand per hour from MongoDB `alerts` (30-day TTL), gaps filled with 0, rolling baseline over the previous 24 hours, spike when z >= 3, count >= 5 and at least 6 hours of history. Run on 2026-12-12 over the last 30 days: 269 brand-hour rows written to `gold.alert_hourly`, **0 spikes**. The alerts cover only the first collection windows, so there is not yet enough history for the 11 November analysis (collection started later); that analysis stays open until older data exists.
