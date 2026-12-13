# ML benchmark (P5)

Measured on the `bigd` kind cluster, 12 December 2026, jobs `jobs/batch_ml/job.py` (label, train, score), Spark 3.5.9 with driver 1 g and one executor 1 g. Commands and raw `ML_REPORT` line are in the job log of `batch-ml-train`; the model itself is not committed (it lives in `s3a://models/domain_clf/v1`).

## Labels
Source: `silver.domain_features` through the rules in `jobs/batch_ml/autolabel.py` (`labeling/RULES.md`). Almost every label is a **weak rule label**. Safe Browsing added 3,008 labels (11 positive), see the section "Safe Browsing labels" below; the hand-labelled CSV does not exist yet.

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
- Baseline of P3 (rule score in `scamradar_core`) on the same split is not measured yet. Real comparison needs more independent labels: Safe Browsing gave only 11 positives so far (see below), and hand labels are still planned (see `labeling/RULES.md`).

## Scoring run
`batch_ml score` applies the saved model to the latest feature day, writes `gold.domain_scores` (score = round(probability x 100)) and the `batch` block of MongoDB `domains` by the merge rule in `contracts/mongodb/README.md`. 
Result on 2026-12-12 (model `gbt-v1`, best CrossValidator model by PR-AUC): 282,254 domains scored and written to `gold.domain_scores` and to the `batch` block of `domains`. Driver `memoryOverhead` had to be raised from 384m to 768m for the train step (two `OOMKilled` driver pods before; see Lesson 05-3). The scorer created many batch-only documents in `domains`; a score floor before writing is the next change.

## Time series (`jobs/batch_timeseries`)
Alerts per brand per hour from MongoDB `alerts` (30-day TTL), gaps filled with 0, rolling baseline over the previous 24 hours, spike when z >= 3, count >= 5 and at least 6 hours of history. Run on 2026-12-12 over the last 30 days: 269 brand-hour rows written to `gold.alert_hourly`, **0 spikes**. The alerts in MongoDB cover only the days the collector has run, with no data around 11 November, so the spike analysis for that date is not done and stays open.


## Safe Browsing labels (12 December 2026)
Query: `labeling/sb_label.py`, Lookup API `threatMatches:find`, batches of up to 500 URLs at least 1 s apart. Only the URL string goes to Google's API; no domain was opened, fetched or resolved by us, and the raw responses were not kept (the reduced CSV stays outside the repository). Sample: 8,419 distinct domains that have an alert in MongoDB plus 3,000 domains with a low batch score and no alert (fixed seed).

| Result | Count |
| --- | --- |
| Domains queried | 11,419 |
| Flagged `SOCIAL_ENGINEERING` | 11 (0.10%) |
| Written to `silver.labels` as `safe_browsing` | 3,008 rows: 11 phishing, 2,997 benign (confidence 0.7, weak) |

A domain with an alert that Google does not flag gets **no** label ("not flagged" is not "clean"); only the low-score sample is written as `benign`. Brand-new certificate domains are usually not yet in Google's lists, which is why so few were flagged.

### Does independent labelling reduce the label leak?
Two runs, same pipeline and CrossValidator as above.

| Run | Train labels | Test | Test positives | Result |
| --- | --- | --- | --- | --- |
| Rule only, Safe Browsing held out | rule + official, without the 3,008 SB domains | the SB-labelled domains that have features (3,000 rows) | 3 | GBT: recall 0/3, ROC-AUC 0.33. LR without rule signals: recall 0/3, 27 false positives, ROC-AUC 0.53 |
| Combined labels | rule + official + safe_browsing (142,872 train rows) | domain-hash split, 35,785 rows | 62 | GBT PR-AUC 1.000, precision 0.984 (1 FP), recall 1.0. LR PR-AUC 0.997. LR without rule signals: PR-AUC 0.262, precision 0.80, recall 0.19 |

The LR "full" row of the SB-held-out run was not recorded, so it is not reported.

Reading, without overclaiming:
- **The leak is not fixed.** Safe Browsing added 11 positives to 292 rule positives and 2,997 weak negatives, so the combined training set is almost the rule-labelled one and the combined numbers look like the earlier ones (same split, same near-perfect scores).
- **The one independent signal we have points the wrong way.** Measured against Google's labels, the rule-trained models found none of the 3 positives that have features. This is consistent with "the model reproduces the rules", but 3 positives cannot estimate recall or PR-AUC; no figure from this test should be quoted as detection accuracy.
- In the combined run the SB-labelled part of the test set has 621 rows and **0 positives**, so it cannot discriminate either.
- To get a usable independent test we need more flagged positives: re-query the same domains after a few days (Google lists lag behind new certificates) and add the hand-labelled CSV with a second annotator (`labeling/RULES.md`). Until then the honest statement is the one from the previous section: metrics measure agreement with rules.
