# Problem definition (P5)

Source figures: `docs/report/data-source.md` and `docs/benchmarks/ingestion.md` (P2, measured on the `bigd` cluster, December 2026). Model figures: `docs/benchmarks/ml.md`.

## Problem
Phishing sites that imitate Vietnamese banks, e-wallets and shops usually obtain a TLS certificate before they go live, and every public certificate is logged in Certificate Transparency (CT). Watching the CT stream therefore gives an early signal: a new name such as `hxxps://abc-bank[.]top` (defanged here on purpose) appears hours before victims see it. The system reads that stream, scores each new registered domain against a list of Vietnamese brands, raises an alert within seconds (speed layer), and re-scores everything daily with a model that also uses history and infrastructure (batch layer).

## Why this is a big-data problem
- **Rate.** The self-hosted CT source delivers about 320 certificates per second (3.5-minute measurement; 367 cert/s in a 60-second run on the hosted feed). That is about 27.6 M certificates per day if it ran around the clock (computed: 320 x 86,400).
- **Volume.** Reading CT costs about 2.05 MB/s of inbound traffic (about 177 GB/day) because the server downloads about 3 log entries per delivered certificate. Bronze Parquet is about 126 B/row, about 3.5 GB/day at full rate (extrapolated from minutes of data).
- **Needle in a haystack.** Only 20 of 22,114 certificates (0.09%) in the 60-second sample had a `.vn` name, and the fraction that is phishing is far smaller. In our rule labels, 292 of 177,541 labelled domains (0.16%) are positives (`docs/benchmarks/ml.md`).
- **Two time scales.** An alert must be fast (streaming), while the best evidence (domain age, repeated issuance, shared infrastructure, brand trends) needs days of history (batch). This is the reason for a Lambda design and for merging the two scores in MongoDB.

## Scope
In: certificates for registered domains (eTLD+1), Vietnamese brands listed in `data/reference/brands.yaml`, alerts and a dashboard for analysts. Out: fetching or visiting any suspicious site (we never open a domain from the stream), takedown, content analysis of pages, email or SMS phishing.

## Limits we state openly
- **Weak labels.** Training labels come from rules over the same features the model sees, so metrics measure how well the model reproduces the rules, not accuracy against ground truth. Safe Browsing labels (independent of the features) and a hand-labelled sample with a second annotator are the planned correction; until they exist no precision claim about real phishing is made.
- **Short history.** Collection runs 01:00-07:00 Vietnam time and the batch tables hold few days; a split by time needs at least two feature dates.
- **Defanged display.** The dashboard shows `hxxps://abc[.]com` only and has no clickable link to a suspicious domain.
