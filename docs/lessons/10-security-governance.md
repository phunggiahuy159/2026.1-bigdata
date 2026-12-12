# Lessons Learned 10 – Security & Governance

### Lesson 1: Show suspicious domains as text, and test that nothing can be clicked
**Problem Description** – The dashboard lists domains taken from certificates of probable phishing sites. A link, or markdown that turns a string into a link, would let an analyst open one by mistake.
**Approaches Tried** – Defanging only at the table level leaves holes: `st.write` and `st.markdown` auto-link URL-like strings, and raw `_id` values appear in selectbox options and JSON blocks.
**Final Solution** – Every domain, nameserver, IP and URL passes `serving/app/defang.py` (`hxxps://abc[.]com`, `192[.]0[.]2[.]1`) in `serving/app/views.py` before a page sees it; pages print with `st.text` instead of `st.write`. `tests/serving/test_app.py` renders every page with Streamlit's AppTest on sample data and on an empty data source and fails if any shown text contains a raw domain, an IP, or `http(s)://`. On the real MongoDB data (about 1,000 alerts and domains at that time) the pages showed 0 raw values and 0 links.
**Key Takeaways** – Defang in one place, close to the data, and test the rendered output, not the helper. Nobody on the team ever fetched a domain from the stream; the only outbound check is the Safe Browsing API client in `labeling/`.

### Lesson 2: Credentials stay out of argv, logs, error messages and the repo
**Problem Description** – The dashboard needs the MongoDB password, and the scorer needs the same URI inside a Spark job. The repository is public.
**Approaches Tried** – `kubectl create secret --from-literal=...` puts the password in the process list; showing the connection error text to users can print the URI.
**Final Solution** – `serving/scripts/serving-secret.sh` copies the values from the existing Secret into a 0600 temporary file and uses `--from-env-file`; a test asserts the script has no `--from-literal`. The app user `scamradar_app` is limited to the `scamradar` database; the dashboard only reads. The page error says `Không đọc được dữ liệu (<ExceptionName>)`, and a test with a failing repository checks that the URI is not on the page. The Spark jobs read `MONGODB_URI` from a Secret in the `spark` namespace with `optional: true`, never from code or manifests.
**Key Takeaways** – Pass secrets through files and Secret references, and report errors by class name. Run the least-privileged user in the app, and make "no password in argv" a test.

### Lesson 3: Say what weak labels can and cannot show
**Problem Description** – With no Safe Browsing key and no hand labels yet, training labels came from rules over the same features the model reads. The first model scored PR-AUC 1.000, which is easy to present as a result.
**Approaches Tried** – Training only on features that the rules do not use as a control.
**Final Solution** – `docs/benchmarks/ml.md` states the labels are rule-based, reports the control (structure-only logistic regression: PR-AUC 0.379, recall 0.21 with 62 test positives), and says that the near-perfect rows measure how well the model reproduces the rules. The split mode (`domain_hash`, because only one feature date existed) is written next to the numbers. Rule labels have their own `label_source = rule` and lower priority than manual and Safe Browsing labels, so real labels replace them without a schema change.
**Key Takeaways** – Report the leak with the metric. A source column on every label is what makes this possible later. Raw Safe Browsing responses, model files and hand-labelled data beyond the small CSV are not committed to the public repository.
