# Report figures

Sources of the figures in `docs/report/latex/figures/`. The LaTeX report includes the PDFs; the PNGs are for
quick viewing and slides.

| Script | Output | Figure in the report |
| --- | --- | --- |
| `lambda.py` | `lambda` | Lambda overview (Section 2) |
| `techstack.py` | `techstack` | Technology stack by layer (Section 2) |
| `dataflow.py` | `dataflow` | Data flow (Section 2) |
| `lakehouse.py` | `lakehouse` | Lakehouse layers and the Airflow DAG (Section 3) |
| `topology.py` | `topology` | Three-VM k3s cluster (Section 3) |
| `charts.py` | `chart-latency`, `chart-batch` | Speed-layer latency, batch step durations (Section 3) |
| `dashboard.py` | `dash-feed`, `dash-campaign`, `dash-domain` | Streamlit dashboard screenshots (Section 3) |

`dashboard.py` is not part of `build.sh`: it needs the Streamlit app running against MongoDB (see
`serving/README.md`) and Playwright with Chromium. It loads only the app's own address and blocks every other
request.

`common.py` holds the shared style: one colour per layer, fonts, nodes with a logo, text boxes, Kafka topics.

## Build

```bash
pip install diagrams matplotlib pillow   # and Graphviz, for the `dot` command
docs/report/figures-src/build.sh
make report
```

The diagrams use [mingrammer/diagrams](https://github.com/mingrammer/diagrams) on top of Graphviz; the charts
use matplotlib. The numbers in `charts.py` are copied from the latency table in `impl-speed.tex` and the batch
table in `impl-batch.tex`; change both together.

## Icons

- Built into the `diagrams` package: Kafka, Spark, Trino, MongoDB, PostgreSQL, Redis, Airflow, Grafana,
  Prometheus, Python, Rust, k3s, Kubernetes, GitHub Actions.
- `icons/`: the GitHub organisation avatars of MinIO, Streamlit, Tailscale, Strimzi and Lakekeeper
  (`https://github.com/<org>.png`), and the Apache Iceberg logo from `iceberg.apache.org`.

Logos belong to their projects and are used only to name the components. `icons/sized/` is a cache that the
scripts rebuild.
