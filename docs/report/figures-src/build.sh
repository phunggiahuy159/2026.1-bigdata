#!/usr/bin/env bash
# Vẽ lại các hình của report vào ../latex/figures (PDF cho LaTeX, PNG để xem nhanh và dùng trong slide).
# Cần: Graphviz (lệnh dot) và Python có diagrams, matplotlib, pillow:
#   pip install diagrams matplotlib pillow
set -euo pipefail
cd "$(dirname "$0")"
PY=${PYTHON:-python3}
for f in lambda techstack dataflow lakehouse topology; do
  "$PY" "$f.py"
done
"$PY" charts.py
echo "done: ../latex/figures/{lambda,techstack,dataflow,lakehouse,topology,chart-latency,chart-batch}.{pdf,png}"
