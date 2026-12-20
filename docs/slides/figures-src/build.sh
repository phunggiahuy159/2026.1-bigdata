#!/usr/bin/env bash
# Redraw the figures of the defense slides into ../latex/figures (PDF charts and diagrams, PNG crops).
# Needs a Python with matplotlib, pillow and the diagrams package (only for its logos):
#   pip install diagrams matplotlib pillow
# The diagrams come from docs/report/figures-src/arch.py, the same code as the report figures.
# The charts use TeX Gyre Heros from the TeX installation (found with kpsewhich) when it is there.
set -euo pipefail
cd "$(dirname "$0")"
PY=${PYTHON:-python3}
"$PY" charts.py
"$PY" slide_diagrams.py
"$PY" crops.py
echo "done: ../latex/figures/sl-*.{pdf,png}"
