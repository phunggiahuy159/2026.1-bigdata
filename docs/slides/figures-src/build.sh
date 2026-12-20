#!/usr/bin/env bash
# Redraw the figures of the defense slides into ../latex/figures (PDF charts and diagrams, PNG crops).
# Needs Graphviz (the dot command) and a Python with diagrams, matplotlib and pillow:
#   pip install diagrams matplotlib pillow
# The charts use TeX Gyre Heros from the TeX installation (found with kpsewhich) when it is there.
set -euo pipefail
cd "$(dirname "$0")"
PY=${PYTHON:-python3}
"$PY" charts.py
"$PY" slide_diagrams.py
"$PY" crops.py
echo "done: ../latex/figures/sl-*.{pdf,png}"
