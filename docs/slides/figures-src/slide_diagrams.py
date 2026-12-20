"""Architecture diagrams of the slides, drawn by docs/report/figures-src/arch.py.

The report and the slides share one layout and style (sysdiag.py); the slides use the layouts at
their design width (142 mm, the slide text width), so 9.5 pt in the drawing is 9.5 pt on the slide.
Output:
docs/slides/latex/figures/sl-{lambda,ingestion,topology,lakehouse}.pdf.
"""

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "report" / "figures-src"))

import arch  # noqa: E402

OUT = HERE.parent / "latex" / "figures"

if __name__ == "__main__":
    arch.lambda_overview(OUT, "sl-lambda")
    arch.ingestion(OUT, "sl-ingestion")
    arch.topology(OUT, "sl-topology", slide=True)
    arch.lakehouse(OUT, "sl-lakehouse", slide=True)
