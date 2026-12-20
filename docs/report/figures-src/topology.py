"""Figure 3.x: the three-VM k3s cluster on two laptops (no IP, host or person names; arch.py)."""

import arch

arch.topology(arch.REPORT, "topology", arch.REPORT_SCALE, png=True)
