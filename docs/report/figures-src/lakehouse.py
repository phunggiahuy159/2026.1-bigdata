"""Lakehouse figure: bronze/silver/gold tables, the job writing each, the Airflow DAG (arch.py)."""

import arch

arch.lakehouse(arch.REPORT, "lakehouse", arch.REPORT_SCALE, png=True)
