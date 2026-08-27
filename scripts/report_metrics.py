"""Read the metrics table back and print the section 11 scorecard.

Every number in the README comes from here rather than from a terminal I
scrolled past. That is the whole reason `record()` writes to a Delta table
instead of printing: a metric I cannot regenerate is a metric I cannot defend,
and Spark's progress output eats stdout lines anyway.

Usage:
    python scripts/report_metrics.py
    python scripts/report_metrics.py --markdown > docs/metrics.md
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common.io import delta_exists, read_delta, table_path
from src.common.spark import get_spark


def latest_per_metric(df):
    """Keep the most recent value for each (table, scope, metric).

    Re-running a stage appends a new row rather than replacing one, because the
    metrics table is an audit trail. For a scorecard I want the current value,
    so the newest run wins.
    """
    w = F.row_number().over(
        Window.partitionBy("table_name", "partition_scope", "metric_name")
        .orderBy(F.col("run_ts").desc())
    )
    return df.withColumn("_rn", w).filter(F.col("_rn") == 1).drop("_rn")


def fmt(value: float, unit: str) -> str:
    if value is None:
        return "-"
    if unit == "pct":
        return f"{value:.4f}".rstrip("0").rstrip(".") + " %"
    if unit in ("seconds",):
        return f"{value:,.1f} s"
    if value == int(value):
        return f"{int(value):,}"
    return f"{value:,.4f}"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--markdown", action="store_true")
    ap.add_argument("--stage", help="filter to one stage")
    args = ap.parse_args()

    spark = get_spark("report_metrics", driver_mem="2g")
    path = table_path("meta", "pipeline_metrics")
    if not delta_exists(spark, path):
        print("no metrics recorded yet", file=sys.stderr)
        spark.stop()
        return 1

    df = read_delta(spark, path)
    if args.stage:
        df = df.filter(F.col("stage") == args.stage)
    df = latest_per_metric(df)

    rows = (df.select("layer", "stage", "table_name", "partition_scope",
                      "metric_name", "metric_value", "metric_unit")
            .orderBy("layer", "stage", "table_name", "partition_scope", "metric_name")
            .collect())

    if args.markdown:
        print("| layer | stage | table | scope | metric | value |")
        print("|---|---|---|---|---|---|")
        for r in rows:
            print(f"| {r['layer']} | {r['stage']} | `{r['table_name']}` | "
                  f"{r['partition_scope']} | {r['metric_name']} | "
                  f"{fmt(r['metric_value'], r['metric_unit'])} |")
    else:
        current = None
        for r in rows:
            head = (r["layer"], r["stage"], r["table_name"])
            if head != current:
                current = head
                print(f"\n{r['layer']}.{r['stage']}  {r['table_name']}")
            print(f"    {r['partition_scope']:<28} {r['metric_name']:<32} "
                  f"{fmt(r['metric_value'], r['metric_unit'])}")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
