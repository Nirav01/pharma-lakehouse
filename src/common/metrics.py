"""Pipeline metrics, written to a table rather than printed.

Section 11 of my plan is a list of numbers I want to be able to quote, and the
rule I set myself is that none of them goes anywhere near my CV until it can be
regenerated from this table by re-running the pipeline. Printing a duplicate
rate to a terminal that I then close is how you end up with a number you cannot
defend in an interview.

Append only, partitioned by logical_date, same as dq_results. Rewriting history
here would defeat the point.
"""
from __future__ import annotations

import json
from datetime import date, datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType, DoubleType, StringType, StructField, StructType, TimestampType,
)

from src.common.io import append_delta, table_path

SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("run_ts", TimestampType(), False),
    StructField("logical_date", DateType(), True),
    StructField("layer", StringType(), True),
    StructField("stage", StringType(), True),      # e.g. dedup, drug_match
    StructField("table_name", StringType(), True),
    StructField("partition_scope", StringType(), True),
    StructField("metric_name", StringType(), False),
    StructField("metric_value", DoubleType(), True),
    StructField("metric_unit", StringType(), True),  # rows, pct, seconds, bytes
    StructField("detail", StringType(), True),       # json blob for anything else
])


def metrics_path() -> str:
    return table_path("meta", "pipeline_metrics")


def infer_unit(metric_name: str, default: str = "rows") -> str:
    """Work the unit out from the metric name.

    Without this every metric in a call shares one unit, so a batch containing
    rows_total and corrupt_pct records the percentage as a row count. That is
    the kind of small dishonesty that makes a metrics table useless six months
    later, when I no longer remember which columns to distrust.
    """
    name = metric_name.lower()
    for suffix, unit in (
        ("_pct", "pct"), ("_rate", "pct"),
        ("_seconds", "seconds"), ("_ms", "milliseconds"),
        ("_bytes", "bytes"), ("_mb", "megabytes"),
        ("_count", "count"), ("_files", "files"),
    ):
        if name.endswith(suffix):
            return unit
    return default


def record(
    spark: SparkSession,
    *,
    run_id: str,
    layer: str,
    stage: str,
    table_name: str,
    partition_scope: str,
    values: dict[str, float],
    unit: str = "rows",
    logical_date: date | None = None,
    detail: dict | None = None,
) -> None:
    """Write one row per metric.

    Long form rather than wide on purpose: I add metrics as I go, and a wide
    table would need a schema migration every time I thought of a new one.
    """
    now = datetime.now(timezone.utc)
    blob = json.dumps(detail, default=str) if detail else None
    rows = [
        (run_id, now, logical_date, layer, stage, table_name, partition_scope,
         name, float(value) if value is not None else None,
         infer_unit(name, unit), blob)
        for name, value in values.items()
    ]
    df = spark.createDataFrame(rows, schema=SCHEMA)
    append_delta(df, metrics_path(), partition_by="logical_date")

    width = max((len(n) for n in values), default=0)
    for name, value in values.items():
        shown = f"{value:,.4f}".rstrip("0").rstrip(".") if isinstance(value, float) else f"{value:,}"
        print(f"    {name:<{width}}  {shown} {infer_unit(name, unit)}")
