"""Delta read/write helpers.

The one idea worth understanding here is partition-scoped overwrite. Every job
in this repo writes with mode("overwrite") plus replaceWhere pinned to the exact
partition it was asked to process. Rerunning 2023Q1 rewrites 2023Q1 and leaves
the other seven quarters untouched, which is what makes the Airflow tasks in
section 7 safely re-runnable and backfillable.
"""
from __future__ import annotations

import hashlib
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.spark import lakehouse_root

LAYERS = ("bronze", "silver", "gold", "meta")


def table_path(layer: str, name: str) -> str:
    """Filesystem path for a Delta table. Paths, not a metastore, are the source
    of truth; the Thrift metastore in section 6 is a view over these."""
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer!r}, expected one of {LAYERS}")
    return str(lakehouse_root() / "warehouse" / layer / name)


def new_batch_id(prefix: str = "") -> str:
    """Unique per pipeline invocation. Stored on every bronze row so a load can
    be traced back to the run that produced it."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}{stamp}_{uuid.uuid4().hex[:8]}" if prefix else f"{stamp}_{uuid.uuid4().hex[:8]}"


def sha256_file(path: str | Path, chunk: int = 1 << 20) -> str:
    """Streamed so a multi-GB Part D csv does not have to fit in memory."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def row_hash(columns: Iterable[str]):
    """Hash of the business columns, used for exact-duplicate detection that is
    independent of any declared business key. coalesce keeps a NULL from
    collapsing the concatenation and colliding with a genuinely different row."""
    return F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in columns]),
        256,
    )


def write_delta_partition(
    df: DataFrame,
    path: str,
    partition_key: str,
    partition_value: str,
    *,
    merge_schema: bool = False,
    optimize_write: bool = True,
) -> None:
    """Idempotent, partition-scoped write.

    merge_schema is on for bronze because FAERS column sets genuinely drift
    between quarters; it stays off downstream, where a schema change should
    break the build rather than quietly widen a table.
    """
    if partition_key not in df.columns:
        raise ValueError(f"partition key {partition_key!r} is not a column on the frame")

    writer = (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{partition_key} = '{partition_value}'")
        .partitionBy(partition_key)
    )
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    if optimize_write:
        # Delta's adaptive shuffle before write; keeps a small partition from
        # landing as 64 files just because shuffle.partitions is 64.
        writer = writer.option("delta.autoOptimize.optimizeWrite", "true")
    writer.save(path)


def write_delta_full(df: DataFrame, path: str, *, partition_by: str | None = None,
                     merge_schema: bool = False) -> None:
    """Full overwrite, for dimensions small enough that partitioning buys
    nothing and a whole-table rebuild is the honest operation."""
    writer = df.write.format("delta").mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    if merge_schema:
        writer = writer.option("overwriteSchema", "true")
    writer.save(path)


def append_delta(df: DataFrame, path: str, *, partition_by: str | None = None) -> None:
    """Append only. Used for dq_results and the metrics table, which are audit
    trails: rewriting history there would defeat their purpose."""
    writer = df.write.format("delta").mode("append")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(path)


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def delta_exists(spark: SparkSession, path: str) -> bool:
    """True when a Delta transaction log is present. Used by the Airflow
    partition-exists gates in section 7.2."""
    return Path(path, "_delta_log").is_dir()
