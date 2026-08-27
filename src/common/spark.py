"""Single source of truth for the Spark session.

Every job imports get_spark from here. Nothing builds its own SparkSession,
because a config that drifts between jobs makes the benchmark in section 8
meaningless and makes a failure impossible to attribute.
"""
from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

# Pinned together on purpose. delta-spark 3.2.0 targets Spark 3.5.x; a mismatch
# here surfaces as an opaque NoSuchMethodError deep inside a write.
DELTA_COORD = "io.delta:delta-spark_2.12:3.2.0"

# 16 cores available, so 64 is 4 shuffle partitions per core. Spark's default of
# 200 produces tiny spilled files on a single machine and inflates task overhead.
SHUFFLE_PARTITIONS = "64"


def lakehouse_root() -> Path:
    """Storage root. Kept off /mnt/c because DrvFs throughput would dominate
    every number in the benchmark."""
    return Path(os.environ.get("LAKEHOUSE_ROOT", str(Path.home() / "pharma-data")))


def warehouse_dir() -> Path:
    return Path(os.environ.get("LAKEHOUSE_WAREHOUSE", str(lakehouse_root() / "warehouse")))


def data_dir() -> Path:
    return Path(os.environ.get("LAKEHOUSE_DATA", str(lakehouse_root() / "data")))


def _resolve_java_home() -> str | None:
    """Prefer an explicit JAVA_HOME, else the Temurin 17 that setup_wsl.sh
    unpacks. Spark 3.5 does not support the JDK 21 that is on the host PATH."""
    jh = os.environ.get("JAVA_HOME")
    if jh and Path(jh, "bin", "java").exists():
        return jh
    candidates = sorted(Path.home().glob(".jdks/jdk-17*"))
    if candidates:
        os.environ["JAVA_HOME"] = str(candidates[0])
        return str(candidates[0])
    return None


def get_spark(app_name: str, driver_mem: str | None = None) -> SparkSession:
    """Build (or fetch) the shared session.

    driver_mem defaults to SPARK_DRIVER_MEM, else 8g. WSL2 is capped at 11 GB by
    ~/.wslconfig, so going above 8g here starts trading against the OS page
    cache that the benchmark depends on.
    """
    if _resolve_java_home() is None:
        raise RuntimeError(
            "No JDK 17 found. Run scripts/setup_wsl.sh, then source scripts/env.sh. "
            "Spark 3.5.1 does not support JDK 21."
        )

    driver_mem = driver_mem or os.environ.get("SPARK_DRIVER_MEM", "8g")
    wh = warehouse_dir()
    wh.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", DELTA_COORD)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.driver.memory", driver_mem)
        .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)
        .config("spark.sql.warehouse.dir", str(wh))
        # VACUUM in the benchmark needs to drop files younger than the 7 day
        # default retention. Only safe because nothing reads these tables
        # concurrently; it would be wrong on a shared cluster.
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        # FAERS dates carry their own precision flag (section 4.3). Pinning the
        # session to UTC keeps a load reproducible regardless of host locale,
        # which is the whole point of the audit trail note.
        .config("spark.sql.session.timeZone", "UTC")
        # Ambiguous pre-Gregorian dates should fail loudly, not be silently
        # rebased. Bad FAERS dates are data quality findings, not warnings.
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "EXCEPTION")
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark
