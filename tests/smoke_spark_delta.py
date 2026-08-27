"""Platform smoke test.

Exercises exactly the Delta features the build depends on: a partition-scoped
idempotent write, time travel, DESCRIBE HISTORY, OPTIMIZE with Z-order, and
Arrow conversion. If this passes, the environment is sound.
"""
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from delta.tables import DeltaTable

from src.common.spark import get_spark, lakehouse_root
from src.common.io import write_delta_partition, read_delta

def main() -> int:
    spark = get_spark("smoke", driver_mem="2g")
    print(f"spark {spark.version} | java ok | delta loaded")

    path = str(lakehouse_root() / "warehouse" / "_smoke" / "t")
    shutil.rmtree(path, ignore_errors=True)

    df = (spark.range(0, 20000)
          .withColumn("q", F.when(F.col("id") % 2 == 0, F.lit("2023Q1")).otherwise(F.lit("2023Q2")))
          .withColumn("v", F.col("id") * 2))

    # two partitions written independently
    write_delta_partition(df.filter("q='2023Q1'"), path, "q", "2023Q1")
    write_delta_partition(df.filter("q='2023Q2'"), path, "q", "2023Q2")
    n_all = read_delta(spark, path).count()
    print(f"after two partition writes: {n_all} rows")
    assert n_all == 20000, n_all

    # IDEMPOTENCY: rerun Q1 only. Q2 must be untouched, total unchanged.
    write_delta_partition(df.filter("q='2023Q1'"), path, "q", "2023Q1")
    n_rerun = read_delta(spark, path).count()
    n_q2 = read_delta(spark, path).filter("q='2023Q2'").count()
    print(f"after Q1 rerun: {n_rerun} rows, Q2 still {n_q2}")
    assert n_rerun == 20000 and n_q2 == 10000, (n_rerun, n_q2)

    # TIME TRAVEL
    v0 = spark.read.format("delta").option("versionAsOf", 0).load(path).count()
    print(f"version 0 had {v0} rows (time travel works)")
    assert v0 == 10000, v0

    # AUDIT TRAIL
    dt = DeltaTable.forPath(spark, path)
    hist = dt.history().select("version", "operation").collect()
    print(f"DESCRIBE HISTORY: {len(hist)} versions -> {[ (r['version'], r['operation']) for r in hist ]}")
    assert len(hist) >= 3

    # OPTIMIZE + ZORDER (section 9 benchmark depends on these)
    dt.optimize().executeCompaction()
    dt.optimize().executeZOrderBy("v")
    print("OPTIMIZE + ZORDER ok")

    # ARROW conversion (pandas/pyarrow pin check)
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    pdf = read_delta(spark, path).limit(100).toPandas()
    print(f"toPandas ok: {pdf.shape}")
    assert pdf.shape[0] == 100

    shutil.rmtree(path, ignore_errors=True)
    print("\nALL SMOKE CHECKS PASSED")
    spark.stop()
    return 0

if __name__ == "__main__":
    sys.exit(main())
