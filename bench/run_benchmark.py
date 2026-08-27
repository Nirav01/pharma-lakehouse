"""Benchmark four physical layouts of the same gold fact table.

Usage:
    python bench/run_benchmark.py
    python bench/run_benchmark.py --runs 5 --skip-build

| Config | Layout                                              |
|--------|-----------------------------------------------------|
| A      | unpartitioned, no OPTIMIZE, files as written        |
| B      | partitioned by event_month                          |
| C      | B plus OPTIMIZE compaction                          |
| D      | C plus ZORDER BY (drug_key, reporter_country)       |

Three query shapes, chosen because they should behave differently:

  Q1  one month, one drug      - partition pruning should dominate
  Q2  full history, one drug   - partitioning cannot help, the predicate never
                                 touches the partition column, so this is where
                                 Z-order has to earn its keep via file skipping
  Q3  full scan, group by month - a full scan reads everything by definition, so
                                 I expect Z-order to do nothing at all here and
                                 compaction (file count and size) to be what
                                 matters

## Measurement protocol

- Fresh Spark session per configuration, and `spark.catalog.clearCache()`
  between runs.
- N runs per query, first discarded as warm-up, median reported.
- Wall clock **and** bytes scanned and files scanned, pulled from the Spark SQL
  REST API rather than estimated.

## The confound, stated rather than hidden

The OS page cache warms across runs and I cannot control it on a laptop. After
the first read of a table, later reads of the same files come from RAM, so wall
clock flatters every configuration that happens to run later. I discard the
first run and take a median, which reduces it but does not remove it.

**Bytes scanned is the honest metric.** It is a property of the query plan and
the file layout, not of what happened to be cached, and it is reported
alongside every timing. Where the two disagree, believe bytes scanned.

If a configuration shows no improvement, or a negative one, that goes in the
results as-is. A tuned number nobody can reproduce is worth less than a
reproducible negative result.
"""
from __future__ import annotations

import argparse
import csv
import json
import shutil
import statistics
import sys
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.io import delta_exists, read_delta, table_path
from src.common.spark import get_spark, lakehouse_root

RESULTS = Path(__file__).resolve().parent / "results.csv"

CONFIGS = {
    "A": "unpartitioned, no optimize",
    "B": "partitioned by event_month",
    "C": "B + OPTIMIZE compaction",
    "D": "C + ZORDER (drug_key, reporter_country)",
    # E exists to test a hypothesis the A-D results raised, not to pad the table.
    #
    # Z-order skips files using per-file min/max statistics, which only helps
    # when similar values sit near each other. drug_key is xxhash64 of the
    # natural key - deliberately, so the dimension survives a rebuild - and a
    # hash is uniformly distributed by construction. Every file's [min, max]
    # therefore spans almost the whole key space and nothing can be skipped.
    #
    # E Z-orders on product_ndc instead: the natural key, which has real
    # locality. If the hypothesis holds, E beats D on Q2 and the cost of hashed
    # surrogate keys becomes a measured trade-off rather than an assumption.
    "E": "C + ZORDER (product_ndc, reporter_country)",
}

QUERIES = {
    "Q1_month_and_drug": """
        SELECT COUNT(*) AS n, SUM(reaction_count) AS reactions
        FROM   {table}
        WHERE  event_month = '{month}' AND drug_key = {drug}
    """,
    "Q2_all_history_one_drug": """
        SELECT COUNT(*) AS n, COUNT(DISTINCT caseid) AS cases
        FROM   {table}
        WHERE  {drug_predicate}
    """,
    "Q3_full_scan_by_month": """
        SELECT event_month, COUNT(*) AS n,
               SUM(CASE WHEN is_serious THEN 1 ELSE 0 END) AS serious
        FROM   {table}
        GROUP  BY event_month
    """,
}


def bench_path(config: str) -> str:
    return str(lakehouse_root() / "warehouse" / "bench" / f"fact_{config}")


# ------------------------------------------------------------- measurement --
_UNITS = {"B": 1, "KIB": 1024, "MIB": 1024**2, "GIB": 1024**3, "TIB": 1024**4}


def _metric_total(raw) -> str:
    """Pull the total out of a Spark UI metric value.

    A metric read by a single task comes back as a plain "176.2 MiB". One read
    across several tasks comes back as a small report:

        total (min, med, max (stageId: taskId))
        293.2 MiB (0.0 B, 0.0 B, 293.2 MiB (driver))

    Storing that verbatim put multi-line text in the results csv where a number
    belonged, which is how Q2 and Q3 ended up unreadable in the first run.
    """
    text = str(raw).strip()
    if "\n" in text:
        text = text.split("\n")[-1].strip()
    if "(" in text:
        text = text.split("(")[0].strip()
    return text


def _to_bytes(text: str) -> int | str:
    """Normalise "293.2 MiB" to an integer so configs can be compared."""
    parts = str(text).split()
    if len(parts) != 2:
        return ""
    try:
        return int(float(parts[0]) * _UNITS[parts[1].upper()])
    except (ValueError, KeyError):
        return ""


def sql_metrics(spark: SparkSession) -> dict:
    """Pull bytes and files read for the most recent SQL execution.

    Read from the Spark UI's own REST API rather than estimated from file sizes,
    because the point of the exercise is what the engine actually touched after
    partition pruning and file skipping - not what is on disk.
    """
    try:
        ui = spark.sparkContext.uiWebUrl
        app = spark.sparkContext.applicationId
        if not ui:
            return {}
        # uiWebUrl, not a hardcoded localhost. Inside WSL the driver binds to the
        # interface address (10.255.255.254 here), and localhost does not reach it.
        url = f"{ui}/api/v1/applications/{app}/sql?length=1000&offset=0"
        with urllib.request.urlopen(url, timeout=15) as resp:
            data = json.loads(resp.read())
        if not data:
            return {}

        # Picking the execution is the fiddly part, and I got it wrong twice.
        #
        # First attempt used length=1&offset=0, which returns the *first*
        # execution the application ever ran - so every query in a config
        # reported identical bytes, describing a completely different query.
        #
        # Second attempt took the highest id. Also wrong: Delta issues its own
        # "Delta: Filtering files for query" executions around the user query,
        # and those land with higher ids. They carry scan metrics too, but the
        # bytes they report are the transaction log being read, not the table.
        #
        # So: newest first, skip Delta's internal metadata executions, and take
        # the first one that actually reports a file scan.
        for execution in sorted(data, key=lambda e: -e.get("id", -1)):
            if str(execution.get("description", "")).startswith("Delta:"):
                continue
            node_metrics = {}
            for node in execution.get("nodes", []):
                for m in node.get("metrics", []):
                    node_metrics.setdefault(m["name"], m["value"])
            if "size of files read" not in node_metrics:
                continue
            out = {"execution_id": execution.get("id")}
            for key, label in (("size of files read", "bytes_read"),
                               ("number of files read", "files_read"),
                               ("number of output rows", "rows_output")):
                if key in node_metrics:
                    out[label] = _metric_total(node_metrics[key])
            if "bytes_read" in out:
                out["bytes_read_num"] = _to_bytes(out["bytes_read"])
            return out
        return {}
    except Exception:                       # noqa: BLE001
        # The REST API is a convenience, not a dependency. A missing metric
        # should degrade the report, not abort the benchmark.
        return {}


def file_stats(spark: SparkSession, path: str) -> dict:
    """Files and bytes in the CURRENT table version, from the Delta log.

    Counting *.parquet on disk is wrong here and wrong in a direction that
    inverts the result. OPTIMIZE does not delete the files it compacts - it
    tombstones them in the transaction log and leaves them on disk until VACUUM.
    So counting files on disk showed compaction *increasing* the file count from
    4,649 to 5,066 and the size from 358 MB to 659 MB, which is the exact
    opposite of what compaction does.

    DESCRIBE DETAIL reports what the current version actually references.
    """
    row = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0]
    n_files, total = row["numFiles"], row["sizeInBytes"]
    return {
        "file_count": n_files,
        "total_bytes": total,
        "avg_file_mb": round(total / n_files / 1048576, 3) if n_files else 0.0,
    }


# ----------------------------------------------------------------- layouts --
def build_configs(spark: SparkSession, source_path: str) -> None:
    """Materialise all four layouts from the same source fact."""
    src = read_delta(spark, source_path)
    n = src.count()
    print(f"source fact: {n:,} rows")

    for config in CONFIGS:
        path = bench_path(config)
        shutil.rmtree(path, ignore_errors=True)

    print("  building A (unpartitioned, as written)")
    src.write.format("delta").mode("overwrite").save(bench_path("A"))

    print("  building B (partitioned by event_month)")
    (src.write.format("delta").mode("overwrite")
     .partitionBy("event_month").save(bench_path("B")))

    print("  building C (B + OPTIMIZE)")
    (src.write.format("delta").mode("overwrite")
     .partitionBy("event_month").save(bench_path("C")))
    DeltaTable.forPath(spark, bench_path("C")).optimize().executeCompaction()

    print("  building D (C + ZORDER)")
    (src.write.format("delta").mode("overwrite")
     .partitionBy("event_month").save(bench_path("D")))
    dt = DeltaTable.forPath(spark, bench_path("D"))
    dt.optimize().executeCompaction()
    dt.optimize().executeZOrderBy("drug_key", "reporter_country")

    print("  building E (C + ZORDER on the natural key)")
    (src.write.format("delta").mode("overwrite")
     .partitionBy("event_month").save(bench_path("E")))
    dte = DeltaTable.forPath(spark, bench_path("E"))
    dte.optimize().executeCompaction()
    dte.optimize().executeZOrderBy("product_ndc", "reporter_country")


def pick_parameters(spark: SparkSession, source_path: str) -> tuple[str, int, str]:
    """Choose a month and a drug that actually have data.

    Hardcoding these would make the benchmark silently meaningless the moment
    the data changed - a query matching zero rows is fast in every layout.
    """
    df = read_delta(spark, source_path)
    month = (df.filter("event_month <> 'unknown'")
             .groupBy("event_month").count()
             .orderBy("count", ascending=False).first()["event_month"])
    drug = (df.filter("drug_key <> -1")
            .groupBy("drug_key").count()
            .orderBy("count", ascending=False).first()["drug_key"])
    ndc = (df.filter(F.col("drug_key") == drug)
             .select("product_ndc").first()["product_ndc"])
    print(f"  benchmark parameters: month={month}, drug_key={drug}, product_ndc={ndc}")
    return month, drug, ndc


# -------------------------------------------------------------------- run ---
def run_config(config: str, month: str, drug: int, ndc: str, runs: int) -> list[dict]:
    """A fresh session per configuration, so nothing carries over between them."""
    spark = get_spark(f"bench_{config}", driver_mem="4g")
    path = bench_path(config)
    view = f"bench_{config}"
    read_delta(spark, path).createOrReplaceTempView(view)

    stats = file_stats(spark, path)
    print(f"\n[{config}] {CONFIGS[config]}")
    print(f"     {stats['file_count']} files, "
          f"{stats['total_bytes']/1048576:,.1f} MB total, "
          f"{stats['avg_file_mb']:,.2f} MB average")

    rows = []
    for qname, template in QUERIES.items():
        # Config E is clustered on product_ndc, so its Q2 has to filter on
        # product_ndc for the clustering to be exercised at all. Same rows
        # either way - drug_key is derived from product_ndc - but a predicate
        # on a column the table is not clustered by would test nothing.
        drug_predicate = (f"product_ndc = '{ndc}'" if config == "E"
                          else f"drug_key = {drug}")
        sql = template.format(table=view, month=month, drug=drug,
                              drug_predicate=drug_predicate)
        timings, metrics = [], {}
        # Metrics are read from the run immediately after it executes, so the
        # highest-id execution is unambiguously this query's.
        for i in range(runs + 1):           # +1 warm-up, discarded
            spark.catalog.clearCache()
            t0 = time.perf_counter()
            spark.sql(sql).collect()
            elapsed = time.perf_counter() - t0
            if i == 0:
                continue                    # warm-up
            timings.append(elapsed)
            if not metrics:
                metrics = sql_metrics(spark)

        median = statistics.median(timings)
        rows.append({
            "config": config,
            "layout": CONFIGS[config],
            "query": qname,
            "runs": runs,
            "median_seconds": round(median, 4),
            "min_seconds": round(min(timings), 4),
            "max_seconds": round(max(timings), 4),
            "bytes_read": metrics.get("bytes_read", ""),
            "bytes_read_num": metrics.get("bytes_read_num", ""),
            "files_read": metrics.get("files_read", ""),
            "spark_execution_id": metrics.get("execution_id", ""),
            "file_count": stats["file_count"],
            "total_bytes_on_disk": stats["total_bytes"],
            "avg_file_mb": stats["avg_file_mb"],
        })
        print(f"     {qname:<26} median {median:7.3f}s  "
              f"(min {min(timings):.3f} max {max(timings):.3f})"
              + (f"  read {metrics.get('bytes_read','?')}"
                 f" in {metrics.get('files_read','?')} files"
                 if metrics else "  [metrics unavailable]"))

    spark.stop()
    return rows


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--skip-build", action="store_true")
    args = ap.parse_args()

    source = table_path("gold", "fact_adverse_event_drug")

    setup = get_spark("bench_setup", driver_mem="6g")
    if not delta_exists(setup, source):
        print("gold.fact_adverse_event_drug missing - build gold first",
              file=sys.stderr)
        setup.stop()
        return 1
    if not args.skip_build:
        build_configs(setup, source)
    month, drug, ndc = pick_parameters(setup, source)
    setup.stop()

    all_rows = []
    for config in CONFIGS:
        all_rows.extend(run_config(config, month, drug, ndc, args.runs))

    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    with RESULTS.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(all_rows[0].keys()))
        writer.writeheader()
        writer.writerows(all_rows)

    print(f"\nwritten to {RESULTS}")
    print("\nA vs D, by query:")
    for qname in QUERIES:
        a = next(r for r in all_rows if r["config"] == "A" and r["query"] == qname)
        d = next(r for r in all_rows if r["config"] == "D" and r["query"] == qname)
        speedup = a["median_seconds"] / d["median_seconds"] if d["median_seconds"] else 0
        print(f"  {qname:<26} {a['median_seconds']:6.3f}s -> "
              f"{d['median_seconds']:6.3f}s  ({speedup:.2f}x)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
