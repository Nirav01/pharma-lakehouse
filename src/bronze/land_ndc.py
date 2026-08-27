"""Land one openFDA NDC Directory snapshot into bronze.

Usage:
    python src/bronze/land_ndc.py --snapshot-date 2026-08-27

This one breaks the "everything is a string" rule slightly, and I want to be
explicit about where and why.

The NDC download is a single JSON document shaped {"meta": ..., "results":
[...]}, not a delimited file. Spark can read that with multiLine, but it cannot
split a single JSON object across tasks, so the whole thing goes through one
core. It is only ~137k records, so instead I stream it once with Python's json
module and write newline-delimited JSON, which Spark then reads in parallel and
which is a far friendlier thing to keep on disk.

Nested fields (openfda identifiers, packaging, active ingredients) are kept as
JSON strings rather than being flattened here. Bronze's job is to preserve what
arrived; deciding how to explode packaging into rows is a silver decision, and
one I would rather make where it is visible.

The partition key is _snapshot_date, which is openFDA's own export_date rather
than the date I happened to download it. Two downloads on different days can
carry the same export, and naming a snapshot after the download would create a
second snapshot with identical content - which would then produce a completely
fake SCD2 change in dim_drug.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F

from src.common.io import new_batch_id, row_hash, table_path, write_delta_partition
from src.common.metrics import record
from src.common.spark import data_dir, get_spark

PARTITION_KEY = "_snapshot_date"

# Kept as JSON text rather than exploded. See the module docstring.
NESTED = ("openfda", "packaging", "active_ingredients", "pharm_class")


def to_jsonl(zip_path: Path, out_path: Path) -> int:
    """Flatten the openFDA export into newline-delimited JSON.

    Returns the record count. Written once and cached on disk, because the
    conversion is pure and re-running the bronze job should not redo it.
    """
    if out_path.exists():
        with out_path.open("r", encoding="utf-8") as fh:
            return sum(1 for _ in fh)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as zf:
        member = next(m for m in zf.namelist() if m.endswith(".json"))
        with zf.open(member) as fh:
            doc = json.load(fh)

    results = doc.get("results", [])
    with out_path.open("w", encoding="utf-8") as out:
        for rec in results:
            flat = {}
            for k, v in rec.items():
                if k in NESTED or isinstance(v, (dict, list)):
                    flat[k] = json.dumps(v, separators=(",", ":"))
                else:
                    flat[k] = None if v is None else str(v)
            out.write(json.dumps(flat, separators=(",", ":")) + "\n")
    return len(results)


def manifest_hash(filename: str) -> str:
    manifest = Path(__file__).resolve().parents[2] / "data" / "_manifest.csv"
    if manifest.exists():
        with manifest.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if row["filename"] == filename:
                    return row["sha256"]
    return "UNKNOWN"


def discover_snapshots() -> list[str]:
    root = data_dir() / "ndc"
    if not root.is_dir():
        return []
    return sorted(p.name.split("=", 1)[1] for p in root.glob("snapshot_date=*"))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--snapshot-date", help="default: every snapshot on disk")
    args = ap.parse_args()

    snapshots = [args.snapshot_date] if args.snapshot_date else discover_snapshots()
    if not snapshots:
        print("no NDC snapshots on disk - run ingest/download_ndc.py first",
              file=sys.stderr)
        return 1

    spark = get_spark("bronze_ndc")
    batch_id = new_batch_id("ndc_")
    print(f"bronze NDC, snapshots: {snapshots}")

    for snap in snapshots:
        snap_dir = data_dir() / "ndc" / f"snapshot_date={snap}"
        zips = sorted(snap_dir.glob("*.json.zip"))
        if not zips:
            print(f"  [{snap}] no zip found - skipped")
            continue

        jsonl = snap_dir / "ndc.jsonl"
        n_records = to_jsonl(zips[0], jsonl)

        raw = spark.read.json(str(jsonl))
        business_cols = [c for c in raw.columns]

        df = (
            raw
            .select([F.col(c).cast("string").alias(c) for c in business_cols])
            .withColumn("_source_system", F.lit("openfda_ndc"))
            .withColumn("_source_file", F.lit(zips[0].name))
            .withColumn("_file_hash", F.lit(manifest_hash(zips[0].name)))
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_load_ts", F.current_timestamp())
            .withColumn("_row_hash", row_hash(business_cols))
            .withColumn(PARTITION_KEY, F.lit(snap))
        ).cache()

        n_rows = df.count()
        tgt = table_path("bronze", "ndc")
        write_delta_partition(df, tgt, PARTITION_KEY, snap, merge_schema=True)

        print(f"  [{snap}] {n_rows:,} rows, {len(business_cols)} columns "
              f"(json declared {n_records:,})")
        record(
            spark,
            run_id=batch_id, layer="bronze", stage="land",
            table_name="ndc", partition_scope=f"{PARTITION_KEY}={snap}",
            values={
                "rows_total": n_rows,
                "json_records": n_records,
                "column_count": len(business_cols),
            },
            detail={"columns": business_cols, "source_file": str(zips[0])},
        )
        df.unpersist()

    if len(snapshots) < 2:
        print("\nonly one snapshot so far. dim_drug SCD2 needs a second one -")
        print("re-run ingest/download_ndc.py once real time has passed.")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
