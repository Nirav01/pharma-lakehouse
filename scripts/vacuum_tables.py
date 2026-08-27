"""Reclaim space from superseded Delta files.

Usage:
    python scripts/vacuum_tables.py --dry-run
    python scripts/vacuum_tables.py --retain-hours 0

Every Delta write leaves the files it replaced on disk so that time travel and
concurrent readers keep working. That is the point of the transaction log, and
it is also why `silver.faers_demo` reached 3.1 GB while holding 2.8 million
rows: it is maintained by a MERGE run once per quarter, and I rebuilt the gold
facts several times while getting the grain right.

VACUUM deletes files no longer referenced by the current version.

## What this costs, stated plainly

**VACUUM destroys time travel for anything older than the retention window.**
After running with `--retain-hours 0`, `DESCRIBE HISTORY` still lists the old
versions but the files they point at are gone, so reading them fails. That is a
real reduction in the audit trail, and `retentionDurationCheck` is disabled in
this project's Spark config specifically so that a zero-hour retention is even
allowed.

On a shared cluster this would be wrong twice over: a concurrent reader holding
an older snapshot would have its files deleted underneath it, and the default
seven-day retention exists precisely to prevent that. It is safe here only
because nothing else reads these tables while it runs.

In a regulated setting this is exactly the kind of convenience that would need
justifying or removing - noted in docs/lineage_audit_note.md rather than left
implicit.
"""
from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from delta.tables import DeltaTable

from src.common.spark import get_spark, lakehouse_root

LAYERS = ("bronze", "silver", "gold", "meta")


def dir_size_mb(path: Path) -> float:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 1048576


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--retain-hours", type=float, default=0.0)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--layers", default=",".join(LAYERS))
    args = ap.parse_args()

    spark = get_spark("vacuum", driver_mem="4g")
    root = lakehouse_root() / "warehouse"

    total_before = total_after = 0.0
    rows = []

    for layer in [l.strip() for l in args.layers.split(",")]:
        layer_dir = root / layer
        if not layer_dir.is_dir():
            continue
        for table_dir in sorted(layer_dir.iterdir()):
            if not (table_dir / "_delta_log").is_dir():
                continue
            before = dir_size_mb(table_dir)
            total_before += before
            if not args.dry_run:
                DeltaTable.forPath(spark, str(table_dir)).vacuum(args.retain_hours)
            after = dir_size_mb(table_dir)
            total_after += after
            rows.append((f"{layer}.{table_dir.name}", before, after, before - after))

    width = max(len(r[0]) for r in rows) if rows else 20
    print(f"\n{'table':<{width}}  {'before MB':>11}  {'after MB':>11}  {'freed MB':>10}")
    for name, before, after, freed in sorted(rows, key=lambda r: -r[3]):
        print(f"{name:<{width}}  {before:>11,.0f}  {after:>11,.0f}  {freed:>10,.0f}")

    print(f"\n{'TOTAL':<{width}}  {total_before:>11,.0f}  {total_after:>11,.0f}  "
          f"{total_before - total_after:>10,.0f}")
    if args.dry_run:
        print("\n(dry run - nothing was deleted)")
    else:
        print(f"\nreclaimed {(total_before - total_after)/1024:.2f} GB")
        print("time travel to versions older than the retention window is now gone")

    free = shutil.disk_usage(str(root)).free / 1073741824
    print(f"free space on the lakehouse volume: {free:,.1f} GB")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
