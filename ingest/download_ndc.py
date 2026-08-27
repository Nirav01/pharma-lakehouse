"""openFDA NDC Directory snapshot.

This is the drug reference table and the source of dim_drug. It is deliberately
snapshotted rather than downloaded once: dim_drug is SCD type 2 (section 5.3),
and an SCD2 dimension built from a single snapshot is theatre. Two snapshots
taken weeks apart give genuine observed change with genuine timestamps.

Run this on day one. Everything else in the build can be compressed; elapsed
calendar time cannot.

The RxNorm route was rejected on purpose: RXNCONSO.RRF sits behind a UMLS
Metathesaurus licence. The NDC Directory is fully open and carries the labeler
name that dim_manufacturer needs.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingest.manifest import fetch, download_root  # noqa: E402

INDEX_URL = "https://api.fda.gov/download.json"
SOURCE = "openfda_ndc"


def resolve_partitions() -> tuple[str, list[dict]]:
    """Ask openFDA what the current export looks like.

    export_date is the authoritative as-of date and is what the snapshot is
    named for. Naming a snapshot after the download date would be wrong: two
    downloads on different days can carry the same export.
    """
    meta = requests.get(INDEX_URL, timeout=60)
    meta.raise_for_status()
    ndc = meta.json()["results"]["drug"]["ndc"]
    export_date = ndc.get("export_date") or date.today().isoformat()
    return export_date, ndc["partitions"]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--snapshot-date", help="override the openFDA export_date")
    ap.add_argument("--force", action="store_true", help="re-download even if cached")
    args = ap.parse_args()

    export_date, partitions = resolve_partitions()
    snapshot_date = args.snapshot_date or export_date
    total_records = sum(int(p["records"]) for p in partitions)

    print(f"openFDA NDC Directory")
    print(f"  export_date   : {export_date}")
    print(f"  snapshot_date : {snapshot_date}")
    print(f"  partitions    : {len(partitions)}  records: {total_records:,}")

    subdir = f"ndc/snapshot_date={snapshot_date}"
    rows = []
    for part in partitions:
        url = part["file"]
        rows.append(fetch(url, source=SOURCE, subdir=subdir, force=args.force))

    # Sidecar so the snapshot is self-describing even without the manifest.
    meta_path = download_root() / subdir / "_snapshot_meta.json"
    meta_path.write_text(json.dumps({
        "source": SOURCE,
        "index_url": INDEX_URL,
        "export_date": export_date,
        "snapshot_date": snapshot_date,
        "total_records": total_records,
        "files": [{"filename": r["filename"], "sha256": r["sha256"], "bytes": int(r["bytes"])}
                  for r in rows],
    }, indent=2))

    print(f"\nsnapshot written to {meta_path.parent}")
    existing = sorted(p.name for p in (download_root() / "ndc").glob("snapshot_date=*"))
    print(f"snapshots on disk now: {existing}")
    if len(existing) < 2:
        print("\nNOTE: SCD2 needs a second snapshot. Re-run this script in 2-3 weeks.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
