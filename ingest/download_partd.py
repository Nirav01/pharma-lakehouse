"""Medicare Part D extracts from data.cms.gov.

Three datasets, all annual:

  by Provider and Drug  -> fact_prescriber_drug_year  (~25M rows/year)
  Spending by Drug      -> fact_drug_spend_year, and the manufacturer names
  by Geography and Drug -> dim_geography

Read section 13.4 before describing any of this. CMS aggregates these before
publication: the prescriber file is one row per NPI per drug per year, not one
row per claim. Claim-level Part D data is not public. Calling the resulting
table fact_prescription_claim would be a lie about its grain.

Two data quality notes that are design input, not trivia:

  * Tot_Benes is suppressed where the count is 1-10. Those nulls are deliberate
    disclosure control, not missing data, and DQ06 exempts the column.
  * URLs are resolved from the CMS catalogue at runtime rather than hardcoded,
    because CMS moves the files under a new UUID path on every release year.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingest.manifest import fetch  # noqa: E402

CATALOGUE = "https://data.cms.gov/data.json"
SOURCE = "cms_partd"

DATASETS = {
    "prescriber_drug": "Medicare Part D Prescribers - by Provider and Drug",
    "spending": "Medicare Part D Spending by Drug",
    "geography_drug": "Medicare Part D Prescribers - by Geography and Drug",
}


def resolve(title: str, data_year: int) -> tuple[str, str]:
    """Find the CSV distribution for one dataset and data year.

    Matching is on the DY token inside the filename (DY24 = data year 2024)
    rather than on the distribution's own title, because the titles carry
    inconsistent dates: the prescriber file says 2024-12-01 for DY24 while the
    spending file says 2024-01-01 for the same year.
    """
    cat = requests.get(CATALOGUE, timeout=120)
    cat.raise_for_status()
    datasets = cat.json()["dataset"]

    entry = next((d for d in datasets if d.get("title") == title), None)
    if entry is None:
        raise LookupError(f"dataset not in CMS catalogue: {title!r}")

    token = f"DY{data_year % 100:02d}"
    for dist in entry.get("distribution", []):
        if dist.get("format") != "CSV":
            continue
        url = dist.get("downloadURL") or ""
        if re.search(token, url, flags=re.IGNORECASE):
            return url, dist.get("title", "")

    available = sorted({m.group(0).upper()
                        for d in entry.get("distribution", [])
                        for m in [re.search(r"DY\d{2}", d.get("downloadURL") or "", re.I)]
                        if m})
    raise LookupError(f"{title!r}: no CSV for {token}. Available: {available}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--year", type=int, default=2024, help="data year, e.g. 2024")
    ap.add_argument("--datasets", default="all",
                    help="comma separated: " + ",".join(DATASETS) + ", or all")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    keys = list(DATASETS) if args.datasets == "all" else \
        [k.strip() for k in args.datasets.split(",")]

    print(f"Medicare Part D, data year {args.year}\n")
    failures = []
    for key in keys:
        title = DATASETS[key]
        print(f"[{key}] {title}")
        try:
            url, dist_title = resolve(title, args.year)
        except LookupError as exc:
            print(f"  SKIP: {exc}")
            failures.append(key)
            continue
        print(f"  distribution: {dist_title}")
        fetch(url, source=f"{SOURCE}_{key}",
              subdir=f"partd/{key}/data_year={args.year}", force=args.force)

    print(f"\ndone: {len(keys) - len(failures)} of {len(keys)} datasets")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
