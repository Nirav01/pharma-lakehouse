"""FAERS quarterly ASCII extracts.

The ASCII zips are used rather than the openFDA JSON API on purpose:

  * they are already relational, so DEMO/DRUG/REAC/OUTC join like tables
  * caseid and caseversion are explicit, which is the deduplication problem
    silver exists to solve (section 4.1)
  * DRUG.drugname is raw reporter free text, which is the normalisation problem
    silver exists to solve (section 4.2)

The JSON API hands you a cleaned, pre-deduplicated view and quietly removes both
of those problems, and with them the reason to build this layer at all.
"""
from __future__ import annotations

import argparse
import sys
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingest.manifest import fetch, download_root  # noqa: E402

BASE = "https://fis.fda.gov/content/Exports/faers_ascii_{q}.zip"
SOURCE = "faers"

# Eight consecutive quarters, per section 2.1. Enough volume for an honest row
# count and a long enough span for a monthly aggregate to carry meaning.
DEFAULT_QUARTERS = [
    "2024Q2", "2024Q3", "2024Q4",
    "2025Q1", "2025Q2", "2025Q3", "2025Q4",
    "2026Q1",
]


def expand(spec: str) -> list[str]:
    """Accept 2024Q2 or a 2024Q2..2026Q1 range."""
    if ".." not in spec:
        return [spec.upper()]
    start, end = (s.strip().upper() for s in spec.split("..", 1))

    def idx(q):
        y, qq = int(q[:4]), int(q[5])
        return y * 4 + (qq - 1)

    out = []
    for i in range(idx(start), idx(end) + 1):
        out.append(f"{i // 4}Q{i % 4 + 1}")
    return out


def validate_zip(path: Path) -> int:
    """fis.fda.gov does not send Content-Length, so the manifest's truncation
    check cannot fire. A zip central-directory test is a stronger guarantee
    anyway: it fails on a truncated *or* corrupted download. This is what DQ02
    leans on at the file level.
    """
    if path.stat().st_size < 1024:
        raise IOError(f"{path.name}: implausibly small ({path.stat().st_size} bytes)")
    with path.open("rb") as fh:
        if fh.read(4) != b"PK\x03\x04":
            raise IOError(f"{path.name}: not a zip - fda.gov returns an HTML page "
                          f"for a quarter that does not exist")
    with zipfile.ZipFile(path) as zf:
        bad = zf.testzip()
        if bad is not None:
            raise IOError(f"{path.name}: corrupt member {bad}")
        return len(zf.namelist())


def extract(zip_path: Path, quarter: str) -> Path:
    """Unpack the ASCII/ directory. Spark cannot read inside a zip, so the
    dollar-delimited files have to land on disk before bronze can see them."""
    target = download_root() / "faers" / f"quarter={quarter}"
    target.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(zip_path) as zf:
        # ASCII/ holds the seven relational tables. Deleted/ holds a list of
        # case IDs that FDA has withdrawn since the last quarter, and it is
        # easy to miss because it sits outside ASCII/ and is not mentioned
        # alongside the other tables. It matters: those cases should not survive
        # into the fact table, and a dedup that keeps the latest version of a
        # case FDA has since deleted is confidently wrong.
        members = [m for m in zf.namelist()
                   if m.upper().endswith(".TXT")
                   and (m.upper().startswith("ASCII/") or m.upper().startswith("DELETED/"))]
        if not members:
            # A few quarters ship the folder in lower case or nested.
            members = [m for m in zf.namelist() if m.upper().endswith(".TXT")]
        for m in members:
            # Flatten and normalise: DEMO24Q2.txt -> demo.txt, so bronze does
            # not need a per-quarter filename rule.
            stem = Path(m).stem.upper()
            table = "".join(ch for ch in stem if ch.isalpha())
            for suffix in ("Q",):
                table = table.split(suffix)[0] if table.endswith(suffix) else table
            table = table.rstrip("0123456789").lower()
            out = target / f"{table}.txt"
            if out.exists():
                continue
            with zf.open(m) as src, out.open("wb") as dst:
                dst.write(src.read())
    return target


def _download_one(q: str, force: bool) -> tuple[str, dict]:
    row = fetch(BASE.format(q=q.lower()), source=SOURCE,
                filename=f"faers_ascii_{q.lower()}.zip", subdir="faers/_zips",
                force=force, progress=False)
    return q, row


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--quarters", default="..".join([DEFAULT_QUARTERS[0], DEFAULT_QUARTERS[-1]]),
                    help="e.g. 2024Q2..2026Q1 or a single 2025Q3")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--no-extract", action="store_true")
    # fis.fda.gov throttles hard per connection: one stream sustains about
    # 28 KB/s, four in parallel sustain about 80 KB/s in aggregate. Four is a
    # deliberate ceiling - this is a public bulk endpoint, not a target.
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()

    quarters = expand(args.quarters)
    print(f"FAERS quarterly ASCII extracts: {len(quarters)} quarters "
          f"{quarters[0]}..{quarters[-1]}, {args.workers} parallel streams")
    print("fis.fda.gov is slow. Downloads resume from disk if interrupted.")
    print("", flush=True)

    rows: dict[str, dict] = {}
    failures: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(_download_one, q, args.force): q for q in quarters}
        for fut in as_completed(futures):
            q = futures[fut]
            try:
                _, row = fut.result()
                rows[q] = row
                print(f"[{q}] downloaded {int(row['bytes']):,} bytes "
                      f"sha {row['sha256'][:12]}...", flush=True)
            except Exception as exc:  # noqa: BLE001
                failures[q] = f"{type(exc).__name__}: {exc}"
                print(f"[{q}] FAILED: {exc}", flush=True)

    # Extraction is serial and after the fact: it is CPU and disk bound, so
    # overlapping it with the network-bound downloads buys nothing.
    for q in sorted(rows):
        row = rows[q]
        n = validate_zip(Path(row["local_path"]))
        if args.no_extract:
            print(f"[{q}] zip ok ({n} members)", flush=True)
            continue
        out_dir = extract(Path(row["local_path"]), q)
        files = sorted(f.name for f in out_dir.glob("*.txt"))
        mb = sum(f.stat().st_size for f in out_dir.glob("*.txt")) / 1048576
        print(f"[{q}] zip ok ({n} members), extracted {len(files)} tables "
              f"({mb:,.0f} MB): {files}", flush=True)

    print("")
    print(f"done: {len(rows)} ok, {len(failures)} failed")
    for q, e in sorted(failures.items()):
        print(f"  {q}: {e}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
