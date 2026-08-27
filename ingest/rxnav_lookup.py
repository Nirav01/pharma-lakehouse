"""RxNav approximate matching for FAERS drug names that nothing else resolved.

Usage:
    python ingest/rxnav_lookup.py --input <parquet or csv of unmatched names>
    python ingest/rxnav_lookup.py --terms "STELARA,ustekinumab"

Why RxNav and not RxNorm proper: the full RxNorm release (RXNCONSO.RRF and
friends) sits behind a UMLS Metathesaurus licence. It is free, but it needs
registration and approval, and waiting on that would have blocked the build.
The RxNav REST API serves RxNorm-only endpoints with no licence at all.

Two rules I set myself before writing this:

  1. **Cache everything, forever.** Every response is written to disk keyed by
     the normalised term, and a cached term is never requested again. I will run
     this more than once - after tweaking the cleaning rules, after adding a
     quarter - and without a cache each run would re-hit the API for tens of
     thousands of terms. Negative results are cached too, because "no match" is
     an answer and re-asking will not change it.
  2. **Be a polite client.** This is a free public service run by the NLM. One
     request at a time, a deliberate delay between them, and a hard cap on the
     rate. It would be faster to parallelise and it would also be rude.

Scores are kept, not thresholded here. The threshold is a modelling decision and
it belongs in the silver job where it can be measured and justified, not buried
in the fetch layer.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingest.manifest import download_root  # noqa: E402

API = "https://rxnav.nlm.nih.gov/REST/approximateTerm.json"

# The NLM asks for no more than 20 requests per second. Running at a fifth of
# that leaves plenty of headroom and still gets through tens of thousands of
# terms in a sensible time.
DELAY_S = 0.25
MAX_ENTRIES = 4


def cache_path() -> Path:
    p = download_root() / "rxnav"
    p.mkdir(parents=True, exist_ok=True)
    return p / "approximate_cache.json"


def load_cache() -> dict:
    p = cache_path()
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        # A cache truncated by an interrupted write is worth rebuilding rather
        # than crashing on. The API results are reproducible.
        print("cache unreadable, starting a new one", file=sys.stderr)
        return {}


def save_cache(cache: dict) -> None:
    p = cache_path()
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(cache, indent=0, sort_keys=True), encoding="utf-8")
    tmp.replace(p)          # atomic, so an interrupt cannot corrupt the cache


def lookup(term: str, session: requests.Session) -> dict:
    """One approximateTerm call. Returns candidates, possibly empty."""
    resp = session.get(
        API, params={"term": term, "maxEntries": MAX_ENTRIES}, timeout=30,
    )
    resp.raise_for_status()
    group = (resp.json() or {}).get("approximateGroup") or {}
    candidates = group.get("candidate") or []
    return {
        "term": term,
        "candidates": [
            {
                "rxcui": c.get("rxcui"),
                "score": float(c.get("score", 0) or 0),
                "rank": int(c.get("rank", 0) or 0),
                "name": c.get("name"),
            }
            for c in candidates
        ],
        "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }


def resolve_terms(terms: list[str], flush_every: int = 250) -> dict:
    cache = load_cache()
    todo = [t for t in dict.fromkeys(terms) if t and t not in cache]
    print(f"{len(terms):,} terms in, {len(cache):,} already cached, "
          f"{len(todo):,} to fetch")
    if not todo:
        return cache

    session = requests.Session()
    errors = 0
    for i, term in enumerate(todo, 1):
        try:
            cache[term] = lookup(term, session)
        except requests.RequestException as exc:
            errors += 1
            # Do not cache a transport failure as "no match": that would bake a
            # network blip into the results permanently.
            print(f"  {term!r}: {type(exc).__name__}", file=sys.stderr)
            if errors > 50:
                print("too many errors, stopping early; cache is preserved",
                      file=sys.stderr)
                break
        time.sleep(DELAY_S)
        if i % flush_every == 0:
            save_cache(cache)
            print(f"  {i:,}/{len(todo):,} fetched")

    save_cache(cache)
    matched = sum(1 for t in todo if cache.get(t, {}).get("candidates"))
    print(f"done: {len(todo):,} fetched, {matched:,} with at least one candidate, "
          f"{errors} errors")
    return cache


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input", help="text file, one term per line")
    ap.add_argument("--terms", help="comma separated terms, for a quick test")
    ap.add_argument("--limit", type=int, help="cap how many to fetch this run")
    args = ap.parse_args()

    if args.terms:
        terms = [t.strip() for t in args.terms.split(",") if t.strip()]
    elif args.input:
        terms = [l.strip() for l in Path(args.input).read_text(encoding="utf-8").splitlines()
                 if l.strip()]
    else:
        ap.error("give --input or --terms")

    if args.limit:
        terms = terms[: args.limit]

    resolve_terms(terms)
    print(f"cache: {cache_path()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
