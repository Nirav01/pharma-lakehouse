#!/usr/bin/env bash
# Conform a range of FAERS quarters into silver, one Spark job per quarter.
#
# Order matters here in a way it did not for bronze. silver.faers_demo is
# maintained by a MERGE that keeps the highest caseversion per case, so the
# result is the same whatever order the quarters run in - but running them
# oldest first means the merge does the least work, because later quarters
# mostly supersede rather than insert.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/env.sh

QUARTERS=("$@")
if [ ${#QUARTERS[@]} -eq 0 ]; then
  QUARTERS=(2024Q2 2024Q3 2024Q4 2025Q1 2025Q2 2025Q3 2025Q4 2026Q1)
fi

started=$(date +%s)
for q in "${QUARTERS[@]}"; do
  echo "======================================== ${q}"
  python -u src/silver/clean_faers.py --quarter "${q}" 2>&1 \
    | grep -E '^silver|^  demo|^  deleted|^  silver|^  \[|^    |Error|Exception|Traceback' || true
done
elapsed=$(( $(date +%s) - started ))

echo
echo "silver backfill of ${#QUARTERS[@]} quarters took ${elapsed}s"
