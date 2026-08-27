#!/usr/bin/env bash
# Land a range of FAERS quarters into bronze, one Spark job per quarter.
#
# One session per quarter rather than one session looping is deliberate: it is
# what Airflow will do (each task is its own spark-submit), so timing this is a
# realistic proxy for the backfill rather than an optimistic one.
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
  python -u src/bronze/land_faers.py --quarter "${q}" 2>&1 \
    | grep -E '^bronze|^  \[|^  TOTAL|Error|Exception|Traceback' || true
done
elapsed=$(( $(date +%s) - started ))

echo
echo "bronze backfill of ${#QUARTERS[@]} quarters took ${elapsed}s"
