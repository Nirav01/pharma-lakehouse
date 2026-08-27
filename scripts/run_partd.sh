#!/usr/bin/env bash
# Land and conform Part D for one or more data years.
#
#   bash scripts/run_partd.sh              # 2023 and 2024
#   bash scripts/run_partd.sh 2024         # just one year
#   bash scripts/run_partd.sh --silver-only 2024
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/env.sh

STAGE=both
if [ "${1:-}" = "--silver-only" ]; then STAGE=silver; shift; fi
if [ "${1:-}" = "--bronze-only" ]; then STAGE=bronze; shift; fi

YEARS=("$@")
if [ ${#YEARS[@]} -eq 0 ]; then
  YEARS=(2023 2024)
fi

started=$(date +%s)
for y in "${YEARS[@]}"; do
  echo "======================================== Part D ${y}"
  if [ "${STAGE}" != "silver" ]; then
    python -u src/bronze/land_partd.py --year "${y}" 2>&1 \
      | grep -aE '^bronze|^  \[|Error|Exception|Traceback' || true
  fi
  if [ "${STAGE}" != "bronze" ]; then
    python -u src/silver/clean_partd.py --year "${y}" 2>&1 \
      | grep -aE '^silver|^  \[|^       |Error|Exception|Traceback' || true
  fi
done
elapsed=$(( $(date +%s) - started ))

echo
echo "Part D ${STAGE} for ${#YEARS[@]} year(s) took ${elapsed}s"
