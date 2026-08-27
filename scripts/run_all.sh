#!/usr/bin/env bash
# Run the whole pipeline end to end, in dependency order.
#
#   bash scripts/run_all.sh              # everything
#   bash scripts/run_all.sh --from gold  # skip ingestion and bronze/silver
#
# This is the local equivalent of the Airflow DAGs and exists mostly so the
# whole thing can be reproduced in one command. Airflow is what actually owns
# scheduling, retries, backfill and the per-partition idempotency story; this
# script just runs the same jobs in the same order.
#
# One Spark session per job rather than one long-lived session, deliberately:
# that is what Airflow does (each task is its own process), so the timings here
# are a realistic proxy rather than an optimistic one.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/env.sh

FROM="${2:-all}"
if [ "${1:-}" = "--from" ]; then FROM="${2}"; else FROM="all"; fi

QUARTERS=(2024Q2 2024Q3 2024Q4 2025Q1 2025Q2 2025Q3 2025Q4 2026Q1)
YEARS=(2023 2024)

step() { printf '\n\033[1m=== %s\033[0m\n' "$1"; }
started=$(date +%s)

should_run() {
  case "${FROM}" in
    all)     return 0 ;;
    ingest)  [ "$1" != "" ] && return 0 ;;
    bronze)  [[ "$1" == bronze* || "$1" == silver* || "$1" == gold* || "$1" == dq* || "$1" == dbt* ]] && return 0 ;;
    silver)  [[ "$1" == silver* || "$1" == gold* || "$1" == dq* || "$1" == dbt* ]] && return 0 ;;
    gold)    [[ "$1" == gold* || "$1" == dq* || "$1" == dbt* ]] && return 0 ;;
    dbt)     [[ "$1" == dbt* ]] && return 0 ;;
  esac
  return 1
}

# ------------------------------------------------------------- ingestion ----
if should_run ingest; then
  step "ingest: NDC snapshot"
  python -u ingest/download_ndc.py

  step "ingest: FAERS quarters"
  python -u ingest/download_faers.py --quarters "${QUARTERS[0]}..${QUARTERS[-1]}"

  step "ingest: Part D"
  for y in "${YEARS[@]}"; do python -u ingest/download_partd.py --year "${y}"; done
fi

# ---------------------------------------------------------------- bronze ----
if should_run bronze; then
  step "bronze: NDC"
  python -u src/bronze/land_ndc.py

  step "bronze: FAERS"
  for q in "${QUARTERS[@]}"; do python -u src/bronze/land_faers.py --quarter "${q}"; done

  step "bronze: Part D"
  for y in "${YEARS[@]}"; do python -u src/bronze/land_partd.py --year "${y}"; done

  step "dq: bronze"
  for q in "${QUARTERS[@]}"; do python -u dq/run_checks.py --layer bronze --scope "${q}"; done
fi

# ---------------------------------------------------------------- silver ----
if should_run silver; then
  step "silver: FAERS"
  for q in "${QUARTERS[@]}"; do python -u src/silver/clean_faers.py --quarter "${q}"; done

  step "silver: deduplication summary"
  python -u src/silver/dedup_summary.py

  step "silver: Part D"
  for y in "${YEARS[@]}"; do python -u src/silver/clean_partd.py --year "${y}"; done

  step "silver: drug reference"
  python -u src/silver/drug_reference.py

  step "silver: drug name matching (deterministic passes)"
  python -u src/silver/normalise_drugs.py

  step "silver: RxNav lookup for the residual"
  python -u ingest/rxnav_lookup.py --input "${LAKEHOUSE_DATA}/rxnav/unmatched_terms.txt" || true

  step "silver: drug name matching (with RxNav)"
  python -u src/silver/normalise_drugs.py --rxnav

  step "dq: silver"
  python -u dq/run_checks.py --layer silver
fi

# ------------------------------------------------------------------ gold ----
if should_run gold; then
  step "gold: dimensions"
  python -u src/gold/build_dims.py

  step "gold: dim_drug SCD2"
  python -u src/gold/scd2_dim_drug.py

  step "gold: facts"
  python -u src/gold/build_facts.py

  step "gold: aggregates"
  python -u src/gold/build_aggregates.py

  step "dq: gold"
  python -u dq/run_checks.py --layer gold

  step "dq: exception report"
  python -u dq/exception_report.py
fi

# ------------------------------------------------------------------- dbt ----
if should_run dbt; then
  step "dbt: build and test"
  bash scripts/run_dbt.sh build

  step "dbt: docs"
  bash scripts/run_dbt.sh docs generate
fi

step "metrics scorecard"
python -u scripts/report_metrics.py

elapsed=$(( $(date +%s) - started ))
printf '\npipeline finished in %dm %ds\n' $((elapsed / 60)) $((elapsed % 60))
