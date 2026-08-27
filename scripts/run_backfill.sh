#!/usr/bin/env bash
# Run and time an Airflow backfill of the FAERS quarterly DAG.
#
#   bash scripts/run_backfill.sh 2024-04-01 2024-07-01     # two quarters
#   bash scripts/run_backfill.sh 2024-04-01 2026-01-01     # all eight
#
# The logical dates are quarter starts. faers_quarterly is scheduled @quarterly
# with catchup=True, so a backfill is simply a range of scheduled runs - there
# is no separate backfill code path, which is the whole point of deriving every
# partition from logical_date rather than from the wall clock.
#
# gold_rebuild is left paused during this. The FAERS DAG ends by triggering it,
# and letting a full gold rebuild run inside the measurement would time
# something other than the per-quarter ingestion path.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/airflow_env.sh

START="${1:-2024-04-01}"
END="${2:-2024-07-01}"
AIRFLOW="${HOME}/.venvs/pharma-airflow/bin/airflow"

echo "backfilling faers_quarterly from ${START} to ${END}"
echo "executor: ${AIRFLOW__CORE__EXECUTOR}"
echo

started=$(date +%s)
"${AIRFLOW}" dags backfill \
  --start-date "${START}" \
  --end-date "${END}" \
  --reset-dagruns --yes \
  --donot-pickle \
  faers_quarterly
rc=$?
elapsed=$(( $(date +%s) - started ))

echo
printf 'backfill finished in %dm %ds (exit %d)\n' $((elapsed / 60)) $((elapsed % 60)) "${rc}"
echo
echo "task instances:"
"${AIRFLOW}" tasks states-for-dag-run faers_quarterly "${START}T00:00:00+00:00" 2>/dev/null || true
