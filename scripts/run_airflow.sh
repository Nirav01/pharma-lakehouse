#!/usr/bin/env bash
# Airflow wrapper: scripts/run_airflow.sh <airflow args...>
#
#   bash scripts/run_airflow.sh db migrate
#   bash scripts/run_airflow.sh dags list
#   bash scripts/run_airflow.sh dags test faers_quarterly 2024-04-01
#   bash scripts/run_airflow.sh standalone
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/airflow_env.sh
exec "${HOME}/.venvs/pharma-airflow/bin/airflow" "$@"
