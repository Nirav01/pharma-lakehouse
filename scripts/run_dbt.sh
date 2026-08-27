#!/usr/bin/env bash
# Run dbt against the Delta lakehouse.
#
#   bash scripts/run_dbt.sh deps
#   bash scripts/run_dbt.sh build
#   bash scripts/run_dbt.sh test
#   bash scripts/run_dbt.sh docs generate
#
# dbt lives in its own virtualenv (~/.venvs/pharma-dbt) rather than alongside
# PySpark. They do not actually conflict today, but dbt-core pins jinja and
# protobuf fairly tightly and I would rather not have a dbt upgrade be able to
# break a Spark job.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/env.sh

DBT_BIN="${HOME}/.venvs/pharma-dbt/bin/dbt"
if [ ! -x "${DBT_BIN}" ]; then
  echo "dbt not installed. Create it with:" >&2
  echo "  python3 -m venv ~/.venvs/pharma-dbt" >&2
  echo "  ~/.venvs/pharma-dbt/bin/pip install 'dbt-core~=1.9.0' 'dbt-duckdb~=1.9.0'" >&2
  exit 1
fi

export DBT_PROFILES_DIR="${REPO_ROOT}/dbt"
mkdir -p "${LAKEHOUSE_ROOT}/dbt" "${LAKEHOUSE_ROOT}/tmp/duckdb"

cd "${REPO_ROOT}/dbt"
exec "${DBT_BIN}" "$@"
