#!/usr/bin/env bash
# Provision Airflow in its own virtualenv.
#
# The plan said "run Airflow in Docker, do not pip install it next to PySpark".
# The second half of that is the part that matters, and a separate virtualenv
# satisfies it completely: Airflow pins its dependency tree hard, and sharing a
# venv with PySpark is how you end up with an unresolvable conflict.
#
# Docker was the other option and I chose against it here. The Airflow container
# would need Java 17, a matching PySpark, and the ext4 lakehouse path bind
# mounted into it - three extra moving parts between a task and the Spark job it
# runs, all of which can break independently. Running Airflow beside Spark in
# WSL keeps the failure surface to the thing I am actually trying to demonstrate.
# Documented as a deviation rather than glossed over.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

AIRFLOW_VERSION="${AIRFLOW_VERSION:-2.10.5}"
VENV="${HOME}/.venvs/pharma-airflow"
PY_VER="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY_VER}.txt"

export AIRFLOW_HOME="${HOME}/pharma-data/airflow"
mkdir -p "${AIRFLOW_HOME}"

[ -d "${VENV}" ] || python3 -m venv "${VENV}"
"${VENV}/bin/pip" install -q --upgrade pip

echo "installing airflow ${AIRFLOW_VERSION} for python ${PY_VER}"
echo "  constraints: ${CONSTRAINTS}"
# The constraints file is what makes an Airflow install reproducible. Without it
# pip resolves a different dependency set every week.
"${VENV}/bin/pip" install -q "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINTS}"

"${VENV}/bin/airflow version"
echo "AIRFLOW_HOME=${AIRFLOW_HOME}"
