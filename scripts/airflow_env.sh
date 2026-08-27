#!/usr/bin/env bash
# Airflow environment. Source this, or use it via scripts/run_airflow.sh.
#
# AIRFLOW_HOME lives on ext4 next to the lakehouse rather than in the repo, for
# the same reason data/ does: Airflow writes a SQLite database and a lot of logs,
# and neither belongs in git or on a 9p filesystem.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

export AIRFLOW_HOME="${HOME}/pharma-data/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="${REPO_ROOT}/airflow/dags"

# Example DAGs off. With 40-odd tutorial DAGs loaded, the three that matter are
# impossible to find and the scheduler wastes its time parsing the rest.
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# SequentialExecutor with SQLite, deliberately. This machine runs one Spark
# driver at a time by necessity - an 8g driver against an 11g cap leaves no room
# for a second - so parallelism in the executor would buy nothing and cost a
# Postgres container. Documented as a limitation rather than presented as a
# production topology.
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///${AIRFLOW_HOME}/airflow.db"

# Tasks shell out to spark-submit and can legitimately run for many minutes.
export AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT=120
export AIRFLOW__CORE__DEFAULT_TASK_EXECUTION_TIMEOUT=7200

export AIRFLOW__WEBSERVER__EXPOSE_CONFIG=True
export AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT=True

export PATH="${HOME}/.venvs/pharma-airflow/bin:${PATH}"
