#!/usr/bin/env bash
# Source this before running anything:  source scripts/env.sh
#
# Every path here is derived from $HOME, so the file is machine independent and
# safe to commit. scripts/setup_wsl.sh creates everything it points at.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export REPO_ROOT

export JAVA_HOME="$(ls -d ${HOME}/.jdks/jdk-17* 2>/dev/null | head -1)"
if [ -z "${JAVA_HOME}" ]; then
  echo "env.sh: no JDK 17 under ~/.jdks - run scripts/setup_wsl.sh first" >&2
fi
export PATH="${JAVA_HOME}/bin:${PATH}"

# Storage lives on ext4, not on /mnt/c. See docs/architecture.md for why.
export LAKEHOUSE_ROOT="${HOME}/pharma-data"
export LAKEHOUSE_DATA="${LAKEHOUSE_ROOT}/data"
export LAKEHOUSE_WAREHOUSE="${LAKEHOUSE_ROOT}/warehouse"

VENV="${HOME}/.venvs/pharma-lakehouse"
# Driver and executor must agree on the interpreter or Spark fails at task start.
export PYSPARK_PYTHON="${VENV}/bin/python"
export PYSPARK_DRIVER_PYTHON="${VENV}/bin/python"
# shellcheck disable=SC1091
[ -f "${VENV}/bin/activate" ] && source "${VENV}/bin/activate"

export PYTHONPATH="${REPO_ROOT}:${PYTHONPATH:-}"

# Spark writes derby metastore and event logs into the cwd otherwise.
export SPARK_LOCAL_DIRS="${LAKEHOUSE_ROOT}/tmp"
mkdir -p "${SPARK_LOCAL_DIRS}"
