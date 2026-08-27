#!/usr/bin/env bash
# Provision the WSL2 Ubuntu toolchain for the pharma lakehouse build.
#
# Deliberately sudo-free: the JDK is an extracted Temurin tarball under $HOME
# and the Python environment is a venv, so this script needs no root and makes
# no system-wide change. Re-running it is safe.
set -euo pipefail

JDK_MAJOR=17
JDK_DIR="${HOME}/.jdks"
VENV_DIR="${HOME}/.venvs/pharma-lakehouse"
LAKE_ROOT="${HOME}/pharma-data"

log() { printf '\n=== %s ===\n' "$1"; }

# ---------------------------------------------------------------- Java ------
log "Temurin JDK ${JDK_MAJOR}"
mkdir -p "${JDK_DIR}"
if compgen -G "${JDK_DIR}/jdk-${JDK_MAJOR}*" > /dev/null; then
  echo "already present: $(ls -d ${JDK_DIR}/jdk-${JDK_MAJOR}* | head -1)"
else
  API="https://api.adoptium.net/v3/assets/latest/${JDK_MAJOR}/hotspot?architecture=x64&image_type=jdk&os=linux&vendor=eclipse"
  META=$(curl -fsSL "${API}")
  LINK=$(printf '%s' "${META}" | python3 -c 'import sys,json; print(json.load(sys.stdin)[0]["binary"]["package"]["link"])')
  WANT=$(printf '%s' "${META}" | python3 -c 'import sys,json; print(json.load(sys.stdin)[0]["binary"]["package"]["checksum"])')
  echo "downloading ${LINK}"
  curl -fsSL -o "${JDK_DIR}/jdk.tar.gz" "${LINK}"
  GOT=$(sha256sum "${JDK_DIR}/jdk.tar.gz" | cut -d' ' -f1)
  [ "${WANT}" = "${GOT}" ] || { echo "CHECKSUM MISMATCH: want ${WANT} got ${GOT}"; exit 1; }
  echo "sha256 verified: ${GOT}"
  tar -xzf "${JDK_DIR}/jdk.tar.gz" -C "${JDK_DIR}"
  rm -f "${JDK_DIR}/jdk.tar.gz"
fi
JAVA_HOME="$(ls -d ${JDK_DIR}/jdk-${JDK_MAJOR}* | head -1)"
export JAVA_HOME
"${JAVA_HOME}/bin/java" -version

# -------------------------------------------------------------- Python ------
log "Python virtual environment"
# The venv lives on ext4, not on /mnt/c. DrvFs is slow and does not carry the
# exec bit reliably, which breaks console scripts and Spark's python workers.
mkdir -p "$(dirname "${VENV_DIR}")"
[ -d "${VENV_DIR}" ] || python3 -m venv "${VENV_DIR}"
"${VENV_DIR}/bin/python" -m pip install --upgrade pip setuptools wheel -q

log "Core packages"
"${VENV_DIR}/bin/pip" install -q \
  "pyspark==3.5.1" \
  "delta-spark==3.2.0" \
  pandas pyarrow requests tqdm duckdb pytest pyyaml

# --------------------------------------------------------------- Storage ----
log "Lakehouse storage root"
# data/ and warehouse/ live on ext4 for throughput. The repo keeps symlinks so
# relative paths in the code still resolve, and both are gitignored.
mkdir -p "${LAKE_ROOT}/data" "${LAKE_ROOT}/warehouse"
df -h "${LAKE_ROOT}" | tail -1

log "Versions"
"${VENV_DIR}/bin/python" - <<'PY'
import importlib.metadata as md
for p in ("pyspark", "delta-spark", "pandas", "pyarrow", "duckdb"):
    try:
        print(f"{p:12s} {md.version(p)}")
    except md.PackageNotFoundError:
        print(f"{p:12s} MISSING")
import sys
print(f"{'python':12s} {sys.version.split()[0]}")
PY

log "Done"
echo "JAVA_HOME=${JAVA_HOME}"
echo "VENV=${VENV_DIR}"
echo "LAKE_ROOT=${LAKE_ROOT}"
