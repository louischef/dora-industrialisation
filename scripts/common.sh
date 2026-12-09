#!/usr/bin/env bash
# Fonctions partagées par les scripts du projet.
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../conf/dora.env
source "${PROJECT_DIR}/conf/dora.env"
LOG_DIR="${PROJECT_DIR}/logs"
RESULTS_DIR="${PROJECT_DIR}/results"
mkdir -p "${LOG_DIR}" "${RESULTS_DIR}"

log()  { echo "[$(date '+%H:%M:%S')] $*"; }
fail() { echo "[$(date '+%H:%M:%S')] ERREUR : $*" >&2; exit 1; }

DEFAULT_FS="$(hdfs getconf -confKey fs.defaultFS 2>/dev/null || echo 'hdfs://localhost:9000')"

# Exécute un fichier HQL avec les variables du projet
run_hql() {
  local file="$1"; shift
  local day="${DEMO_DAY}"
  beeline -u "${HIVE_JDBC}" -n "${HDFS_USER}" --silent=true --showHeader=true \
    --hivevar DB="${HIVE_DB}" --hivevar BASE="${BASE_PATH}" \
    --hivevar DAY="${day}" --hivevar MONTH="${day:0:7}" \
    --hivevar Y="${day:0:4}" --hivevar M="${day:5:2}" --hivevar D="${day:8:2}" \
    "$@" -f "${file}" < /dev/null
}

# Exécute une requête et renvoie le résultat brut (sans en-tête ni bordures)
hive_value() {
  # < /dev/null : sans cela, beeline peut attendre le terminal indéfiniment
  timeout "${HIVE_TIMEOUT:-300}" beeline -u "${HIVE_JDBC}" -n "${HDFS_USER}" --silent=true \
    --showHeader=false --outputformat=tsv2 -e "$1" 2>/dev/null < /dev/null
}

# Exécute des commandes hbase shell lues sur l'entrée standard (namespace substitué)
hbase_shell() {
  sed "s/__NS__/${HBASE_NS}/g" | { hbase shell -n 2>&1 || true; } | { grep -v -E "^SLF4J|^$" || true; }
}

# Ajoute une ligne de contrôle dans audit/hive_checks (table Hive audit_hive_checks)
record_check() {
  local name="$1" target="$2" expected="$3" observed="$4" comment="${5:-}"
  local status="OK"; [[ "${expected}" == "${observed}" ]] || status="KO"
  local today; today="$(date -u +%Y-%m-%d)"
  local dir="${BASE_PATH}/audit/hive_checks/check_date=${today}"
  local file; file="$(mktemp)"
  echo "$(date -u +%Y-%m-%dT%H:%M:%SZ),${name},${target},${expected},${observed},${status},${comment}" > "${file}"
  hdfs dfs -mkdir -p "${dir}"
  hdfs dfs -put -f "${file}" "${dir}/check_$(date -u +%H%M%S)_${name}_$RANDOM.csv"
  rm -f "${file}"
  log "  contrôle ${name} [${target}] attendu=${expected} observé=${observed} -> ${status}"
}
