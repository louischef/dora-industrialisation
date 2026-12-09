#!/usr/bin/env bash
# Chargement initial du datalake/ fourni dans HDFS, sans jamais écraser raw.
# Usage : scripts/01_load_hdfs.sh [chemin_local_datalake]
source "$(dirname "$0")/common.sh"
LOCAL_DATALAKE="${1:-${LOCAL_DATALAKE}}"
[[ -d "${LOCAL_DATALAKE}/raw/application_logs" ]] || fail "datalake introuvable : ${LOCAL_DATALAKE}"

log "Création des zones sous ${BASE_PATH}"
hdfs dfs -mkdir -p "${BASE_PATH}/raw" "${BASE_PATH}/reference" "${BASE_PATH}/processed" "${BASE_PATH}/audit"

for zone in raw reference; do
  if hdfs dfs -test -e "${BASE_PATH}/${zone}/$(ls "${LOCAL_DATALAKE}/${zone}" | head -1)"; then
    log "Zone ${zone} déjà chargée : on ne l'écrase pas (données brutes immuables)."
  else
    log "Chargement de la zone ${zone}"
    for entry in "${LOCAL_DATALAKE}/${zone}"/*; do
      hdfs dfs -put "${entry}" "${BASE_PATH}/${zone}/"
    done
  fi
done

if [[ "${PROTECT_RAW}" == "1" ]]; then
  log "Zone raw passée en lecture seule (r-x) : aucun job ne peut la modifier"
  hdfs dfs -chmod -R a-w "${BASE_PATH}/raw"
fi

log "Contrôle du chargement (nombre de fichiers et d'octets local vs HDFS)"
for zone in raw reference; do
  local_files=$(find "${LOCAL_DATALAKE}/${zone}" -type f -name '*.csv' | wc -l)
  local_bytes=$(find "${LOCAL_DATALAKE}/${zone}" -type f -name '*.csv' -printf '%s\n' | awk '{s+=$1} END {print s+0}')
  read -r _dirs hdfs_files hdfs_bytes _path < <(hdfs dfs -count "${BASE_PATH}/${zone}")
  record_check "hdfs_load_files" "${zone}" "${local_files}" "${hdfs_files}" "fichiers csv"
  record_check "hdfs_load_bytes" "${zone}" "${local_bytes}" "${hdfs_bytes}" "octets"
done

hdfs dfs -ls "${BASE_PATH}"
hdfs dfs -du -s -h "${BASE_PATH}/raw" "${BASE_PATH}/reference"
log "Chargement HDFS terminé"
