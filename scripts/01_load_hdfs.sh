#!/usr/bin/env bash
# Chargement initial du datalake/ fourni dans HDFS, sans jamais écraser raw.
# Usage : scripts/01_load_hdfs.sh [chemin_local_datalake]
# Source : copie locale (LOCAL_DATALAKE, hdfs dfs -put) ou, si
# SOURCE_HDFS_DATALAKE est renseigné, jeu déjà présent dans HDFS (hdfs dfs -cp).
source "$(dirname "$0")/common.sh"
LOCAL_DATALAKE="${1:-${LOCAL_DATALAKE}}"
SRC_HDFS="${SOURCE_HDFS_DATALAKE}"

if [[ -n "${SRC_HDFS}" ]]; then
  hdfs dfs -test -d "${SRC_HDFS}/raw/application_logs" || fail "datalake introuvable dans HDFS : ${SRC_HDFS}"
  log "Source : ${SRC_HDFS} (HDFS)"
else
  [[ -d "${LOCAL_DATALAKE}/raw/application_logs" ]] || fail "datalake introuvable : ${LOCAL_DATALAKE}"
  log "Source : ${LOCAL_DATALAKE} (local)"
fi

# premier élément d'une zone de la source (sert à savoir si la zone est déjà chargée)
first_entry() {
  if [[ -n "${SRC_HDFS}" ]]; then
    hdfs dfs -ls -C "${SRC_HDFS}/$1" | head -1 | xargs -r basename
  else
    ls "${LOCAL_DATALAKE}/$1" | head -1
  fi
}

log "Création des zones sous ${BASE_PATH}"
hdfs dfs -mkdir -p "${BASE_PATH}/raw" "${BASE_PATH}/reference" "${BASE_PATH}/processed" "${BASE_PATH}/audit"

for zone in raw reference; do
  if hdfs dfs -test -e "${BASE_PATH}/${zone}/$(first_entry "${zone}")"; then
    log "Zone ${zone} déjà chargée : on ne l'écrase pas (données brutes immuables)."
  else
    log "Chargement de la zone ${zone}"
    if [[ -n "${SRC_HDFS}" ]]; then
      hdfs dfs -cp "${SRC_HDFS}/${zone}/*" "${BASE_PATH}/${zone}/"
    else
      for entry in "${LOCAL_DATALAKE}/${zone}"/*; do
        hdfs dfs -put "${entry}" "${BASE_PATH}/${zone}/"
      done
    fi
  fi
done

if [[ "${PROTECT_RAW}" == "1" ]]; then
  log "Zone raw passée en lecture seule (r-x) : aucun job ne peut la modifier"
  hdfs dfs -chmod -R a-w "${BASE_PATH}/raw"
fi

log "Contrôle du chargement (nombre de fichiers et d'octets source vs HDFS)"
for zone in raw reference; do
  if [[ -n "${SRC_HDFS}" ]]; then
    read -r _dirs src_files src_bytes _path < <(hdfs dfs -count "${SRC_HDFS}/${zone}")
  else
    src_files=$(find "${LOCAL_DATALAKE}/${zone}" -type f -name '*.csv' | wc -l)
    src_bytes=$(find "${LOCAL_DATALAKE}/${zone}" -type f -name '*.csv' -printf '%s\n' | awk '{s+=$1} END {print s+0}')
  fi
  read -r _dirs hdfs_files hdfs_bytes _path < <(hdfs dfs -count "${BASE_PATH}/${zone}")
  record_check "hdfs_load_files" "${zone}" "${src_files}" "${hdfs_files}" "fichiers csv"
  record_check "hdfs_load_bytes" "${zone}" "${src_bytes}" "${hdfs_bytes}" "octets"
done

hdfs dfs -ls "${BASE_PATH}"
hdfs dfs -du -s -h "${BASE_PATH}/raw" "${BASE_PATH}/reference"
log "Chargement HDFS terminé"
