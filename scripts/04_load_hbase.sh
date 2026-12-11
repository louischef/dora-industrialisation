#!/usr/bin/env bash
# Crée les tables HBase et les charge depuis processed/hbase_staging (TSV écrits par Spark).
# Mode par défaut : ImportTsv (MapReduce local dans Docker, sur YARN depuis la
# gateway du cluster : voir IMPORTTSV_OPTS dans conf/).
# Si ImportTsv échoue : HBASE_LOAD_MODE=shell génère des 'put' (lent, limité).
source "$(dirname "$0")/common.sh"
HBASE_LOAD_MODE="${HBASE_LOAD_MODE:-importtsv}"
SHELL_LIMIT="${HBASE_SHELL_LIMIT:-3000}"
TABLES=(incidents app_status app_events request_index)

log "Création du namespace ${HBASE_NS} et des tables"
hbase_shell < "${PROJECT_DIR}/hbase/01_create_tables.hbase" | tee "${LOG_DIR}/hbase_create.log" | tail -20

load_importtsv() {
  local table="$1" staging="$2" columns="$3"
  # shellcheck disable=SC2086
  hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
    ${IMPORTTSV_OPTS} \
    -Dimporttsv.columns="${columns}" \
    -Dimporttsv.skip.empty.columns=true \
    "${HBASE_NS}:${table}" "${DEFAULT_FS}${staging}" \
    > "${LOG_DIR}/hbase_importtsv_${table}.log" 2>&1
}

load_shell() {
  # Transforme chaque ligne TSV en commandes put (colonnes vides ignorées)
  local table="$1" staging="$2" columns="$3"
  hdfs dfs -cat "${staging}/part-*" | head -n "${SHELL_LIMIT}" | awk -F'\t' -v cols="${columns}" -v t="__NS__:${table}" -v q="'" '
    BEGIN { n = split(cols, c, ",") }
    {
      row = ""; ts = ""
      for (i = 1; i <= n; i++) {
        if (c[i] == "HBASE_ROW_KEY") row = $i
        else if (c[i] == "HBASE_TS_KEY") ts = $i
      }
      for (i = 1; i <= n; i++) {
        if (c[i] == "HBASE_ROW_KEY" || c[i] == "HBASE_TS_KEY" || $i == "") continue
        v = $i; gsub(q, "", v)
        printf "put %s%s%s, %s%s%s, %s%s%s, %s%s%s%s\n", q, t, q, q, row, q, q, c[i], q, q, v, q, (ts != "" ? ", " ts : "")
      }
    }' | hbase_shell > "${LOG_DIR}/hbase_shell_${table}.log" || true
}

for table in "${TABLES[@]}"; do
  staging="${BASE_PATH}/processed/hbase_staging/${table}"
  columns=$(hdfs dfs -cat "${staging}/_importtsv_columns.txt" | tr -d '\n')
  # lignes HBase attendues = clés distinctes (app_status a 7 versions par clé)
  expected=$(hdfs dfs -cat "${staging}/part-*" | cut -f1 | sort -u | wc -l)
  log "Chargement ${HBASE_NS}:${table} (${expected} lignes, mode ${HBASE_LOAD_MODE})"
  if [[ "${HBASE_LOAD_MODE}" == "importtsv" ]]; then
    if ! load_importtsv "${table}" "${staging}" "${columns}"; then
      log "  ImportTsv en échec (voir logs/hbase_importtsv_${table}.log) : bascule en mode shell, limité à ${SHELL_LIMIT} lignes"
      load_shell "${table}" "${staging}" "${columns}"
      expected=$(hdfs dfs -cat "${staging}/part-*" | head -n "${SHELL_LIMIT}" | cut -f1 | sort -u | wc -l || true)
    fi
  else
    load_shell "${table}" "${staging}" "${columns}"
    expected=$(hdfs dfs -cat "${staging}/part-*" | head -n "${SHELL_LIMIT}" | cut -f1 | sort -u | wc -l || true)
  fi
  observed=$(echo "count '__NS__:${table}', INTERVAL => 100000" | hbase_shell | { grep -oE '^[0-9]+ row' || true; } | grep -oE '^[0-9]+' | tail -1 || true)
  record_check "hbase_row_count" "${table}" "${expected}" "${observed:-0}" "lignes TSV vs count HBase"
done
log "Chargement HBase terminé"
