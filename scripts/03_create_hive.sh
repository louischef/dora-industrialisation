#!/usr/bin/env bash
# Crée la base et les tables Hive externes, répare les partitions, puis
# vérifie que chaque partition Hive correspond à un dossier HDFS.
source "$(dirname "$0")/common.sh"
HQL="${PROJECT_DIR}/hive"

for f in 00_database 01_raw_reference_tables 02_processed_tables 03_audit_tables 04_repair_partitions; do
  log "Hive : ${f}.hql"
  run_hql "${HQL}/${f}.hql" 2>&1 | tee "${LOG_DIR}/hive_${f}.log" | tail -5
done

log "Contrôle partitions Hive <-> dossiers HDFS"
check_table() {
  local table="$1" glob="$2"
  local hdfs_count hive_count
  hdfs_count=$(hdfs dfs -ls -d "${BASE_PATH}/${glob}" 2>/dev/null | grep -c '^d' || true)
  hive_count=$(hive_value "SHOW PARTITIONS ${HIVE_DB}.${table}" | grep -c '=' || true)
  record_check "hive_partitions_vs_hdfs" "${table}" "${hdfs_count}" "${hive_count}" "dossiers HDFS vs SHOW PARTITIONS"
}
check_table raw_application_logs "raw/application_logs/year=*/month=*/day=*"
check_table events "processed/events/event_date=*"
check_table app_daily_metrics "processed/app_daily_metrics/event_month=*"
check_table team_daily_metrics "processed/team_daily_metrics/event_month=*"
check_table incidents "processed/incidents/event_month=*"

# les contrôles viennent d'ajouter un dossier check_date=... : on le déclare
hive_value "MSCK REPAIR TABLE ${HIVE_DB}.audit_hive_checks SYNC PARTITIONS" >/dev/null
log "Tables Hive prêtes dans la base ${HIVE_DB}"
