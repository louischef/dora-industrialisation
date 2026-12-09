#!/usr/bin/env bash
# Exécute les requêtes Hive livrées et les accès HBase de démonstration.
# Les sorties sont conservées dans results/ (preuves pour le rendu).
source "$(dirname "$0")/common.sh"

log "Requêtes Hive livrées (jour de démonstration : ${DEMO_DAY})"
run_hql "${PROJECT_DIR}/hive/10_requetes_livrables.hql" --outputformat=table \
  2>&1 | tee "${RESULTS_DIR}/hive_requetes_livrables.txt"

log "Démonstration partition / sans partition"
run_hql "${PROJECT_DIR}/hive/11_partitions_demo.hql" --outputformat=table --silent=false \
  2>&1 | grep -v -E "^(SLF4J|INFO  :|WARN  :)" | tee "${RESULTS_DIR}/hive_partitions_demo.txt"

log "Accès HBase"
hbase_shell < "${PROJECT_DIR}/hbase/02_requetes_demo.hbase" | tee "${RESULTS_DIR}/hbase_requetes_demo.txt"
log "Résultats dans ${RESULTS_DIR}"
