#!/usr/bin/env bash
# Chaîne complète : HDFS -> Spark -> Hive -> HBase -> requêtes.
# Usage (dans le conteneur, utilisateur hadoop) :
#   LOCAL_DATALAKE=/tmp/datalake scripts/run_all.sh
source "$(dirname "$0")/common.sh"
start=$(date +%s)
"${PROJECT_DIR}/scripts/00_check_env.sh"
"${PROJECT_DIR}/scripts/01_load_hdfs.sh"
"${PROJECT_DIR}/scripts/02_run_spark.sh" "$@"
"${PROJECT_DIR}/scripts/03_create_hive.sh"
"${PROJECT_DIR}/scripts/04_load_hbase.sh"
"${PROJECT_DIR}/scripts/05_run_queries.sh"
log "Chaîne complète terminée en $(( $(date +%s) - start )) s"
