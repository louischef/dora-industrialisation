#!/usr/bin/env bash
# Lance le pipeline Spark. Arguments supplémentaires transmis au job,
# ex. : scripts/02_run_spark.sh --months 2026-02
source "$(dirname "$0")/common.sh"
cd "${PROJECT_DIR}/spark"

log "Construction de l'archive Python dora_pipeline.zip"
rm -f dora_pipeline.zip
(cd src && python3 -m zipfile -c ../dora_pipeline.zip dora_pipeline)

LOG_FILE="${LOG_DIR}/spark_$(date +%Y%m%d_%H%M%S).log"
log "spark-submit (master=${SPARK_MASTER}) -> log : ${LOG_FILE}"
set +e
# shellcheck disable=SC2086
spark-submit \
  --master "${SPARK_MASTER}" \
  --deploy-mode client \
  --name dora-industrialisation \
  ${SPARK_SUBMIT_OPTS} \
  --py-files dora_pipeline.zip \
  jobs/dora_pipeline_job.py \
  --base-path "${BASE_PATH}" \
  --hbase-days "${HBASE_DAYS}" \
  --shuffle-partitions "${SHUFFLE_PARTITIONS}" \
  "$@" 2>&1 | tee "${LOG_FILE}"
rc=${PIPESTATUS[0]}
set -e

summary=$(grep -o "Résumé d'exécution : .*" "${LOG_FILE}" | tail -1 | sed "s/Résumé d'exécution : //")
if [[ -n "${summary}" ]]; then
  hdfs dfs -get -f "${summary}" "${RESULTS_DIR}/last_run_summary.json" || true
  log "Résumé copié dans results/last_run_summary.json"
fi
case ${rc} in
  0) log "Job Spark terminé avec succès" ;;
  2) fail "Quality gate KO : voir audit/quality_checks (la zone processed n'a pas été mise à jour)" ;;
  *) fail "Job Spark en échec (code ${rc}), voir ${LOG_FILE}" ;;
esac
