#!/usr/bin/env bash
# Lance le pipeline Spark. Arguments supplémentaires transmis au job,
# ex. : scripts/02_run_spark.sh --months 2026-02
# Mode client (Docker) : le driver tourne ici, ses sorties arrivent dans le log.
# Mode cluster (gateway) : le driver tourne dans YARN ; le résumé est relu dans
# HDFS et les sorties du driver sont récupérées avec "yarn logs".
source "$(dirname "$0")/common.sh"
cd "${PROJECT_DIR}/spark"

log "Construction de l'archive Python dora_pipeline.zip"
rm -f dora_pipeline.zip
(cd src && python3 -m zipfile -c ../dora_pipeline.zip dora_pipeline)

SUMMARY_DIR="${BASE_PATH}/audit/run_summaries"
# dernier résumé présent avant le lancement (noms run_AAAAMMJJTHHMMSSZ.json, triables)
latest_summary() {
  hdfs dfs -ls -C "${SUMMARY_DIR}" 2>/dev/null | grep '\.json$' | sort | tail -1 || true
}
summary_before="$(latest_summary)"

LOG_FILE="${LOG_DIR}/spark_$(date +%Y%m%d_%H%M%S).log"
log "spark-submit (master=${SPARK_MASTER}, deploy-mode=${SPARK_DEPLOY_MODE}) -> log : ${LOG_FILE}"
set +e
# shellcheck disable=SC2086
spark-submit \
  --master "${SPARK_MASTER}" \
  --deploy-mode "${SPARK_DEPLOY_MODE}" \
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

app_id=$(grep -oE 'application_[0-9]+_[0-9]+' "${LOG_FILE}" | tail -1 || true)
[[ -n "${app_id}" ]] && log "Application YARN : ${app_id}"

if [[ "${SPARK_DEPLOY_MODE}" == "cluster" && -n "${app_id}" ]]; then
  # stdout du driver (résumé JSON, durées des étapes) ajouté au log local
  log "Récupération des sorties du driver (yarn logs)"
  { echo; echo "===== stdout du driver (${app_id}) ====="; } >> "${LOG_FILE}"
  timeout 120 yarn logs -applicationId "${app_id}" -log_files stdout \
    >> "${LOG_FILE}" 2>/dev/null < /dev/null \
    || log "  sorties du driver indisponibles pour l'instant : yarn logs -applicationId ${app_id}"
fi

# Résumé d'exécution : chemin écrit par le driver (mode client) ou dernier
# fichier apparu dans audit/run_summaries (mode cluster)
summary=$(grep -o "Résumé d'exécution : .*" "${LOG_FILE}" | tail -1 | sed "s/Résumé d'exécution : //" || true)
if [[ -z "${summary}" ]]; then
  candidate="$(latest_summary)"
  [[ -n "${candidate}" && "${candidate}" != "${summary_before}" ]] && summary="${candidate}"
fi
run_status=""
if [[ -n "${summary}" ]]; then
  hdfs dfs -get -f "${summary}" "${RESULTS_DIR}/last_run_summary.json" || true
  log "Résumé copié dans results/last_run_summary.json (${summary})"
  run_status=$(grep -oE '"status": *"[A-Z_]+"' "${RESULTS_DIR}/last_run_summary.json" | head -1 | grep -oE '[A-Z_]+"$' | tr -d '"' || true)
fi

# En mode cluster, un code 2 du driver remonte comme un échec YARN (code 1) :
# le statut du résumé permet de distinguer le quality gate d'un plantage.
if [[ ${rc} -ne 0 && "${run_status}" == "FAILED" ]]; then rc=2; fi
case ${rc} in
  0) log "Job Spark terminé avec succès" ;;
  2) fail "Quality gate KO : voir audit/quality_checks (la zone processed n'a pas été mise à jour)" ;;
  *) fail "Job Spark en échec (code ${rc}), voir ${LOG_FILE}${app_id:+ et : yarn logs -applicationId ${app_id}}" ;;
esac
