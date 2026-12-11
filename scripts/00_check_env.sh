#!/usr/bin/env bash
# Vérifie que les services nécessaires répondent avant de lancer la chaîne.
source "$(dirname "$0")/common.sh"
log "Cible : ${DORA_TARGET} | Utilisateur HDFS : ${HDFS_USER} | Data Lake : ${BASE_PATH} | Hive : ${HIVE_DB} | HBase : ${HBASE_NS}"
log "Spark : master=${SPARK_MASTER} deploy-mode=${SPARK_DEPLOY_MODE} options=${SPARK_SUBMIT_OPTS}"
for cmd in hdfs spark-submit beeline hbase python3; do
  command -v "${cmd}" >/dev/null || fail "commande absente : ${cmd}"
done
timeout 60 hdfs dfs -ls / >/dev/null || fail "HDFS ne répond pas"
log "HDFS OK"
if [[ "${DORA_TARGET}" == "gateway" ]]; then
  # quota du compte étudiant (5 Go, réplication 3 comprise) : à surveiller
  log "Quota HDFS de /user/${HDFS_USER} (QUOTA REM_QUOTA SPACE_QUOTA REM_SPACE_QUOTA ...) :"
  hdfs dfs -count -q -h "/user/${HDFS_USER}" || log "ATTENTION : quota illisible"
  log "Réplication HDFS : $(hdfs getconf -confKey dfs.replication 2>/dev/null || echo '?')"
fi
yarn_out=$(timeout 60 yarn node -list 2>/dev/null < /dev/null || true)
grep -q RUNNING <<<"${yarn_out}" || log "ATTENTION : aucun NodeManager RUNNING (mettre SPARK_MASTER=local[2] SPARK_DEPLOY_MODE=client)"
log "YARN OK"
# sortie capturée puis testée : un "| grep -q" couperait la commande avant sa fin
# et, avec pipefail, ferait échouer le test alors que le service répond
hive_out=$(HIVE_TIMEOUT=90 hive_value "SELECT 1" || true)
grep -q 1 <<<"${hive_out}" || fail "HiveServer2 ne répond pas en 90 s (${HIVE_JDBC})"
log "Hive OK"
hbase_out=$(echo "status" | timeout 120 hbase shell -n 2>&1 || true)
if ! grep -q "active master" <<<"${hbase_out}"; then
  echo "${hbase_out}" | tail -20
  fail "HBase ne répond pas (sortie ci-dessus)"
fi
log "HBase OK"
log "Environnement OK"
