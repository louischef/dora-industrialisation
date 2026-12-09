#!/usr/bin/env bash
# Vérifie que les services nécessaires répondent avant de lancer la chaîne.
source "$(dirname "$0")/common.sh"
log "Utilisateur HDFS : ${HDFS_USER} | Data Lake : ${BASE_PATH} | Hive : ${HIVE_DB} | HBase : ${HBASE_NS}"
for cmd in hdfs spark-submit beeline hbase python3; do
  command -v "${cmd}" >/dev/null || fail "commande absente : ${cmd}"
done
timeout 60 hdfs dfs -ls / >/dev/null || fail "HDFS ne répond pas"
log "HDFS OK"
yarn_out=$(timeout 60 yarn node -list 2>/dev/null < /dev/null || true)
grep -q RUNNING <<<"${yarn_out}" || log "ATTENTION : aucun NodeManager RUNNING (mettre SPARK_MASTER=local[2])"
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
