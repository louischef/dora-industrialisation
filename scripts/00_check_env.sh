#!/usr/bin/env bash
# Vérifie que les services nécessaires répondent avant de lancer la chaîne.
source "$(dirname "$0")/common.sh"
log "Utilisateur HDFS : ${HDFS_USER} | Data Lake : ${BASE_PATH} | Hive : ${HIVE_DB} | HBase : ${HBASE_NS}"
for cmd in hdfs spark-submit beeline hbase python3; do
  command -v "${cmd}" >/dev/null || fail "commande absente : ${cmd}"
done
hdfs dfs -ls / >/dev/null || fail "HDFS ne répond pas"
yarn node -list 2>/dev/null | grep -q RUNNING || log "ATTENTION : aucun NodeManager RUNNING (mettre SPARK_MASTER=local[2])"
hive_value "SELECT 1" | grep -q 1 || fail "HiveServer2 ne répond pas (${HIVE_JDBC})"
echo "status" | hbase shell -n 2>/dev/null | grep -q "active master" || fail "HBase ne répond pas"
log "Environnement OK"
