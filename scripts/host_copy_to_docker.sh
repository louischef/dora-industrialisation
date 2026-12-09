#!/usr/bin/env bash
# Équivalent Linux/macOS de host_copy_to_docker.ps1
set -euo pipefail
DATALAKE="${1:-../big-data/tp/08-dora-industrialisation/datalake}"
CONTAINER="${CONTAINER:-tp-hadoop}"
[[ -d "${DATALAKE}/raw/application_logs" ]] || { echo "datalake introuvable : ${DATALAKE}"; exit 1; }
docker exec "${CONTAINER}" bash -c "rm -rf /tmp/datalake /opt/dora && mkdir -p /opt/dora"
docker cp "${DATALAKE}" "${CONTAINER}:/tmp/datalake"
for d in conf scripts spark hive hbase; do docker cp "./${d}" "${CONTAINER}:/opt/dora/"; done
docker exec "${CONTAINER}" bash -c "find /opt/dora -type f \( -name '*.sh' -o -name '*.env' -o -name '*.hql' -o -name '*.hbase' -o -name '*.py' \) -exec sed -i 's/\r$//' {} + && chmod +x /opt/dora/scripts/*.sh && chown -R hadoop:hadoop /opt/dora /tmp/datalake"
echo "OK. Ensuite : docker exec -it --user hadoop ${CONTAINER} bash -l -c 'cd /opt/dora && LOCAL_DATALAKE=/tmp/datalake scripts/run_all.sh'"
