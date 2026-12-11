#!/usr/bin/env bash
# Équivalent Linux/macOS de host_copy_to_gateway.ps1 (depuis la racine du projet).
# Usage : scripts/host_copy_to_gateway.sh nom.prenom@<ip_gateway> [chemin_datalake|--skip-datalake] [--run]
set -euo pipefail
TARGET="${1:?usage : $0 nom.prenom@<ip_gateway> [chemin_datalake|--skip-datalake] [--run]}"
DATALAKE="${2:-../big-data/tp/08-dora-industrialisation/datalake}"
RUN="${3:-}"
KEY="${KEY:-${HOME}/.ssh/m2-hadoop-student}"
SSH_OPTS=(-i "${KEY}" -o StrictHostKeyChecking=accept-new)
[[ -f scripts/run_all.sh ]] || { echo "à lancer depuis la racine du projet"; exit 1; }

tmp="$(mktemp -d)"; trap 'rm -rf "${tmp}"' EXIT
tar -czf "${tmp}/dora_project.tar.gz" \
  --exclude '*-DESKTOP-*' --exclude '__pycache__' --exclude '*.pyc' --exclude 'dora_pipeline.zip' \
  conf scripts spark hive hbase
files=("${tmp}/dora_project.tar.gz")
if [[ "${DATALAKE}" != "--skip-datalake" ]]; then
  [[ -d "${DATALAKE}/raw/application_logs" ]] || { echo "datalake introuvable : ${DATALAKE}"; exit 1; }
  tar -czf "${tmp}/dora_datalake.tar.gz" -C "${DATALAKE}" .
  files+=("${tmp}/dora_datalake.tar.gz")
fi
scp "${SSH_OPTS[@]}" "${files[@]}" "${TARGET}:"
ssh "${SSH_OPTS[@]}" "${TARGET}" 'set -e
untar() { tar --warning=no-unknown-keyword --delay-directory-restore -xzf "$@"; }
mkdir -p ~/dora/logs ~/dora/results && cd ~/dora
chmod -R u+w conf scripts spark hive hbase 2>/dev/null || true
rm -rf conf scripts spark hive hbase
untar ~/dora_project.tar.gz && rm -f ~/dora_project.tar.gz
chmod -R u+w conf scripts spark hive hbase
if [ -f ~/dora_datalake.tar.gz ]; then
  chmod -R u+w ~/datalake 2>/dev/null || true
  rm -rf ~/datalake && mkdir -p ~/datalake
  untar ~/dora_datalake.tar.gz -C ~/datalake && rm -f ~/dora_datalake.tar.gz
  chmod -R u+w ~/datalake
  test -d ~/datalake/raw/application_logs
fi
find conf scripts spark hive hbase -type f -exec sed -i "s/\r$//" {} +
chmod +x scripts/*.sh
du -sh ~/dora ~/datalake 2>/dev/null || true'

if [[ "${RUN}" == "--run" ]]; then
  ssh -n "${SSH_OPTS[@]}" "${TARGET}" 'cd ~/dora && setsid nohup scripts/run_all.sh > logs/run_all.log 2>&1 < /dev/null & echo PID $!'
  echo "Suivi : ssh -i ${KEY} ${TARGET} 'tail -f ~/dora/logs/run_all.log'"
else
  echo "OK. Ensuite : ssh -i ${KEY} ${TARGET}"
  echo "  cd ~/dora && nohup scripts/run_all.sh > logs/run_all.log 2>&1 &"
  echo "  tail -f logs/run_all.log"
fi
echo "Résultats : scripts/host_fetch_from_gateway.sh ${TARGET}"
