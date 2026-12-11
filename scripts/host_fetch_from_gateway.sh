#!/usr/bin/env bash
# Équivalent Linux/macOS de host_fetch_from_gateway.ps1 (depuis la racine du projet).
# Usage : scripts/host_fetch_from_gateway.sh nom.prenom@<ip_gateway> [--with-logs]
set -euo pipefail
TARGET="${1:?usage : $0 nom.prenom@<ip_gateway> [--with-logs]}"
KEY="${KEY:-${HOME}/.ssh/m2-hadoop-student}"
DEST="${DEST:-results/gateway}"
SSH_OPTS=(-i "${KEY}" -o StrictHostKeyChecking=accept-new)
mkdir -p "${DEST}"
scp "${SSH_OPTS[@]}" -r "${TARGET}:dora/results/*" "${DEST}/"
if [[ "${2:-}" == "--with-logs" ]]; then
  mkdir -p "${DEST}/logs"
  scp "${SSH_OPTS[@]}" -r "${TARGET}:dora/logs/*" "${DEST}/logs/"
fi
ls -l "${DEST}"
