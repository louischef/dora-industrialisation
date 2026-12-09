# A lancer sous Windows (PowerShell), depuis la racine du projet.
# Copie le projet et le datalake/ fourni dans le conteneur du cours.
param(
  [string]$Datalake = "..\big-data\tp\08-dora-industrialisation\datalake",
  [string]$Container = "tp-hadoop"
)
$ErrorActionPreference = "Stop"
if (-not (Test-Path "$Datalake\raw\application_logs")) { throw "datalake introuvable : $Datalake" }
docker exec $Container bash -c "rm -rf /tmp/datalake /opt/dora && mkdir -p /opt/dora"
docker cp "$Datalake" "${Container}:/tmp/datalake"
foreach ($d in "conf", "scripts", "spark", "hive", "hbase") { docker cp ".\$d" "${Container}:/opt/dora/" }
# fins de ligne Windows -> Unix (si git a converti en CRLF) et droits
docker exec $Container bash -c "find /opt/dora -type f \( -name '*.sh' -o -name '*.env' -o -name '*.hql' -o -name '*.hbase' -o -name '*.py' \) -exec sed -i 's/\r$//' {} + && chmod +x /opt/dora/scripts/*.sh && chown -R hadoop:hadoop /opt/dora /tmp/datalake"
Write-Host "OK. Ensuite : docker exec -it --user hadoop tp-hadoop bash -l -c 'cd /opt/dora && LOCAL_DATALAKE=/tmp/datalake scripts/run_all.sh'"
