# A lancer sous Windows (PowerShell), depuis la racine du projet.
# Copie le projet et le datalake/ fourni sur la gateway du cluster du cours
# (dans ~/dora et ~/datalake du compte étudiant), via SSH.
#
# Exemple :
#   .\scripts\host_copy_to_gateway.ps1 -Gateway <ip_gateway> -User nom.prenom
#   .\scripts\host_copy_to_gateway.ps1 -Gateway <ip_gateway> -User nom.prenom -Run
param(
  [Parameter(Mandatory = $true)][string]$Gateway,   # IP publique de la gateway (donnée par l'enseignant)
  [Parameter(Mandatory = $true)][string]$User,      # compte étudiant nom.prenom
  [string]$Key = "$HOME\.ssh\m2-hadoop-student",
  [string]$Datalake = "..\big-data\tp\08-dora-industrialisation\datalake",
  [switch]$SkipDatalake,   # données déjà sur la gateway (~/datalake) ou dans HDFS
  [switch]$Run             # lance ensuite run_all.sh en arrière-plan (nohup)
)
$ErrorActionPreference = "Stop"
foreach ($c in "ssh", "scp", "tar") {
  if (-not (Get-Command $c -ErrorAction SilentlyContinue)) { throw "commande absente : $c (client OpenSSH et tar fournis avec Windows 10+)" }
}
if (-not (Test-Path $Key)) { throw "clé SSH introuvable : $Key" }
if (-not (Test-Path ".\scripts\run_all.sh")) { throw "à lancer depuis la racine du projet (dossier contenant scripts\)" }
$target = "$User@$Gateway"
$sshOpts = @("-i", $Key, "-o", "StrictHostKeyChecking=accept-new")

$project = (Get-Location).Path
$tmp = Join-Path $env:TEMP "dora_gateway_$PID"
New-Item -ItemType Directory -Force $tmp | Out-Null
try {
  Write-Host "Archive du projet (conf, scripts, spark, hive, hbase)"
  tar -czf "$tmp\dora_project.tar.gz" -C $project `
    --exclude "*-DESKTOP-*" --exclude "__pycache__" --exclude "*.pyc" --exclude "dora_pipeline.zip" `
    conf scripts spark hive hbase
  if ($LASTEXITCODE -ne 0) { throw "archive du projet en échec" }
  $files = @("dora_project.tar.gz")

  if (-not $SkipDatalake) {
    if (-not (Test-Path "$Datalake\raw\application_logs")) { throw "datalake introuvable : $Datalake (ou utiliser -SkipDatalake)" }
    Write-Host "Archive du datalake (quelques centaines de Mo, compressé)"
    tar -czf "$tmp\dora_datalake.tar.gz" -C (Resolve-Path $Datalake).Path .
    if ($LASTEXITCODE -ne 0) { throw "archive du datalake en échec" }
    $files += "dora_datalake.tar.gz"
  }

  Write-Host "Envoi vers ${target}"
  Push-Location $tmp
  try { scp @sshOpts @files "${target}:" ; if ($LASTEXITCODE -ne 0) { throw "scp en échec" } }
  finally { Pop-Location }

  # Une seule ligne, sans guillemets doubles (transmis tel quel par ssh).
  # Chaîne de && : chaque étape doit réussir (set -e ne joue pas dans un &&).
  # Le tar de Windows conserve l'attribut lecture seule (dossiers en r-x) et des
  # en-têtes SCHILY.* : extraction avec --delay-directory-restore, puis u+w.
  $untar = "tar --warning=no-unknown-keyword --delay-directory-restore -xzf"
  $remote = @(
    "mkdir -p ~/dora/logs ~/dora/results",
    "cd ~/dora",
    "chmod -R u+w conf scripts spark hive hbase 2>/dev/null; rm -rf conf scripts spark hive hbase",
    "$untar ~/dora_project.tar.gz",
    "chmod -R u+w conf scripts spark hive hbase",
    "rm -f ~/dora_project.tar.gz",
    "if [ -f ~/dora_datalake.tar.gz ]; then { chmod -R u+w ~/datalake 2>/dev/null; rm -rf ~/datalake && mkdir -p ~/datalake && $untar ~/dora_datalake.tar.gz -C ~/datalake && chmod -R u+w ~/datalake && rm -f ~/dora_datalake.tar.gz && test -d ~/datalake/raw/application_logs; }; fi",
    "find conf scripts spark hive hbase -type f -exec sed -i 's/\r$//' {} +",
    "chmod +x scripts/*.sh",
    "du -sh ~/dora ~/datalake 2>/dev/null || true"
  ) -join " && "
  ssh @sshOpts $target $remote
  if ($LASTEXITCODE -ne 0) { throw "installation sur la gateway en échec" }
}
finally {
  Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}

if ($Run) {
  Write-Host "Lancement de la chaîne complète en arrière-plan sur la gateway (10 à 20 min)"
  ssh -n @sshOpts $target 'cd ~/dora && setsid nohup scripts/run_all.sh > logs/run_all.log 2>&1 < /dev/null & echo PID $!'
  Write-Host "Suivi : ssh -i $Key $target 'tail -f ~/dora/logs/run_all.log'"
} else {
  Write-Host "OK. Ensuite :"
  Write-Host "  ssh -i $Key $target"
  Write-Host "  cd ~/dora && nohup scripts/run_all.sh > logs/run_all.log 2>&1 &"
  Write-Host "  tail -f logs/run_all.log"
}
Write-Host "Récupérer les résultats : .\scripts\host_fetch_from_gateway.ps1 -Gateway $Gateway -User $User"
