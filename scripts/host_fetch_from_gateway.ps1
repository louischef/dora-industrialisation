# A lancer sous Windows (PowerShell), depuis la racine du projet.
# Rapatrie les sorties produites sur la gateway (~/dora/results, et les logs
# avec -WithLogs) dans results\gateway\ : les sorties Docker restent dans results\.
param(
  [Parameter(Mandatory = $true)][string]$Gateway,
  [Parameter(Mandatory = $true)][string]$User,
  [string]$Key = "$HOME\.ssh\m2-hadoop-student",
  [string]$Dest = ".\results\gateway",
  [switch]$WithLogs
)
$ErrorActionPreference = "Stop"
if (-not (Test-Path $Key)) { throw "clé SSH introuvable : $Key" }
$target = "$User@$Gateway"
$sshOpts = @("-i", $Key, "-o", "StrictHostKeyChecking=accept-new")

New-Item -ItemType Directory -Force $Dest | Out-Null
scp @sshOpts -r "${target}:dora/results/*" $Dest
if ($LASTEXITCODE -ne 0) { throw "récupération de ~/dora/results en échec" }
if ($WithLogs) {
  New-Item -ItemType Directory -Force "$Dest\logs" | Out-Null
  scp @sshOpts -r "${target}:dora/logs/*" "$Dest\logs"
  if ($LASTEXITCODE -ne 0) { throw "récupération de ~/dora/logs en échec" }
}
Get-ChildItem $Dest | Format-Table Name, Length, LastWriteTime
