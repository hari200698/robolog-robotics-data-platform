param([switch]$ReuseCatalog)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$py = (Resolve-Path .venv/Scripts/python.exe).Path
foreach ($step in @('replay.py', 'curate.py', 'features.py', 'audit_release.py')) {
    if ($ReuseCatalog -and $step -eq 'replay.py') { continue }
    & $py $step
    if ($LASTEXITCODE) { throw "$step failed" }
}
Get-Content runs/latest.json
