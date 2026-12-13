$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
function Invoke-Checked {
    $program, $arguments = $args
    & $program @arguments
    if ($LASTEXITCODE -ne 0) { throw "$program failed with code $LASTEXITCODE" }
}
if (!(Test-Path .env)) {
    @("DB_PASSWORD=$([guid]::NewGuid().ToString('N'))") | Set-Content .env -Encoding ascii
}
$config = ConvertFrom-StringData (Get-Content .env -Raw)
if (!$config.DB_PASSWORD) { throw 'Missing local credentials in .env' }
$env:DB_PASSWORD=$config.DB_PASSWORD
$env:DATABASE_URL=$null
$env:S3_ENDPOINT=$null
try {
    Invoke-Checked docker compose up -d --wait postgres
    $env:DATABASE_URL="postgresql://postgres:$($config.DB_PASSWORD)@127.0.0.1:5432/robolog"
    Write-Host 'Catalog: PostgreSQL'
} catch {
    Write-Warning "PostgreSQL unavailable. Using SQLite. $_"
}
if (!(Test-Path .venv/Scripts/python.exe)) { Invoke-Checked python -m venv .venv }
$py=(Resolve-Path .venv/Scripts/python.exe).Path
$env:PYSPARK_PYTHON=$py
Invoke-Checked $py -m pip install -r requirements.txt
Invoke-Checked $py -m pytest -q
Invoke-Checked $py ingest.py --files 1
Invoke-Checked $py -m uvicorn api:app --host 127.0.0.1 --port 8000
