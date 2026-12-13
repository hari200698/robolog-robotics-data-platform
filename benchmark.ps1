param([ValidateRange(1,100)][int]$Files=10)
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$py=(Resolve-Path .venv/Scripts/python.exe).Path
$config=ConvertFrom-StringData (Get-Content .env -Raw)
if (!$config.DB_PASSWORD) { throw 'Missing PostgreSQL password' }
$names='DATABASE_URL','S3_ENDPOINT','PYSPARK_PYTHON','PGOPTIONS'
$old=@{}
foreach ($key in $names) { $old[$key]=[Environment]::GetEnvironmentVariable($key) }
try {
    $env:DATABASE_URL="postgresql://postgres:$($config.DB_PASSWORD)@127.0.0.1:5432/robolog"
    $env:S3_ENDPOINT=$null
    $env:PYSPARK_PYTHON=$py
    $schema="benchmark_$Files"
    $env:PGOPTIONS=$null
    & $py -c "import os, psycopg; c=psycopg.connect(os.environ['DATABASE_URL'],connect_timeout=5,autocommit=True); c.execute('CREATE SCHEMA IF NOT EXISTS $schema'); c.close()"
    if ($LASTEXITCODE) { throw 'PostgreSQL unavailable. Check docker compose ps postgres.' }
    $env:PGOPTIONS="-c search_path=$schema"
    & $py -m pip install 'psutil>=6,<9'
    if ($LASTEXITCODE) { Write-Warning 'Continuing without optional psutil.' }
    & $py ingest.py --revision 71da9dcba338f53889907ac5762a2ebc6c2e55ff --files $Files --benchmark
    if ($LASTEXITCODE) { throw 'Benchmark failed. No verified report created.' }
} finally {
    foreach ($key in $names) { [Environment]::SetEnvironmentVariable($key,$old[$key]) }
}
