# One-Command End-to-End Runner for PT XYZ Mining Data Warehouse (PowerShell)
$ErrorActionPreference = "Stop"

# Load .env variables
if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "Created .env from .env.example."
}
Get-Content ".env" | ForEach-Object {
    if ($_ -match '^\s*([^#][^=]+)=(.*)$') {
        [System.Environment]::SetEnvironmentVariable($matches[1].Trim(), $matches[2].Trim(), "Process")
    }
}

Write-Host "=== 1. Starting Core Services (SQL Server 2022 + LocalStack + db_init) ==="
docker compose up -d --build sqlserver localstack db_init
if ($LASTEXITCODE -ne 0) {
    throw "docker compose up failed with exit code $LASTEXITCODE!"
}

Write-Host "=== 2. Running ETL + LocalStack Cloud Pipeline (etl_runner) ==="
docker compose run --rm etl_runner
if ($LASTEXITCODE -ne 0) {
    throw "ETL Runner failed with exit code $LASTEXITCODE!"
}

Write-Host "=== 3. Running Automated Validation Suite (tests/validate.sql) ==="
New-Item -ItemType Directory -Force -Path "outputs" | Out-Null
docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd `
    -S localhost -U "$env:MSSQL_USER" -P "$env:MSSQL_SA_PASSWORD" -d "$env:MSSQL_DB" -C -N -b -i /tests/validate.sql `
    | Tee-Object -FilePath "outputs\validation_output.txt"
if ($LASTEXITCODE -ne 0) {
    throw "Automated SQL validation FAILED!"
}

Write-Host "=== 4. Running OLAP Queries (tests/olap_queries.sql) ==="
docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd `
    -S localhost -U "$env:MSSQL_USER" -P "$env:MSSQL_SA_PASSWORD" -d "$env:MSSQL_DB" -C -N -b -i /tests/olap_queries.sql `
    | Tee-Object -FilePath "outputs\olap_output.txt"

Write-Host "=== ALL STEPS COMPLETED SUCCESSFULLY! ==="
