#!/usr/bin/env bash
set -euo pipefail

if [ ! -f .env ]; then
    cp .env.example .env
fi
set -a
source .env
set +a

echo "=== 1. Starting Core Services (SQL Server 2022 + LocalStack + db_init) ==="
docker compose up -d --build sqlserver localstack db_init

echo "=== 2. Running ETL + LocalStack Cloud Pipeline (etl_runner) ==="
docker compose run --rm etl_runner

mkdir -p outputs
echo "=== 3. Running Automated Validation Suite (tests/validate.sql) ==="
docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd \
    -S localhost -U "${MSSQL_USER}" -P "${MSSQL_SA_PASSWORD}" -d "${MSSQL_DB}" -C -N -b -i /tests/validate.sql \
    | tee outputs/validation_output.txt

echo "=== 4. Running OLAP Queries (tests/olap_queries.sql) ==="
docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd \
    -S localhost -U "${MSSQL_USER}" -P "${MSSQL_SA_PASSWORD}" -d "${MSSQL_DB}" -C -N -b -i /tests/olap_queries.sql \
    | tee outputs/olap_output.txt

echo "=== ALL STEPS COMPLETED SUCCESSFULLY! ==="
