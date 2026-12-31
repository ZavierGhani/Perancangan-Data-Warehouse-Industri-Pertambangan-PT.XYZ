#!/bin/bash
set -e

SQLCMD="/opt/mssql-tools18/bin/sqlcmd"
HOST="${MSSQL_HOST:-sqlserver}"
USER="${MSSQL_USER:-sa}"
PASS="${MSSQL_SA_PASSWORD}"
DB="${MSSQL_DB:-PTXYZ_DataWarehouse}"

echo "Starting PT XYZ Data Warehouse initialization on ${HOST}..."

for i in $(seq 1 15); do
    if $SQLCMD -S "$HOST" -U "$USER" -P "$PASS" -Q "SELECT 1" -C -N > /dev/null 2>&1; then
        echo "SQL Server connection established."
        break
    fi
    echo "Waiting for SQL Server ($i/15)..."
    sleep 3
done

# Create database if not exists
$SQLCMD -S "$HOST" -U "$USER" -P "$PASS" -C -N -Q "
IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = '${DB}')
BEGIN
    CREATE DATABASE [${DB}];
    PRINT 'Database ${DB} created.';
END
ELSE
BEGIN
    PRINT 'Database ${DB} already exists.';
END
"

# Apply normative schema only if dim.DimTime does not exist yet (idempotent)
TABLE_EXISTS=$($SQLCMD -S "$HOST" -U "$USER" -P "$PASS" -d "$DB" -C -N -h -1 -W -Q "SET NOCOUNT ON; SELECT CASE WHEN OBJECT_ID('dim.DimTime', 'U') IS NOT NULL THEN 1 ELSE 0 END;" | tr -d '[:space:]')

if [ "$TABLE_EXISTS" = "0" ]; then
    echo "Applying normative schema from /init-scripts/create-schema.sql..."
    $SQLCMD -S "$HOST" -U "$USER" -P "$PASS" -d "$DB" -C -N -b -i /init-scripts/create-schema.sql
    echo "Schema creation completed successfully."
else
    echo "Normative schema already exists; skipping re-creation."
fi

# Verify tables created
$SQLCMD -S "$HOST" -U "$USER" -P "$PASS" -d "$DB" -C -N -Q "
SET NOCOUNT ON;
SELECT s.name + '.' + t.name AS table_name
FROM sys.tables t
JOIN sys.schemas s ON t.schema_id = s.schema_id
WHERE s.name IN ('dim', 'fact', 'staging')
ORDER BY s.name, t.name;
"
