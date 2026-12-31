-- ============================================================================
-- PT XYZ Mining Data Warehouse - Automated Validation Suite
-- Checks: (1) Normative Schema Compliance, (2) Referential Integrity (0 Orphans),
--         (3) Data Quality (Duplicates & Ranges), (4) Aggregates & README KPIs
-- Run with:
--   docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd \
--     -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -d PTXYZ_DataWarehouse -C -N -i /tests/validate.sql
-- ============================================================================
SET NOCOUNT ON;

DECLARE @results TABLE (
    test_id INT IDENTITY(1,1),
    category VARCHAR(30),
    test_name VARCHAR(100),
    expected_val VARCHAR(60),
    actual_val VARCHAR(60),
    status VARCHAR(10)
);

-- ----------------------------------------------------------------------------
-- 1. SCHEMA COMPLIANCE CHECKS (Normative README / init-scripts/create-schema.sql)
-- ----------------------------------------------------------------------------
DECLARE @schema_cnt INT = (
    SELECT COUNT(*) FROM sys.schemas WHERE name IN ('dim', 'fact', 'staging')
);
INSERT INTO @results (category, test_name, expected_val, actual_val, status)
VALUES ('SCHEMA', '3 Required Schemas (dim, fact, staging)', '3', CAST(@schema_cnt AS VARCHAR(20)),
        CASE WHEN @schema_cnt = 3 THEN 'PASS' ELSE 'FAIL' END);

DECLARE @table_cnt INT = (
    SELECT COUNT(*) FROM sys.tables t
    JOIN sys.schemas s ON t.schema_id = s.schema_id
    WHERE s.name + '.' + t.name IN (
        'dim.DimTime', 'dim.DimSite', 'dim.DimEquipment', 'dim.DimMaterial',
        'dim.DimEmployee', 'dim.DimShift', 'dim.DimProject', 'dim.DimAccount',
        'fact.FactEquipmentUsage', 'fact.FactProduction', 'fact.FactFinancialTransaction',
        'staging.EquipmentUsage', 'staging.Production', 'staging.FinancialTransaction'
    )
);
INSERT INTO @results (category, test_name, expected_val, actual_val, status)
VALUES ('SCHEMA', '14 Normative Tables Present', '14', CAST(@table_cnt AS VARCHAR(20)),
        CASE WHEN @table_cnt = 14 THEN 'PASS' ELSE 'FAIL' END);

DECLARE @computed_cnt INT = (
    SELECT COUNT(*) FROM sys.computed_columns c
    JOIN sys.tables t ON c.object_id = t.object_id
    WHERE c.name IN ('efficiency_ratio', 'total_cost', 'variance_amount', 'variance_percentage')
);
INSERT INTO @results (category, test_name, expected_val, actual_val, status)
VALUES ('SCHEMA', '4 Computed Metric Columns Exist', '4', CAST(@computed_cnt AS VARCHAR(20)),
        CASE WHEN @computed_cnt = 4 THEN 'PASS' ELSE 'FAIL' END);

DECLARE @fk_cnt INT = (SELECT COUNT(*) FROM sys.foreign_keys);
INSERT INTO @results (category, test_name, expected_val, actual_val, status)
VALUES ('SCHEMA', '12 Foreign Key Constraints Defined', '12', CAST(@fk_cnt AS VARCHAR(20)),
        CASE WHEN @fk_cnt = 12 THEN 'PASS' ELSE 'FAIL' END);

-- ----------------------------------------------------------------------------
-- 2. REFERENTIAL INTEGRITY CHECKS (0 ORPHAN ROWS ACROSS ALL 12 FKs)
-- ----------------------------------------------------------------------------
DECLARE @orphan_eq INT = (
    SELECT COUNT(*) FROM fact.FactEquipmentUsage f
    LEFT JOIN dim.DimTime t ON f.time_key = t.time_key
    LEFT JOIN dim.DimSite s ON f.site_key = s.site_key
    LEFT JOIN dim.DimEquipment e ON f.equipment_key = e.equipment_key
    WHERE t.time_key IS NULL OR s.site_key IS NULL OR e.equipment_key IS NULL
);
INSERT INTO @results (category, test_name, expected_val, actual_val, status)
VALUES ('INTEGRITY', 'FactEquipmentUsage Orphan FKs', '0', CAST(@orphan_eq AS VARCHAR(20)),
        CASE WHEN @orphan_eq = 0 THEN 'PASS' ELSE 'FAIL' END);

DECLARE @orphan_pr INT = (
    SELECT COUNT(*) FROM fact.FactProduction f
    LEFT JOIN dim.DimTime t ON f.time_key = t.time_key
    LEFT JOIN dim.DimSite s ON f.site_key = s.site_key
    LEFT JOIN dim.DimMaterial m ON f.material_key = m.material_key
    LEFT JOIN dim.DimEmployee emp ON f.employee_key = emp.employee_key
    LEFT JOIN dim.DimShift sh ON f.shift_key = sh.shift_key
    WHERE t.time_key IS NULL OR s.site_key IS NULL OR m.material_key IS NULL
       OR emp.employee_key IS NULL OR sh.shift_key IS NULL
);
INSERT INTO @results (category, test_name, expected_val, actual_val, status)
VALUES ('INTEGRITY', 'FactProduction Orphan FKs', '0', CAST(@orphan_pr AS VARCHAR(20)),
        CASE WHEN @orphan_pr = 0 THEN 'PASS' ELSE 'FAIL' END);

DECLARE @orphan_fin INT = (
    SELECT COUNT(*) FROM fact.FactFinancialTransaction f
    LEFT JOIN dim.DimTime t ON f.time_key = t.time_key
    LEFT JOIN dim.DimSite s ON f.site_key = s.site_key
    LEFT JOIN dim.DimProject p ON f.project_key = p.project_key
    LEFT JOIN dim.DimAccount a ON f.account_key = a.account_key
    WHERE t.time_key IS NULL OR s.site_key IS NULL OR p.project_key IS NULL OR a.account_key IS NULL
);
INSERT INTO @results (category, test_name, expected_val, actual_val, status)
VALUES ('INTEGRITY', 'FactFinancialTransaction Orphan FKs', '0', CAST(@orphan_fin AS VARCHAR(20)),
        CASE WHEN @orphan_fin = 0 THEN 'PASS' ELSE 'FAIL' END);

-- ----------------------------------------------------------------------------
-- 3. DATA QUALITY CHECKS (DUPLICATES & VALUE RANGES)
-- ----------------------------------------------------------------------------
DECLARE @dup_facts INT = (
    (SELECT COUNT(*) - COUNT(DISTINCT equipment_usage_id) FROM fact.FactEquipmentUsage) +
    (SELECT COUNT(*) - COUNT(DISTINCT production_id) FROM fact.FactProduction) +
    (SELECT COUNT(*) - COUNT(DISTINCT transaction_id) FROM fact.FactFinancialTransaction)
);
INSERT INTO @results (category, test_name, expected_val, actual_val, status)
VALUES ('DATA_QUALITY', 'Duplicate Business Keys in Fact Tables', '0', CAST(@dup_facts AS VARCHAR(20)),
        CASE WHEN @dup_facts = 0 THEN 'PASS' ELSE 'FAIL' END);

DECLARE @invalid_ranges INT = (
    (SELECT COUNT(*) FROM fact.FactEquipmentUsage
     WHERE operating_hours < 0 OR downtime_hours < 0 OR fuel_consumption < 0 OR maintenance_cost < 0
        OR efficiency_ratio < 0 OR efficiency_ratio > 1) +
    (SELECT COUNT(*) FROM fact.FactProduction
     WHERE produced_volume < 0 OR unit_cost < 0 OR material_quantity < 0) +
    (SELECT COUNT(*) FROM fact.FactFinancialTransaction
     WHERE budgeted_cost < 0 OR actual_cost < 0)
);
INSERT INTO @results (category, test_name, expected_val, actual_val, status)
VALUES ('DATA_QUALITY', 'Negative Metrics or Out-of-Bounds Efficiency', '0', CAST(@invalid_ranges AS VARCHAR(20)),
        CASE WHEN @invalid_ranges = 0 THEN 'PASS' ELSE 'FAIL' END);

-- ----------------------------------------------------------------------------
-- 4. AGGREGATE & README DIMENSION/KPI PARITY CHECKS
-- ----------------------------------------------------------------------------
DECLARE @c_time INT = (SELECT COUNT(*) FROM dim.DimTime);
DECLARE @c_equip INT = (SELECT COUNT(*) FROM dim.DimEquipment);
DECLARE @c_mat INT = (SELECT COUNT(*) FROM dim.DimMaterial);
DECLARE @c_emp INT = (SELECT COUNT(*) FROM dim.DimEmployee);
DECLARE @c_shift INT = (SELECT COUNT(*) FROM dim.DimShift);
DECLARE @c_proj INT = (SELECT COUNT(*) FROM dim.DimProject);
DECLARE @c_acc INT = (SELECT COUNT(*) FROM dim.DimAccount);
DECLARE @c_site INT = (SELECT COUNT(*) FROM dim.DimSite);

INSERT INTO @results (category, test_name, expected_val, actual_val, status) VALUES
('AGGREGATE', 'DimTime Row Count (Matches README 830)', '830', CAST(@c_time AS VARCHAR(20)), CASE WHEN @c_time = 830 THEN 'PASS' ELSE 'FAIL' END),
('AGGREGATE', 'DimEquipment Row Count (Matches README 6)', '6', CAST(@c_equip AS VARCHAR(20)), CASE WHEN @c_equip = 6 THEN 'PASS' ELSE 'FAIL' END),
('AGGREGATE', 'DimMaterial Row Count (Matches README 5)', '5', CAST(@c_mat AS VARCHAR(20)), CASE WHEN @c_mat = 5 THEN 'PASS' ELSE 'FAIL' END),
('AGGREGATE', 'DimEmployee Row Count (Matches README 10)', '10', CAST(@c_emp AS VARCHAR(20)), CASE WHEN @c_emp = 10 THEN 'PASS' ELSE 'FAIL' END),
('AGGREGATE', 'DimShift Row Count (Matches README 3)', '3', CAST(@c_shift AS VARCHAR(20)), CASE WHEN @c_shift = 3 THEN 'PASS' ELSE 'FAIL' END),
('AGGREGATE', 'DimProject Row Count (Matches README 50)', '50', CAST(@c_proj AS VARCHAR(20)), CASE WHEN @c_proj = 50 THEN 'PASS' ELSE 'FAIL' END),
('AGGREGATE', 'DimAccount Row Count (Matches README 30)', '30', CAST(@c_acc AS VARCHAR(20)), CASE WHEN @c_acc = 30 THEN 'PASS' ELSE 'FAIL' END),
('AGGREGATE', 'DimSite Deduplicated Count (Clean Grain)', '30', CAST(@c_site AS VARCHAR(20)), CASE WHEN @c_site = 30 THEN 'PASS' ELSE 'FAIL' END);

DECLARE @f_eq INT = (SELECT COUNT(*) FROM fact.FactEquipmentUsage);
DECLARE @f_pr INT = (SELECT COUNT(*) FROM fact.FactProduction);
DECLARE @f_fi INT = (SELECT COUNT(*) FROM fact.FactFinancialTransaction);

INSERT INTO @results (category, test_name, expected_val, actual_val, status) VALUES
('AGGREGATE', 'FactEquipmentUsage Exact Source Grain (1150)', '1150', CAST(@f_eq AS VARCHAR(20)), CASE WHEN @f_eq = 1150 THEN 'PASS' ELSE 'FAIL' END),
('AGGREGATE', 'FactProduction Exact Source Grain (1150)', '1150', CAST(@f_pr AS VARCHAR(20)), CASE WHEN @f_pr = 1150 THEN 'PASS' ELSE 'FAIL' END),
('AGGREGATE', 'FactFinancialTransaction Exact Source Grain (1150)', '1150', CAST(@f_fi AS VARCHAR(20)), CASE WHEN @f_fi = 1150 THEN 'PASS' ELSE 'FAIL' END);

DECLARE @avg_eff DECIMAL(5,2) = (SELECT CAST(ROUND(AVG(CAST(efficiency_ratio AS FLOAT)) * 100, 2) AS DECIMAL(5,2)) FROM fact.FactEquipmentUsage);
DECLARE @metal_vol DECIMAL(12,2) = (SELECT SUM(fp.produced_volume) FROM fact.FactProduction fp JOIN dim.DimMaterial m ON fp.material_key = m.material_key WHERE m.material_type = 'Metal');
DECLARE @ore_vol DECIMAL(12,2) = (SELECT SUM(fp.produced_volume) FROM fact.FactProduction fp JOIN dim.DimMaterial m ON fp.material_key = m.material_key WHERE m.material_type = 'Ore');
DECLARE @tot_bud DECIMAL(14,2) = (SELECT SUM(budgeted_cost) FROM fact.FactFinancialTransaction);
DECLARE @tot_act DECIMAL(14,2) = (SELECT SUM(actual_cost) FROM fact.FactFinancialTransaction);

INSERT INTO @results (category, test_name, expected_val, actual_val, status) VALUES
('KPI', 'Overall Equipment Efficiency (%) (~95.6%)', '95.61', CAST(@avg_eff AS VARCHAR(20)), CASE WHEN @avg_eff BETWEEN 95.50 AND 95.70 THEN 'PASS' ELSE 'FAIL' END),
('KPI', 'Total Produced Volume - Metal', '243078.00', CAST(@metal_vol AS VARCHAR(20)), CASE WHEN @metal_vol = 243078.00 THEN 'PASS' ELSE 'FAIL' END),
('KPI', 'Total Produced Volume - Ore', '63561.00', CAST(@ore_vol AS VARCHAR(20)), CASE WHEN @ore_vol = 63561.00 THEN 'PASS' ELSE 'FAIL' END),
('KPI', 'Total Budgeted Cost Matches Source CSV', '119532547.00', CAST(@tot_bud AS VARCHAR(20)), CASE WHEN @tot_bud = 119532547.00 THEN 'PASS' ELSE 'FAIL' END),
('KPI', 'Total Actual Cost Matches Source CSV', '127350159.00', CAST(@tot_act AS VARCHAR(20)), CASE WHEN @tot_act = 127350159.00 THEN 'PASS' ELSE 'FAIL' END);

-- Print full validation report
SELECT
    test_id,
    category,
    test_name,
    expected_val,
    actual_val,
    status
FROM @results
ORDER BY test_id;

DECLARE @fail_count INT = (SELECT COUNT(*) FROM @results WHERE status = 'FAIL');
DECLARE @total_tests INT = (SELECT COUNT(*) FROM @results);

PRINT '====================================================================';
PRINT 'VALIDATION SUMMARY: ' + CAST((@total_tests - @fail_count) AS VARCHAR(10)) + '/' + CAST(@total_tests AS VARCHAR(10)) + ' TESTS PASSED.';
PRINT '====================================================================';

IF @fail_count > 0
BEGIN
    THROW 50001, 'One or more Data Warehouse validation checks FAILED!', 1;
END
