-- ============================================================================
-- PT XYZ Mining Data Warehouse - OLAP Analytical Queries
-- Demonstrates: SLICE, DICE, ROLL-UP, DRILL-DOWN, and PIVOT
-- ============================================================================
SET NOCOUNT ON;

PRINT '=== 1. OLAP SLICE: Equipment Usage in Region Kalimantan (Year 2025) ===';
SELECT
    de.equipment_type,
    COUNT(*) AS total_records,
    CAST(SUM(feu.operating_hours) AS DECIMAL(12,2)) AS total_operating_hours,
    CAST(SUM(feu.downtime_hours) AS DECIMAL(12,2)) AS total_downtime_hours,
    CAST(ROUND(AVG(CAST(feu.efficiency_ratio AS FLOAT)) * 100, 2) AS DECIMAL(5,2)) AS avg_efficiency_pct,
    CAST(SUM(feu.maintenance_cost) AS DECIMAL(14,2)) AS total_maintenance_cost
FROM fact.FactEquipmentUsage feu
JOIN dim.DimSite ds ON feu.site_key = ds.site_key
JOIN dim.DimTime dt ON feu.time_key = dt.time_key
JOIN dim.DimEquipment de ON feu.equipment_key = de.equipment_key
WHERE ds.region = 'Kalimantan' AND dt.year = 2025
GROUP BY de.equipment_type
ORDER BY total_operating_hours DESC;

PRINT '=== 2. OLAP DICE: Metal Production in Kalimantan & Papua on Morning/Night Shifts ===';
SELECT
    ds.region,
    dm.material_name,
    dsh.shift_name,
    COUNT(*) AS batches,
    CAST(SUM(fp.produced_volume) AS DECIMAL(12,2)) AS total_volume,
    CAST(SUM(fp.total_cost) AS DECIMAL(14,2)) AS total_production_cost
FROM fact.FactProduction fp
JOIN dim.DimSite ds ON fp.site_key = ds.site_key
JOIN dim.DimMaterial dm ON fp.material_key = dm.material_key
JOIN dim.DimShift dsh ON fp.shift_key = dsh.shift_key
WHERE dm.material_type = 'Metal'
  AND ds.region IN ('Kalimantan', 'Papua')
  AND dsh.shift_name IN ('Morning', 'Night')
GROUP BY ds.region, dm.material_name, dsh.shift_name
ORDER BY ds.region, total_volume DESC;

PRINT '=== 3. OLAP ROLL-UP: Financial Budget vs Actual by Region -> Site -> Grand Total ===';
SELECT
    ISNULL(ds.region, 'ALL REGIONS') AS region,
    ISNULL(ds.site_name, 'SUBTOTAL REGION') AS site_name,
    COUNT(*) AS tx_count,
    CAST(SUM(fft.budgeted_cost) AS DECIMAL(14,2)) AS total_budgeted,
    CAST(SUM(fft.actual_cost) AS DECIMAL(14,2)) AS total_actual,
    CAST(SUM(fft.variance_amount) AS DECIMAL(14,2)) AS total_variance
FROM fact.FactFinancialTransaction fft
JOIN dim.DimSite ds ON fft.site_key = ds.site_key
GROUP BY ROLLUP(ds.region, ds.site_name)
HAVING GROUPING(ds.site_name) = 1 OR ds.region = 'North'
ORDER BY GROUPING(ds.region), ds.region, GROUPING(ds.site_name), ds.site_name;

PRINT '=== 4. OLAP DRILL-DOWN: Production Hierarchy Year -> Quarter -> Month (Top 12) ===';
SELECT TOP 12
    dt.year,
    dt.quarter,
    dt.month,
    dt.month_name,
    COUNT(*) AS production_records,
    CAST(SUM(fp.produced_volume) AS DECIMAL(12,2)) AS total_volume,
    CAST(AVG(fp.unit_cost) AS DECIMAL(10,2)) AS avg_unit_cost,
    CAST(SUM(fp.total_cost) AS DECIMAL(14,2)) AS total_cost
FROM fact.FactProduction fp
JOIN dim.DimTime dt ON fp.time_key = dt.time_key
GROUP BY dt.year, dt.quarter, dt.month, dt.month_name
ORDER BY dt.year, dt.quarter, dt.month;

PRINT '=== 5. OLAP PIVOT: Produced Volume by Region x Material Name ===';
SELECT
    region,
    ISNULL([Coal], 0) AS Coal,
    ISNULL([Copper], 0) AS Copper,
    ISNULL([Gold], 0) AS Gold,
    ISNULL([Iron], 0) AS Iron,
    ISNULL([Nickel], 0) AS Nickel
FROM (
    SELECT ds.region, dm.material_name, fp.produced_volume
    FROM fact.FactProduction fp
    JOIN dim.DimSite ds ON fp.site_key = ds.site_key
    JOIN dim.DimMaterial dm ON fp.material_key = dm.material_key
) src
PIVOT (
    SUM(produced_volume)
    FOR material_name IN ([Coal], [Copper], [Gold], [Iron], [Nickel])
) pvt
ORDER BY region;

PRINT '=== 5B. OLAP PIVOT: Financial Transaction Count by Account Type x Variance Status ===';
SELECT
    account_type,
    ISNULL([Over Budget], 0) AS Over_Budget,
    ISNULL([Under Budget], 0) AS Under_Budget,
    ISNULL([On Budget], 0) AS On_Budget
FROM (
    SELECT da.account_type, fft.variance_status, fft.transaction_id
    FROM fact.FactFinancialTransaction fft
    JOIN dim.DimAccount da ON fft.account_key = da.account_key
) src
PIVOT (
    COUNT(transaction_id)
    FOR variance_status IN ([Over Budget], [Under Budget], [On Budget])
) pvt
ORDER BY account_type;
