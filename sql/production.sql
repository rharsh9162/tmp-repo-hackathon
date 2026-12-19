-- Athena database abc_motors_gold. Each snapshot contains the full active history.
SELECT f.snapshot_day, d.full_date, p.plant_code, v.model_code,
       SUM(f.units_produced) AS volume,
       ROUND(SUM(CAST(f.actual_hours AS DOUBLE)) / SUM(f.units_produced), 2) AS hours_per_vehicle,
       COUNT(f.first_pass_flag) AS inspected,
       COUNT(*) - COUNT(f.first_pass_flag) AS missing_quality,
       ROUND(100e0 * SUM(f.first_pass_flag) / NULLIF(COUNT(f.first_pass_flag), 0), 2) AS first_pass_pct,
       ROUND(100e0 * SUM(f.defect_count) / SUM(f.units_produced), 2) AS reported_defects_per_100,
       ROUND(SUM(CAST(f.rework_hours AS DOUBLE)) / SUM(f.units_produced), 2) AS reported_rework_per_vehicle
FROM fact_production f
JOIN dim_date d ON d.date_key = f.date_key AND d.snapshot_day = f.snapshot_day
JOIN dim_plant p ON p.plant_key = f.plant_key AND p.snapshot_day = f.snapshot_day
JOIN dim_vehicle v ON v.vehicle_key = f.vehicle_key AND v.snapshot_day = f.snapshot_day
WHERE f.units_produced > 0
GROUP BY f.snapshot_day, d.full_date, p.plant_code, v.model_code
ORDER BY 1, 2, 3, 4;
