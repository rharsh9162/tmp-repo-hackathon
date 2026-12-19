-- Values in Parquet are decimal INR. Returns affect net totals and discount rates.
SELECT f.snapshot_day, date_trunc('month', d.full_date) AS invoice_month,
       v.model_code, r.dealer_code, r.region, f.currency,
       SUM(f.units_sold) AS net_units,
       SUM(f.net_sales_amount) AS revenue,
       ROUND(SUM(CASE WHEN f.units_sold > 0 THEN f.net_sales_amount END)
             / NULLIF(SUM(CASE WHEN f.units_sold > 0 THEN f.units_sold END), 0), 2) AS asp,
       ROUND(100e0 * SUM(f.discount_amount) / NULLIF(SUM(f.gross_amount), 0), 2) AS discount_pct,
       ROUND(AVG(f.lead_days), 2) AS mean_lead_days,
       COUNT(f.lead_days) AS matched_first_sales
FROM fact_sales f
JOIN dim_date d ON d.date_key = f.date_key AND d.snapshot_day = f.snapshot_day
JOIN dim_dealer r ON r.dealer_key = f.dealer_key AND r.snapshot_day = f.snapshot_day
JOIN dim_vehicle v ON v.vehicle_key = f.vehicle_key AND v.snapshot_day = f.snapshot_day
GROUP BY f.snapshot_day, date_trunc('month', d.full_date), v.model_code, r.dealer_code, r.region, f.currency
ORDER BY 1, 2, 3, 4;
