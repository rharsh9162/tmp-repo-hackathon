-- Query 1. Run each statement separately in Athena.
-- Aggregate each fact first so production orders cannot multiply invoice lines.
WITH production AS (
    SELECT snapshot_day, COUNT(*) AS completed_orders,
           COUNT(first_pass_flag) AS orders_with_quality
    FROM abc_motors_gold.fact_production
    WHERE snapshot_day IN ('day1', 'day2')
    GROUP BY snapshot_day
),
sales AS (
    SELECT snapshot_day, COUNT(*) AS active_sales_lines,
           SUM(net_sales_amount) AS net_inr
    FROM abc_motors_gold.fact_sales
    WHERE snapshot_day IN ('day1', 'day2')
    GROUP BY snapshot_day
)
SELECT snapshot_day, completed_orders, orders_with_quality, active_sales_lines, net_inr,
       net_inr - LAG(net_inr) OVER (ORDER BY snapshot_day) AS revenue_change_inr
FROM production FULL OUTER JOIN sales USING (snapshot_day)
ORDER BY snapshot_day;

-- Query 2. Explain the revenue change at the invoice-line level.
-- batch_id identifies the last change. snapshot_day identifies the complete snapshot.
WITH baseline AS (
    SELECT * FROM abc_motors_gold.fact_sales WHERE snapshot_day = 'day1'
),
updated AS (
    SELECT * FROM abc_motors_gold.fact_sales WHERE snapshot_day = 'day2'
)
SELECT COALESCE(b.invoice_id, u.invoice_id) AS invoice_id,
       COALESCE(b.invoice_line_no, u.invoice_line_no) AS invoice_line_no,
       CASE WHEN b.invoice_id IS NULL THEN 'INSERT'
            WHEN u.invoice_id IS NULL THEN 'DELETE'
            ELSE 'UPDATE' END AS change_type,
       b.net_sales_amount AS day1_inr, u.net_sales_amount AS day2_inr,
       COALESCE(u.net_sales_amount, 0) - COALESCE(b.net_sales_amount, 0) AS change_inr
FROM baseline b FULL OUTER JOIN updated u
    ON b.invoice_id = u.invoice_id AND b.invoice_line_no = u.invoice_line_no
WHERE b.invoice_id IS NULL OR u.invoice_id IS NULL OR u.batch_id = 'day2'
ORDER BY 1, 2;
