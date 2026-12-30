# Databricks notebook source
spark.sql("""
CREATE OR REPLACE TABLE workspace.retail.nb_gold_revenue_leakage AS
SELECT *,
  ROUND(100.0 * (failed_payment_loss + cancelled_loss + refunded_amount) / potential_revenue, 2) AS leakage_pct
FROM (
  SELECT
    date_trunc('month', order_date) AS month,
    COUNT(*) AS orders,
    ROUND(SUM(net_amount), 2) AS potential_revenue,
    ROUND(SUM(CASE WHEN payment_status = 'SUCCESS' AND delivery_status IN ('DELIVERED','IN_TRANSIT') THEN net_amount ELSE 0 END), 2) AS realized_revenue,
    ROUND(SUM(CASE WHEN payment_status = 'FAILED' THEN net_amount ELSE 0 END), 2) AS failed_payment_loss,
    ROUND(SUM(CASE WHEN payment_status = 'PENDING' THEN net_amount ELSE 0 END), 2) AS pending_payment_value,
    ROUND(SUM(CASE WHEN delivery_status = 'CANCELLED' THEN net_amount ELSE 0 END), 2) AS cancelled_loss,
    ROUND(SUM(COALESCE(refund_amount, 0)), 2) AS refunded_amount
  FROM workspace.retail.nb_silver_orders
  GROUP BY date_trunc('month', order_date)
)
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.retail.nb_gold_daily_sales AS
SELECT
  order_date,
  COUNT(*) AS orders,
  SUM(CASE WHEN payment_status = 'SUCCESS' THEN quantity ELSE 0 END) AS units_sold,
  ROUND(SUM(CASE WHEN payment_status = 'SUCCESS' AND delivery_status IN ('DELIVERED','IN_TRANSIT') THEN net_amount ELSE 0 END), 2) AS realized_revenue,
  SUM(CASE WHEN payment_status = 'FAILED' THEN 1 ELSE 0 END) AS failed_orders
FROM workspace.retail.nb_silver_orders
GROUP BY order_date
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.retail.nb_gold_payment_performance AS
SELECT
  payment_method,
  COUNT(*) AS orders,
  SUM(CASE WHEN payment_status = 'FAILED' THEN 1 ELSE 0 END) AS failed_orders,
  ROUND(100.0 * SUM(CASE WHEN payment_status = 'FAILED' THEN 1 ELSE 0 END) / COUNT(*), 2) AS failure_rate_pct,
  ROUND(SUM(CASE WHEN payment_status = 'FAILED' THEN net_amount ELSE 0 END), 2) AS failed_value
FROM workspace.retail.nb_silver_orders
GROUP BY payment_method
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.retail.nb_gold_delivery_performance AS
SELECT
  ship_state,
  COUNT(*) AS shipped_orders,
  ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
  ROUND(100.0 * SUM(CASE WHEN delivery_days > promised_days THEN 1 ELSE 0 END) / COUNT(*), 2) AS late_rate_pct,
  ROUND(100.0 * SUM(CASE WHEN delivery_status = 'RETURNED' THEN 1 ELSE 0 END) / COUNT(*), 2) AS return_rate_pct,
  ROUND(SUM(COALESCE(refund_amount, 0)), 2) AS refund_value
FROM workspace.retail.nb_silver_orders
WHERE delivery_status IN ('DELIVERED', 'RETURNED')
GROUP BY ship_state
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.retail.nb_gold_product_performance AS
SELECT
  p.product_id, p.product_name, p.category,
  COUNT(*) AS orders,
  SUM(o.quantity) AS units_sold,
  ROUND(SUM(o.net_amount), 2) AS revenue,
  ROUND(SUM(o.net_amount - o.quantity * p.unit_cost), 2) AS gross_profit,
  ROUND(100.0 * SUM(o.net_amount - o.quantity * p.unit_cost) / NULLIF(SUM(o.net_amount), 0), 2) AS margin_pct,
  ROUND(100.0 * SUM(CASE WHEN o.delivery_status = 'RETURNED' THEN 1 ELSE 0 END) / COUNT(*), 2) AS return_rate_pct
FROM workspace.retail.nb_silver_orders o
JOIN workspace.retail.nb_silver_products p ON o.product_id = p.product_id
WHERE o.payment_status = 'SUCCESS'
GROUP BY p.product_id, p.product_name, p.category
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.retail.nb_gold_customer_rfm AS
WITH base AS (
  SELECT customer_id,
         MAX(order_date) AS last_order,
         COUNT(*) AS frequency,
         SUM(net_amount) AS monetary
  FROM workspace.retail.nb_silver_orders
  WHERE payment_status = 'SUCCESS' AND delivery_status IN ('DELIVERED','IN_TRANSIT')
  GROUP BY customer_id
),
scored AS (
  SELECT b.*,
         DATEDIFF((SELECT MAX(order_date) FROM workspace.retail.nb_silver_orders), b.last_order) AS recency_days,
         NTILE(4) OVER (ORDER BY b.last_order) AS r_score,
         NTILE(4) OVER (ORDER BY b.frequency)  AS f_score,
         NTILE(4) OVER (ORDER BY b.monetary)   AS m_score
  FROM base b
)
SELECT s.customer_id, c.state, s.last_order, s.recency_days, s.frequency,
       ROUND(s.monetary, 2) AS monetary, s.r_score, s.f_score, s.m_score,
       CASE
         WHEN s.r_score = 4 AND s.f_score = 4 AND s.m_score = 4 THEN 'Champions'
         WHEN s.r_score >= 3 AND s.f_score >= 3 THEN 'Loyal'
         WHEN s.r_score = 1 AND (s.f_score >= 3 OR s.m_score >= 3) THEN 'At Risk'
         WHEN s.r_score = 1 THEN 'Lost'
         ELSE 'Regular'
       END AS segment
FROM scored s
LEFT JOIN workspace.retail.nb_silver_customers c ON s.customer_id = c.customer_id
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.retail.nb_gold_revenue_leakage ORDER BY month

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.retail.nb_gold_payment_performance ORDER BY failure_rate_pct DESC

# COMMAND ----------



# COMMAND ----------

