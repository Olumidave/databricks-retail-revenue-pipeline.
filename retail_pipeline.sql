-- ============ BRONZE: raw files, only new ones each run ============
CREATE OR REFRESH STREAMING TABLE workspace.retail.dp_bronze_orders
AS SELECT *, current_timestamp() AS _ingest_ts, _metadata.file_path AS _source_file
FROM STREAM read_files('/Volumes/workspace/retail/landing/orders/', format => 'csv', header => true);

CREATE OR REFRESH STREAMING TABLE workspace.retail.dp_bronze_customers
AS SELECT *, current_timestamp() AS _ingest_ts, _metadata.file_path AS _source_file
FROM STREAM read_files('/Volumes/workspace/retail/landing/customers/', format => 'csv', header => true);

CREATE OR REFRESH STREAMING TABLE workspace.retail.dp_bronze_products
AS SELECT *, current_timestamp() AS _ingest_ts, _metadata.file_path AS _source_file
FROM STREAM read_files('/Volumes/workspace/retail/landing/products/', format => 'csv', header => true);

-- ============ SILVER: cleaned, with quality rules ============
CREATE OR REFRESH MATERIALIZED VIEW workspace.retail.dp_silver_orders (
  CONSTRAINT order_id_present EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT quantity_positive EXPECT (quantity > 0) ON VIOLATION DROP ROW,
  CONSTRAINT price_positive EXPECT (unit_price > 0) ON VIOLATION DROP ROW,
  CONSTRAINT date_not_future EXPECT (order_ts < TIMESTAMP'2027-01-01 00:00:00') ON VIOLATION DROP ROW,
  CONSTRAINT discount_in_range EXPECT (discount_pct BETWEEN 0 AND 100)
)
AS
WITH typed AS (
  SELECT
    TRY_CAST(order_id AS BIGINT) AS order_id,
    TRY_CAST(customer_id AS INT) AS customer_id,
    TRY_CAST(product_id AS INT) AS product_id,
    TRY_CAST(quantity AS INT) AS quantity,
    TRY_CAST(unit_price AS DOUBLE) AS unit_price,
    COALESCE(TRY_CAST(discount_pct AS INT), 0) AS discount_pct,
    TRY_CAST(order_ts AS TIMESTAMP) AS order_ts,
    UPPER(TRIM(payment_method)) AS payment_method,
    UPPER(TRIM(payment_status)) AS payment_status,
    UPPER(TRIM(delivery_status)) AS delivery_status,
    INITCAP(TRIM(ship_state)) AS ship_state,
    TRY_CAST(promised_days AS INT) AS promised_days,
    TRY_CAST(delivery_days AS INT) AS delivery_days,
    TRY_CAST(refund_amount AS DOUBLE) AS refund_amount,
    TRIM(channel) AS channel,
    _ingest_ts
  FROM workspace.retail.dp_bronze_orders
),
ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _ingest_ts DESC) AS rn
  FROM typed
)
SELECT
  order_id, customer_id, product_id, quantity, unit_price, discount_pct, order_ts,
  CAST(order_ts AS DATE) AS order_date,
  payment_method, payment_status, delivery_status, ship_state,
  promised_days, delivery_days, refund_amount, channel,
  ROUND(quantity * unit_price, 2) AS gross_amount,
  ROUND(quantity * unit_price * (1 - discount_pct / 100.0), 2) AS net_amount
FROM ranked
WHERE rn = 1;

CREATE OR REFRESH MATERIALIZED VIEW workspace.retail.dp_silver_customers (
  CONSTRAINT customer_id_present EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW
)
AS
SELECT customer_id, state, signup_date,
       CASE WHEN email RLIKE '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$' THEN LOWER(email) END AS email
FROM (
  SELECT TRY_CAST(customer_id AS INT) AS customer_id,
         INITCAP(TRIM(state)) AS state,
         TRY_CAST(signup_date AS DATE) AS signup_date,
         TRIM(email) AS email,
         ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY _ingest_ts DESC) AS rn
  FROM workspace.retail.dp_bronze_customers
)
WHERE rn = 1;

CREATE OR REFRESH MATERIALIZED VIEW workspace.retail.dp_silver_products (
  CONSTRAINT product_id_present EXPECT (product_id IS NOT NULL) ON VIOLATION DROP ROW
)
AS
SELECT TRY_CAST(product_id AS INT) AS product_id, TRIM(category) AS category,
       TRIM(product_name) AS product_name,
       TRY_CAST(unit_price AS DOUBLE) AS unit_price, TRY_CAST(unit_cost AS DOUBLE) AS unit_cost
FROM workspace.retail.dp_bronze_products;

-- ============ GOLD: business answers ============
CREATE OR REFRESH MATERIALIZED VIEW workspace.retail.dp_gold_revenue_leakage
AS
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
  FROM workspace.retail.dp_silver_orders
  GROUP BY date_trunc('month', order_date)
);

CREATE OR REFRESH MATERIALIZED VIEW workspace.retail.dp_gold_payment_performance
AS
SELECT payment_method,
  COUNT(*) AS orders,
  SUM(CASE WHEN payment_status = 'FAILED' THEN 1 ELSE 0 END) AS failed_orders,
  ROUND(100.0 * SUM(CASE WHEN payment_status = 'FAILED' THEN 1 ELSE 0 END) / COUNT(*), 2) AS failure_rate_pct,
  ROUND(SUM(CASE WHEN payment_status = 'FAILED' THEN net_amount ELSE 0 END), 2) AS failed_value
FROM workspace.retail.dp_silver_orders
GROUP BY payment_method;

CREATE OR REFRESH MATERIALIZED VIEW workspace.retail.dp_gold_delivery_performance
AS
SELECT ship_state,
  COUNT(*) AS shipped_orders,
  ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
  ROUND(100.0 * SUM(CASE WHEN delivery_days > promised_days THEN 1 ELSE 0 END) / COUNT(*), 2) AS late_rate_pct,
  ROUND(100.0 * SUM(CASE WHEN delivery_status = 'RETURNED' THEN 1 ELSE 0 END) / COUNT(*), 2) AS return_rate_pct,
  ROUND(SUM(COALESCE(refund_amount, 0)), 2) AS refund_value
FROM workspace.retail.dp_silver_orders
WHERE delivery_status IN ('DELIVERED', 'RETURNED')
GROUP BY ship_state;