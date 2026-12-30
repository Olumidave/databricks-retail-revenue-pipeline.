# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

S = "workspace.retail"

# Step 1: fix types safely (bad values become null instead of crashing)
typed = spark.table(f"{S}.nb_bronze_orders").select(
    F.expr("try_cast(order_id AS BIGINT)").alias("order_id"),
    F.expr("try_cast(customer_id AS INT)").alias("customer_id"),
    F.expr("try_cast(product_id AS INT)").alias("product_id"),
    F.expr("try_cast(quantity AS INT)").alias("quantity"),
    F.expr("try_cast(unit_price AS DOUBLE)").alias("unit_price"),
    F.expr("coalesce(try_cast(discount_pct AS INT), 0)").alias("discount_pct"),
    F.expr("try_cast(order_ts AS TIMESTAMP)").alias("order_ts"),
    F.upper(F.trim("payment_method")).alias("payment_method"),
    F.upper(F.trim("payment_status")).alias("payment_status"),
    F.upper(F.trim("delivery_status")).alias("delivery_status"),
    F.initcap(F.trim("ship_state")).alias("ship_state"),
    F.expr("try_cast(promised_days AS INT)").alias("promised_days"),
    F.expr("try_cast(delivery_days AS INT)").alias("delivery_days"),
    F.expr("try_cast(refund_amount AS DOUBLE)").alias("refund_amount"),
    F.trim("channel").alias("channel"),
    "_ingest_ts"
)

# Step 2: remove duplicates, keeping the most recently arrived copy of each order
w = Window.partitionBy("order_id").orderBy(F.col("_ingest_ts").desc())
dedup = typed.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

# Step 3: decide which rows are valid
is_valid = F.coalesce(
    F.col("order_id").isNotNull()
    & (F.col("quantity") > 0)
    & (F.col("unit_price") > 0)
    & (F.col("order_ts") <= F.current_timestamp()),
    F.lit(False)
)

good = (
    dedup.filter(is_valid)
    .withColumn("order_date", F.to_date("order_ts"))
    .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn("net_amount", F.round(F.col("gross_amount") * (1 - F.col("discount_pct") / 100), 2))
)

# Step 4: bad rows go to a "quarantine" table with a reason, not into the bin
bad = dedup.filter(~is_valid).withColumn(
    "reject_reason",
    F.when(F.col("quantity").isNull(), "missing quantity")
     .when(F.col("quantity") <= 0, "non-positive quantity")
     .when(F.col("unit_price").isNull(), "bad price")
     .when(F.col("order_ts") > F.current_timestamp(), "future date")
     .otherwise("other")
)

good.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.nb_silver_orders")
bad.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.nb_quarantine_orders")

# COMMAND ----------

cust = (
    spark.table(f"{S}.nb_bronze_customers")
    .select(
        F.expr("try_cast(customer_id AS INT)").alias("customer_id"),
        F.initcap(F.trim("state")).alias("state"),
        F.expr("try_cast(signup_date AS DATE)").alias("signup_date"),
        F.when(F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"), F.lower(F.trim("email"))).alias("email"),
        "_ingest_ts"
    )
    .withColumn("rn", F.row_number().over(Window.partitionBy("customer_id").orderBy(F.col("_ingest_ts").desc())))
    .filter("rn = 1").drop("rn", "_ingest_ts")
)
cust.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.nb_silver_customers")

prod = (
    spark.table(f"{S}.nb_bronze_products")
    .select(
        F.expr("try_cast(product_id AS INT)").alias("product_id"),
        F.trim("category").alias("category"),
        F.trim("product_name").alias("product_name"),
        F.expr("try_cast(unit_price AS DOUBLE)").alias("unit_price"),
        F.expr("try_cast(unit_cost AS DOUBLE)").alias("unit_cost")
    )
)
prod.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.nb_silver_products")

# COMMAND ----------

b = spark.table(f"{S}.nb_bronze_orders")
total = b.count()
distinct = b.select("order_id").distinct().count()
good_n = spark.table(f"{S}.nb_silver_orders").count()
bad_n = spark.table(f"{S}.nb_quarantine_orders").count()

print(f"Bronze rows:          {total:,}")
print(f"Duplicates removed:   {total - distinct:,}")
print(f"Silver (clean) rows:  {good_n:,}")
print(f"Quarantined rows:     {bad_n:,}")
print("Check (must be 0):   ", distinct - good_n - bad_n)

display(spark.sql(f"SELECT reject_reason, COUNT(*) AS rows FROM {S}.nb_quarantine_orders GROUP BY reject_reason ORDER BY rows DESC"))

# COMMAND ----------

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



# COMMAND ----------

