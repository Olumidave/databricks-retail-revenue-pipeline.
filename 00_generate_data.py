# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.retail;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.retail.landing;

# COMMAND ----------

BASE = "/Volumes/workspace/retail/landing"
for folder in ["orders", "customers", "products"]:
    dbutils.fs.mkdirs(f"{BASE}/{folder}")
display(dbutils.fs.ls(BASE))

# COMMAND ----------

from pyspark.sql import functions as F

BASE = "/Volumes/workspace/retail/landing"
ROWS = 2_000_000   # orders per batch. Lower to 500_000 if your account is slow.

# COMMAND ----------

def land(df, folder, prefix, parts=1):
    """Write a DataFrame as CSV part-files and drop them into the landing folder."""
    tmp = f"{BASE}/_tmp/{prefix}"
    df.repartition(parts).write.mode("overwrite").option("header", True).csv(tmp)
    for f in dbutils.fs.ls(tmp):
        if f.name.startswith("part-"):
            dbutils.fs.cp(f.path, f"{BASE}/{folder}/{prefix}_{f.name}")
    dbutils.fs.rm(tmp, True)

# COMMAND ----------

def pick(values, seed):
    """Pick a random value from a list, one per row."""
    arr = F.array(*[F.lit(v) for v in values])
    return arr[(F.floor(F.rand(seed) * len(values))).cast("int")]

# COMMAND ----------

categories = ["Electronics","Fashion","Home & Kitchen","Beauty","Grocery","Sports","Phones & Tablets","Baby"]

products = (
    spark.range(1, 2001).withColumnRenamed("id", "product_id")
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("category", pick(categories, 1))
    .withColumn("product_name", F.concat(F.lit("Product_"), F.col("product_id")))
    .withColumn("unit_price", F.round(500 + F.pow(((F.col("product_id") * 7919) % 1000) / 1000, 3) * 500000, 2))
    .withColumn("unit_cost", F.round(F.col("unit_price") * (0.55 + F.rand(2) * 0.3), 2))
)
land(products, "products", "products")

# COMMAND ----------

categories = ["Electronics","Fashion","Home & Kitchen","Beauty","Grocery","Sports","Phones & Tablets","Baby"]

products = (
    spark.range(1, 2001).withColumnRenamed("id", "product_id")
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("category", pick(categories, 1))
    .withColumn("product_name", F.concat(F.lit("Product_"), F.col("product_id")))
    .withColumn("unit_price", F.round(500 + F.pow(((F.col("product_id") * 7919) % 1000) / 1000, 3) * 500000, 2))
    .withColumn("unit_cost", F.round(F.col("unit_price") * (0.55 + F.rand(2) * 0.3), 2))
)
land(products, "products", "products")

# COMMAND ----------

states = ["Lagos","Abuja","Rivers","Kano","Oyo","Abia","Enugu","Anambra","Kaduna","Delta"]

customers = (
    spark.range(1, 200001).withColumnRenamed("id", "customer_id")
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("state_raw", pick(states, 3))
    .withColumn("state",
        F.when(F.rand(4) < 0.05, F.upper("state_raw"))
         .when(F.rand(5) < 0.05, F.concat(F.lower("state_raw"), F.lit("  ")))
         .otherwise(F.col("state_raw")))
    .drop("state_raw")
    .withColumn("signup_date", F.date_add(F.lit("2023-01-01").cast("date"), (F.rand(6) * 1300).cast("int")))
    .withColumn("email",
        F.when(F.rand(7) < 0.03, F.lit("invalid_email"))
         .otherwise(F.concat(F.lit("user"), F.col("customer_id"), F.lit("@mail.com"))))
)
land(customers, "customers", "customers")

# COMMAND ----------

def make_orders(batch_no, start_id, n_rows, start_date, days):
    methods  = ["Card", "Bank Transfer", "USSD", "Wallet", "Pay on Delivery"]
    fail_p   = [0.05, 0.09, 0.15, 0.03, 0.02]      # each method fails at a different rate
    ship_states = ["Lagos","Abuja","Rivers","Kano","Oyo","Abia","Enugu","Anambra","Kaduna","Delta"]
    channels = ["Web", "Android", "iOS", "WhatsApp"]
    discounts = [0, 0, 0, 5, 10, 15, 20, 30]

    df = (
        spark.range(start_id, start_id + n_rows).withColumnRenamed("id", "order_id")
        .withColumn("customer_id", (F.pow(F.rand(11), 2) * 200000 + 1).cast("int"))
        .withColumn("product_id",  (F.pow(F.rand(12), 1.5) * 2000 + 1).cast("int"))
        .withColumn("quantity",    (F.floor(F.pow(F.rand(14), 3) * 5) + 1).cast("int"))
        .withColumn("unit_price",  F.round(500 + F.pow(((F.col("product_id") * 7919) % 1000) / 1000, 3) * 500000, 2))
        .withColumn("discount_pct", pick(discounts, 15))
        .withColumn("m_idx", F.floor(F.rand(16) * 5).cast("int"))
        .withColumn("payment_method", F.array(*[F.lit(m) for m in methods])[F.col("m_idx")])
        .withColumn("fail_p", F.array(*[F.lit(p) for p in fail_p])[F.col("m_idx")])
        .withColumn("r_pay", F.rand(17))
        .withColumn("payment_status",
            F.when(F.col("r_pay") < F.col("fail_p"), "FAILED")
             .when(F.col("r_pay") < F.col("fail_p") + 0.03, "PENDING")
             .otherwise("SUCCESS"))
        .withColumn("ship_state", pick(ship_states, 18))
        .withColumn("channel", pick(channels, 19))
        .withColumn("r_del", F.rand(21))
        .withColumn("delivery_status",
            F.when(F.col("payment_status") != "SUCCESS", "NOT_SHIPPED")
             .when(F.col("r_del") < 0.04, "CANCELLED")
             .when(F.col("r_del") < 0.10, "RETURNED")
             .when(F.col("r_del") < 0.13, "IN_TRANSIT")
             .otherwise("DELIVERED"))
        .withColumn("promised_days", F.lit(3))
        .withColumn("delivery_days",
            F.when(F.col("delivery_status").isin("DELIVERED", "RETURNED"),
                (F.when(F.col("ship_state").isin("Kano", "Kaduna"), 3)
                  .when(F.col("ship_state").isin("Lagos", "Abuja"), 1)
                  .otherwise(2) + F.floor(F.rand(22) * 4)).cast("int")))
        .withColumn("refund_amount",
            F.when(F.col("delivery_status") == "RETURNED",
                F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct") / 100), 2)))
        .withColumn("order_ts", F.date_format(
            (F.unix_timestamp(F.lit(start_date).cast("timestamp")) + F.rand(23) * days * 86400).cast("timestamp"),
            "yyyy-MM-dd HH:mm:ss"))
    )

    # ---- Add real-world mess ----
    messy = (
        df
        .withColumn("customer_id", F.when(F.rand(31) < 0.005, F.lit(999999)).otherwise(F.col("customer_id")))   # customer that doesn't exist
        .withColumn("quantity",
            F.when(F.rand(32) < 0.01, F.lit(None).cast("int"))                                                   # missing quantity
             .when(F.rand(33) < 0.005, F.lit(-1))                                                                # negative quantity
             .otherwise(F.col("quantity")))
        .withColumn("unit_price", F.when(F.rand(34) < 0.003, F.lit("N/A")).otherwise(F.col("unit_price").cast("string")))  # text in a number column
        .withColumn("payment_method", F.when(F.rand(35) < 0.05, F.upper("payment_method")).otherwise(F.col("payment_method")))
        .withColumn("ship_state", F.when(F.rand(36) < 0.05, F.concat(F.lower("ship_state"), F.lit("  "))).otherwise(F.col("ship_state")))
        .withColumn("order_ts", F.when(F.rand(37) < 0.001, F.lit("2099-01-01 00:00:00")).otherwise(F.col("order_ts")))  # date in the future
        .select("order_id","customer_id","product_id","quantity","unit_price","discount_pct","order_ts",
                "payment_method","payment_status","delivery_status","ship_state","promised_days",
                "delivery_days","refund_amount","channel")
    )
    messy = messy.unionByName(messy.sample(0.01, seed=7))      # ~1% exact duplicate rows

    land(messy, "orders", f"orders_b{batch_no}", parts=4)

# COMMAND ----------

make_orders(1, 1,         ROWS, "2026-01-01", 31)    # January
make_orders(2, ROWS + 1,  ROWS, "2026-02-01", 28)    # February

# COMMAND ----------

orders_raw = spark.read.option("header", True).csv(f"{BASE}/orders")
print("Order rows:", f"{orders_raw.count():,}")
print("Files in orders folder:", len(dbutils.fs.ls(f"{BASE}/orders")))
display(orders_raw.limit(20))

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

