# Databricks notebook source
from pyspark.sql import functions as F

BASE = "/Volumes/workspace/retail/landing"

def ingest(name):
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", f"{BASE}/_schemas/{name}")
        .load(f"{BASE}/{name}/")
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    q = (
        stream.writeStream
        .option("checkpointLocation", f"{BASE}/_checkpoints/nb_bronze_{name}")
        .trigger(availableNow=True)
        .toTable(f"workspace.retail.nb_bronze_{name}")
    )
    q.awaitTermination()

for n in ["orders", "customers", "products"]:
    ingest(n)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'orders' AS table_name, COUNT(*) AS row_count FROM workspace.retail.nb_bronze_orders
# MAGIC UNION ALL SELECT 'customers', COUNT(*) FROM workspace.retail.nb_bronze_customers
# MAGIC UNION ALL SELECT 'products', COUNT(*) FROM workspace.retail.nb_bronze_products

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

