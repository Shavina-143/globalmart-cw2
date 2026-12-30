# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable

ACCT = "dlsgm37094"
spark.conf.set(f"fs.azure.account.key.{ACCT}.dfs.core.windows.net",
               dbutils.secrets.get("cw2", "adls-key"))

def lake(container, path=""):
    return f"abfss://{container}@{ACCT}.dfs.core.windows.net/{path}"

RAW    = lake("bronze", "raw/consumer_electronics_sales_data.csv")
BRONZE = lake("bronze", "sales")
SILVER = lake("silver", "sales")
GOLD   = lake("gold", "product_summary")
DIM    = lake("silver", "dim_product_state")
display(dbutils.fs.ls(lake("bronze", "raw/")))

# COMMAND ----------

raw = spark.read.option("header", "true").csv(RAW)

bronze = (raw
    .withColumn("ingest_timestamp", F.current_timestamp())
    .withColumn("source_file", F.lit("consumer_electronics_sales_data.csv"))
    .withColumn("source_url", F.lit("https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset"))
    .withColumn("source_licence", F.lit("CC BY 4.0"))
)
bronze.write.format("delta").mode("overwrite").save(BRONZE)
display(bronze.limit(5))

# COMMAND ----------

b = spark.read.format("delta").load(BRONZE)
assert b.count() == raw.count() == 9000
assert set(raw.columns) <= set(b.columns)
assert {"ingest_timestamp", "source_file", "source_url", "source_licence"} <= set(b.columns)
print("Bronze OK")

# COMMAND ----------

