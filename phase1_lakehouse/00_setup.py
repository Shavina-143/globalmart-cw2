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

