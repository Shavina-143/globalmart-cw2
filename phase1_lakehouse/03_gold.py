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

# COMMAND ----------

s = spark.read.format("delta").load(SILVER)

measures = [
    F.count("*").alias("record_count"),               # number of rows
    F.avg("primary_metric").alias("avg_price_usd"),   # US dollars
    F.avg("secondary_metric").alias("avg_satisfaction"),  # score from 1 to 5
    F.avg("target_label").alias("intent_rate"),       # share from 0 to 1
]

gold = s.groupBy("category", "product_id").agg(*measures)
gold.write.format("delta").mode("overwrite").save(GOLD)

by_category = s.groupBy("category").agg(*measures)
by_category.write.format("delta").mode("overwrite").save(lake("gold", "category_summary"))
print("Gold saved")

# COMMAND ----------

g = spark.read.format("delta").load(GOLD)
c = spark.read.format("delta").load(lake("gold", "category_summary"))
assert g.agg(F.sum("record_count")).first()[0] == s.count()
assert c.agg(F.sum("record_count")).first()[0] == s.count()
assert g.filter("intent_rate < 0 OR intent_rate > 1").count() == 0
print("Gold OK", g.count(), "products;", c.count(), "categories")
display(c.orderBy("category"))

# COMMAND ----------

display(g.orderBy("product_id").limit(5))

# COMMAND ----------

