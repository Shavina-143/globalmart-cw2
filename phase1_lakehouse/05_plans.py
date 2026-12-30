# Databricks notebook source
from pyspark.sql import functions as F
import time

ACCT = "dlsgm37094"
spark.conf.set(f"fs.azure.account.key.{ACCT}.dfs.core.windows.net",
               dbutils.secrets.get("cw2", "adls-key"))
SILVER = f"abfss://silver@{ACCT}.dfs.core.windows.net/sales"

# COMMAND ----------

def low_records():
    return (spark.read.format("delta").load(SILVER)
            .filter("secondary_metric <= 2")
            .select("category", "ProductBrand"))

def make_rdd():
    return (low_records().rdd
            .map(lambda row: ((row["category"], row["ProductBrand"]), 1))
            .reduceByKey(lambda a, b: a + b))

def make_df():
    return low_records().groupBy("category", "ProductBrand").count()
print("ready")

# COMMAND ----------

def timed(fn):
    start = time.perf_counter()
    result = fn()
    return result, round(time.perf_counter() - start, 3)

low_records().count()   # warm-up, so the comparison is fairer

rdd_times, df_times = [], []
for i in range(3):
    rdd_counts, df_counts = make_rdd(), make_df()
    r, t1 = timed(rdd_counts.collect)
    d, t2 = timed(df_counts.collect)
    rdd_times.append(t1)
    df_times.append(t2)

assert dict(r) == {(x["category"], x["ProductBrand"]): x["count"] for x in d}, "answers differ"
print("Answers match:", len(d), "groups,", sum(x["count"] for x in d), "low-satisfaction rows")
print("RDD seconds:      ", rdd_times)
print("DataFrame seconds:", df_times)
display(df_counts.orderBy("category", "ProductBrand"))

# COMMAND ----------

print(rdd_counts.toDebugString().decode())

# COMMAND ----------

df_counts.explain(extended=True)

# COMMAND ----------

