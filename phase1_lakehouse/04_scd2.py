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

START_DATE  = "2026-01-01 00:00:00"
CHANGE_DATE = "2026-04-01 00:00:00"

s = spark.read.format("delta").load(SILVER)

# Version 1 of every product
dim0 = (s.select("product_id", "scd_value")
    .withColumn("valid_from", F.lit(START_DATE).cast("timestamp"))
    .withColumn("valid_to", F.lit(None).cast("timestamp"))
    .withColumn("is_current", F.lit(True)))
dim0.write.format("delta").mode("overwrite").save(DIM)

# SYNTHETIC change batch: the first 500 products by ID get a 10% price rise
changes = (s.select("product_id", "scd_value").orderBy("product_id").limit(500)
    .withColumn("scd_value", F.round(F.col("scd_value") * 1.10, 2))
    .withColumn("change_ts", F.lit(CHANGE_DATE).cast("timestamp")))
print("start rows:", dim0.count(), "| changes:", changes.count())

# COMMAND ----------

def apply_scd2(changes):
    current = (spark.read.format("delta").load(DIM).filter("is_current")
               .select("product_id", F.col("scd_value").alias("old_value")))

    # Keep only products whose price is really different
    really_changed = (changes.join(current, "product_id")
                      .filter("scd_value <> old_value")
                      .select("product_id", "scd_value", "change_ts"))

    # Copy A finds and closes the old row. Copy B matches nothing, so it is inserted
    copy_a = really_changed.withColumn("merge_key", F.col("product_id"))
    copy_b = really_changed.withColumn("merge_key", F.lit(None).cast("string"))
    staged = copy_a.unionByName(copy_b)

    (DeltaTable.forPath(spark, DIM).alias("t")
        .merge(staged.alias("s"), "t.product_id = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(set={
            "is_current": "false",
            "valid_to": "s.change_ts"})
        .whenNotMatchedInsert(values={
            "product_id": "s.product_id",
            "scd_value": "s.scd_value",
            "valid_from": "s.change_ts",
            "valid_to": "NULL",
            "is_current": "true"})
        .execute())
print("ready")

# COMMAND ----------

def check_dim():
    d = spark.read.format("delta").load(DIM)
    products = d.select("product_id").distinct().count()
    assert d.filter("is_current").count() == products, "each product needs exactly one current row"
    assert d.filter("is_current AND valid_to IS NOT NULL").count() == 0
    assert d.filter("NOT is_current AND valid_to IS NULL").count() == 0
    return d.count()

PID = changes.first()["product_id"]
def show():
    display(spark.read.format("delta").load(DIM)
            .filter(F.col("product_id") == PID).orderBy("valid_from"))

print("before:", check_dim()); show()
apply_scd2(changes)
after = check_dim()
print("after:", after); show()
apply_scd2(changes)
assert check_dim() == after, "running twice must change nothing"
print("SCD2 OK, second run:", check_dim())

# COMMAND ----------

display(DeltaTable.forPath(spark, DIM).history()
        .select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

