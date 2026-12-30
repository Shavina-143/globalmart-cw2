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

b = spark.read.format("delta").load(BRONZE)
START = 1767225600   # 1 January 2026, 00:00 UTC

silver_all = (b
    .withColumn("record_id", F.concat_ws("-", F.lit("ces"), "ProductID"))
    .withColumn("product_id", F.col("ProductID").cast("string"))
    .withColumn("category", F.col("ProductCategory").cast("string"))
    .withColumn("primary_metric", F.col("ProductPrice").cast("double"))
    .withColumn("secondary_metric", F.col("CustomerSatisfaction").cast("double"))
    .withColumn("target_label", F.col("PurchaseIntent").cast("int"))
    .withColumn("scd_value", F.col("ProductPrice").cast("double"))
    # GENERATED: the dataset has no dates
    .withColumn("event_timestamp", F.timestamp_seconds(
        F.lit(START) + F.pmod(F.crc32("record_id"), F.lit(90 * 86400))))
    # GENERATED: a sentence built from real columns
    .withColumn("summary_context", F.format_string(
        "%s product in the %s category, priced at %.2f US dollars, with a customer satisfaction score of %d out of 5.",
        F.col("ProductBrand"), F.col("category"), F.col("primary_metric"),
        F.col("secondary_metric").cast("int")))
)

is_valid = F.col("product_id").isNotNull() & (F.trim("product_id") != "")
rejected = silver_all.filter(~is_valid)
silver   = silver_all.filter(is_valid)
print("rejected:", rejected.count())
silver.write.format("delta").mode("overwrite").partitionBy("category").save(SILVER)

# COMMAND ----------

s = spark.read.format("delta").load(SILVER)
need = {"record_id": "string", "product_id": "string", "category": "string",
        "primary_metric": "double", "secondary_metric": "double", "target_label": "int",
        "event_timestamp": "timestamp", "summary_context": "string", "scd_value": "double"}
types = dict(s.dtypes)
wrong = {k: types.get(k) for k, v in need.items() if types.get(k) != v}
assert not wrong, f"Missing or wrong type: {wrong}"
assert s.count() == s.select("record_id").distinct().count(), "record_id is not unique"
bad = s.filter("target_label NOT IN (0,1) OR secondary_metric NOT BETWEEN 1 AND 5 OR primary_metric IS NULL")
assert bad.count() == 0
print("Silver OK", s.count(), "rows;", s.select(F.to_date("event_timestamp")).distinct().count(), "days")
display(s.select(*need).limit(5))

# COMMAND ----------

