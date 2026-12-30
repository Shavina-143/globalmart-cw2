# Databricks notebook source
ACCT = "dlsgm37094"
spark.conf.set(f"fs.azure.account.key.{ACCT}.dfs.core.windows.net",
               dbutils.secrets.get("cw2", "adls-key"))

def lake(container, path=""):
    return f"abfss://{container}@{ACCT}.dfs.core.windows.net/{path}"

exports = {"silver": lake("silver", "sales"), "gold": lake("gold", "product_summary")}
for name, source in exports.items():
    target = lake("gold", f"export/{name}")
    spark.read.format("delta").load(source).coalesce(1).write.mode("overwrite").parquet(target)
    print(name, "exported:", spark.read.parquet(target).count(), "rows")

# COMMAND ----------

