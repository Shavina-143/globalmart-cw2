# Databricks notebook source
print(spark.version)
print(sc.parallelize([1, 2, 3]).map(lambda x: x * 2).collect())

# COMMAND ----------

