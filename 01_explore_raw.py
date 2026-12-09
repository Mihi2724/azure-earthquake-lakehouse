# Databricks notebook source
df = (spark.read.option("multiLine", "true")
      .json("abfss://raw@quakelakemj01.dfs.core.windows.net/earthquakes/2026/12/02/"))
df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import explode
events = df.select(explode("features").alias("f"))
print(events.count())
display(events.limit(3))