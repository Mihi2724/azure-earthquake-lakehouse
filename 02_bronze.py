# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp

base = "abfss://{c}@quakelakemj01.dfs.core.windows.net"
raw_path = base.format(c="raw") + "/earthquakes/*/*/*/*.json"
bronze_path = base.format(c="bronze") + "/quakes"
chk = base.format(c="bronze") + "/_checkpoints/quakes"

(spark.readStream.format("cloudFiles")
  .option("cloudFiles.format", "json")
  .option("multiLine", "true")
  .option("cloudFiles.schemaLocation", chk + "/schema")
  .load(raw_path)
  .select("features",
          col("_metadata.file_path").alias("source_file"),
          current_timestamp().alias("ingested_at"))
  .writeStream
  .option("checkpointLocation", chk)
  .trigger(availableNow=True)
  .format("delta")
  .start(bronze_path)
  .awaitTermination())

# COMMAND ----------

b = spark.read.format("delta").load(bronze_path)
print(b.count())
display(b.select("source_file", "ingested_at"))