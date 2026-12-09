# Databricks notebook source
from pyspark.sql.functions import *
from datetime import datetime, timezone

base = "abfss://{c}@quakelakemj01.dfs.core.windows.net"
bronze_path = base.format(c="bronze") + "/quakes"
schema = "array<struct<properties:struct<updated:long>>>"

b = spark.read.format("delta").load(bronze_path)
mx = (b.select(explode(from_json("features", schema)).alias("f"))
        .agg(max("f.properties.updated").alias("m")).collect()[0]["m"])

wm = datetime.fromtimestamp(mx / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
print("new watermark:", wm)
dbutils.fs.put(base.format(c="control") + "/watermark.json",
               '{"watermark":"' + wm + '"}', True)