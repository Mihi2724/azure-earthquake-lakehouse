# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable

base = "abfss://{c}@quakelakemj01.dfs.core.windows.net"
bronze_path = base.format(c="bronze") + "/quakes"
silver_path = base.format(c="silver") + "/quakes"

features_schema = """array<struct<
  id:string,
  geometry:struct<coordinates:array<double>>,
  properties:struct<mag:double,magType:string,place:string,status:string,
                    type:string,net:string,sig:long,tsunami:long,
                    time:long,updated:long>
>>"""

b = spark.read.format("delta").load(bronze_path)

ev = (b.select("ingested_at", explode(from_json("features", features_schema)).alias("f"))
  .select(
    col("f.id").alias("event_id"),
    col("f.properties.mag").alias("magnitude"),
    col("f.properties.magType").alias("mag_type"),
    col("f.properties.place").alias("place"),
    col("f.properties.status").alias("status"),
    col("f.properties.type").alias("event_type"),
    col("f.properties.net").alias("network"),
    col("f.properties.sig").alias("significance"),
    col("f.properties.tsunami").alias("tsunami_flag"),
    (col("f.properties.time") / 1000).cast("timestamp").alias("event_time"),
    (col("f.properties.updated") / 1000).cast("timestamp").alias("updated_time"),
    col("f.geometry.coordinates")[0].alias("longitude"),
    col("f.geometry.coordinates")[1].alias("latitude"),
    col("f.geometry.coordinates")[2].alias("depth_km"),
    "ingested_at"))

clean = (ev.filter(col("event_id").isNotNull() & col("magnitude").isNotNull()
                   & (col("event_type") == "earthquake")
                   & col("latitude").between(-90, 90)
                   & col("longitude").between(-180, 180)))

w = Window.partitionBy("event_id").orderBy(col("updated_time").desc(), col("ingested_at").desc())
latest = clean.withColumn("rn", row_number().over(w)).filter("rn = 1").drop("rn")

if DeltaTable.isDeltaTable(spark, silver_path):
    (DeltaTable.forPath(spark, silver_path).alias("t")
      .merge(latest.alias("s"), "t.event_id = s.event_id")
      .whenMatchedUpdateAll(condition="s.updated_time > t.updated_time")
      .whenNotMatchedInsertAll()
      .execute())
else:
    latest.write.format("delta").save(silver_path)

# COMMAND ----------

s = spark.read.format("delta").load(silver_path)
print("silver rows:", s.count())

all_events = b.select(explode(from_json("features", features_schema)))
print("bronze events (with duplicates):", all_events.count())

display(s.orderBy(col("event_time").desc()).limit(5))