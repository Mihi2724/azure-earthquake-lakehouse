# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable

base = "abfss://{c}@quakelakemj01.dfs.core.windows.net"
silver_path = base.format(c="silver") + "/quakes"
gold = base.format(c="gold")

silver = spark.read.format("delta").load(silver_path)

r = regexp_extract(col("place"), r",\s*([^,]+)$", 1)
region = when(r != "", r).otherwise(col("place"))

# dim_date
(silver.select(to_date("event_time").alias("date")).distinct()
  .withColumn("date_key", date_format("date", "yyyyMMdd").cast("int"))
  .withColumn("year", year("date")).withColumn("month", month("date"))
  .withColumn("day", dayofmonth("date")).withColumn("day_name", date_format("date", "EEEE"))
  .write.format("delta").mode("overwrite").save(gold + "/dim_date"))

# dim_location
(silver.select(region.alias("region")).distinct()
  .withColumn("location_key", xxhash64("region"))
  .write.format("delta").mode("overwrite").save(gold + "/dim_location"))

# fact_earthquake (MERGE, sirf naye ya update hue events)
fact = silver.select(
    "event_id",
    date_format(to_date("event_time"), "yyyyMMdd").cast("int").alias("date_key"),
    xxhash64(region).alias("location_key"),
    "magnitude", "depth_km", "significance", "tsunami_flag",
    "latitude", "longitude", "event_time", "updated_time")

fact_path = gold + "/fact_earthquake"
if DeltaTable.isDeltaTable(spark, fact_path):
    (DeltaTable.forPath(spark, fact_path).alias("t")
      .merge(fact.alias("s"), "t.event_id = s.event_id")
      .whenMatchedUpdateAll(condition="s.updated_time > t.updated_time")
      .whenNotMatchedInsertAll().execute())
else:
    fact.write.format("delta").save(fact_path)

# COMMAND ----------

f = spark.read.format("delta").load(gold + "/fact_earthquake")
dl = spark.read.format("delta").load(gold + "/dim_location")
dd = spark.read.format("delta").load(gold + "/dim_date")
print("fact:", f.count(), "| locations:", dl.count(), "| dates:", dd.count())

display(f.join(dl, "location_key").join(dd, "date_key")
         .groupBy("region").agg(count("*").alias("quakes"), round(avg("magnitude"), 2).alias("avg_mag"))
         .orderBy(desc("quakes")).limit(10))