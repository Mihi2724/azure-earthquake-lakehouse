# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable

base = "abfss://{c}@quakelakemj01.dfs.core.windows.net"
silver_path = base.format(c="silver") + "/quakes"
dim_event_path = base.format(c="gold") + "/dim_event"

silver = spark.read.format("delta").load(silver_path)
src = silver.select("event_id", "place", "status", "mag_type", "network",
                    col("updated_time").alias("effective_from"))

tracked = ["place", "status", "mag_type"]
cols = ["event_key", "event_id", "place", "status", "mag_type", "network",
        "effective_from", "effective_to", "is_current"]

def add_scd_cols(df):
    return (df.withColumn("effective_to", lit("9999-12-31 00:00:00").cast("timestamp"))
              .withColumn("is_current", lit(True))
              .withColumn("event_key", xxhash64("event_id", "effective_from")))

if not DeltaTable.isDeltaTable(spark, dim_event_path):
    add_scd_cols(src).select(cols).write.format("delta").save(dim_event_path)
else:
    dim = DeltaTable.forPath(spark, dim_event_path)
    cur = dim.toDF().filter("is_current = true")
    cond = " OR ".join([f"NOT (s.{c} <=> t.{c})" for c in tracked])

    changed = (src.alias("s").join(cur.alias("t"), col("s.event_id") == col("t.event_id"))
                  .filter(f"({cond}) AND s.effective_from > t.effective_from")
                  .select("s.*"))
    brand_new = src.alias("s").join(cur.alias("t"), col("s.event_id") == col("t.event_id"), "left_anti")

    closers = add_scd_cols(changed).select(cols).withColumn("merge_key", col("event_id"))
    inserters = (add_scd_cols(changed.unionByName(brand_new)).select(cols)
                 .withColumn("merge_key", lit(None).cast("string")))
    staged = closers.unionByName(inserters)

    (dim.alias("t").merge(staged.alias("s"), "t.event_id = s.merge_key AND t.is_current = true")
      .whenMatchedUpdate(set={"is_current": "false", "effective_to": "s.effective_from"})
      .whenNotMatchedInsert(values={c: f"s.{c}" for c in cols})
      .execute())

# COMMAND ----------

d = spark.read.format("delta").load(dim_event_path)
print("dim_event rows:", d.count(), "| current:", d.filter("is_current").count())

# COMMAND ----------

DeltaTable.forPath(spark, silver_path).update(
    condition="event_id = 'nc75472746'",
    set={"status": "'reviewed'", "updated_time": "current_timestamp()"})

# COMMAND ----------

display(spark.read.format("delta").load(dim_event_path)
        .filter("event_id = 'nc75472746'").orderBy("effective_from"))