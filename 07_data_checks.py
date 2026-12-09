# Databricks notebook source
s = spark.read.format("delta").load("abfss://silver@quakelakemj01.dfs.core.windows.net/quakes")
print("rows:", s.count(), "| unique events:", s.select("event_id").distinct().count())

d = spark.read.format("delta").load("abfss://gold@quakelakemj01.dfs.core.windows.net/dim_event")
print("dim_event current:", d.filter("is_current").count())