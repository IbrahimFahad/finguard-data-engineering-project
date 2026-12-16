# Databricks notebook source
source_path = "/Volumes/finguard/source/fraud_watchlist/source_data/"

# COMMAND ----------

input_stream = (
    spark.readStream.format("cloudFiles") 
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/finguard/source/fraud_watchlist/schema")
    .option("cloudFiles.inferSchema", "true")
    .load(source_path)
    
)

# COMMAND ----------

from pyspark.sql import functions as F

transformed_df=input_stream.select(
    "*",
    F.col("_metadata.file_path").alias("file_path"),
    F.current_timestamp().alias("ingest_Timestamp")
)

# COMMAND ----------

(transformed_df.writeStream.format("delta")
.outputMode("append")
.option("checkpointLocation","/Volumes/finguard/source/fraud_watchlist/checkpoint/")
.trigger(availableNow=True)
.toTable("finguard.bronze.fraud_watchlist_batch_test")
)