# Databricks notebook source


# COMMAND ----------

import json
kafka_connection_json=dbutils.secrets.get(scope="finguard-scope",key="kafka_connection_details")
kafka_config=json.loads(kafka_connection_json)
bootstrap_servers=kafka_config['bootstrap_servers']
api_key=kafka_config['api_key']
api_secret=kafka_config['api_secret']
topic=kafka_config['topic']

# COMMAND ----------

# DBTITLE 1,Build Kafka SASL JAAS config
jaas_config=f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{api_key}" password="{api_secret}";'

# COMMAND ----------

streaming_df=(spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers",bootstrap_servers)
    .option("subscribe",topic)
    .option("kafka.security.protocol","SASL_SSL")
    .option("kafka.sasl.mechanism","PLAIN")
    .option("kafka.sasl.jaas.config",jaas_config)
    .option("startingOffsets","earliest")
    .load()
)

# COMMAND ----------

from pyspark.sql.functions import col
parsed_streaming_df=streaming_df.select(
    col("key").cast("string"),
    col("value").cast("string"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp"),
    col("timestampType")
)

# COMMAND ----------

(parsed_streaming_df.writeStream.format("delta")
.outputMode("append")
.option("checkpointLocation","/Volumes/finguard/source/transactions/checkpoint/")
.trigger(availableNow=True)
.toTable("finguard.bronze.transactions_streaming_test")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM finguard.bronze.transactions_streaming_test

# COMMAND ----------

