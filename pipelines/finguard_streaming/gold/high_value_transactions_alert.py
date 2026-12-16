from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F


@dp.table(
    name='finguard.gold.high_value_transactions_alert'
    ,comment='alert details where transaction has been performed with high value than what is defined for the customer '
)

def high_value_transactions_alert() -> DataFrame:
  transactions = spark.readStream.table('finguard.silver.transactions')
  customers = spark.read.table('finguard.silver.customers')
  
  joind_df = (transactions.join(customers, on='customer_id', how='left')
  .filter(F.col("amount") > F.col("transaction_limit"))
  .select(
      F.concat_ws("-",F.lit("ALERT"),F.col("transaction_id")).alias("alert_id"),
      F.lit("HIGH_VALUE_TRANSACTION").alias("alert_type"),
      F.current_timestamp().alias("alert_timestamp"),

      transactions.transaction_id,
      transactions.customer_id,
      customers.email.alias("customer_email"),
      transactions.amount.alias("transaction_amount"),
      F.concat_ws(" ",F.col("first_name"),F.col("last_name")).alias("customer_name"),
      customers.transaction_limit,
      transactions.currency,
      transactions.merchant_name,
      transactions.merchant_category,
      transactions.transaction_type,
      transactions.payment_channel,
      transactions.city,
      transactions.country,
      transactions.is_international,
      transactions.transaction_timestamp,
      transactions.status       
  )
  )
  
  return joind_df

  
