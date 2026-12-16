from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F


@dp.table(
    name='finguard.gold.fraud_card_alert'
    ,comment='alerts for transactions made on cards that match the fraud watchlist (stream-stream join)'
)

def fraud_card_alert() -> DataFrame:
  transactions = spark.readStream.table('finguard.silver.transactions')
  fraud_watchlist_watermarked = spark.readStream.table('finguard.silver.fraud_watchlist')

  customers = spark.read.table('finguard.silver.customers')

  # Stream-stream join with event-time watermarks. silver.transactions stores the
  # event time as a string, so it is parsed to a timestamp here; the watchlist uses
  # effective_from as its event time. Append output mode requires an event-time
  # constraint on the join keys, so a transaction matches a watchlist entry only if
  # the card matches AND the transaction occurred after the entry became effective
  # (within 365 days of effective_from).
  transactions_watermarked = (
    transactions
    .withColumn('transaction_ts', F.to_timestamp('transaction_timestamp'))
    .withWatermark('transaction_ts', '5 minutes')
  )
  fraud_watchlist_watermarked = fraud_watchlist_watermarked.withWatermark('effective_from', '5 minutes')

  fraud_detected = transactions_watermarked.join(
    fraud_watchlist_watermarked,
    (transactions_watermarked.card_number == fraud_watchlist_watermarked.entity_id)
    & (transactions_watermarked.transaction_ts >= fraud_watchlist_watermarked.effective_from)
    & (transactions_watermarked.transaction_ts <= fraud_watchlist_watermarked.effective_from + F.expr('INTERVAL 365 DAYS')),
    "inner"
  ).join(

    customers,
    transactions_watermarked.customer_id == customers.customer_id,
    "left"
  ).select(
    
    F.concat_ws("-", F.lit("FRAUD"), F.col("transaction_id"), F.col("watchlist_id")).alias("alert_id"),
    F.lit("FRAUD_WATCHLIST_MATCH").alias("alert_type"),
    F.current_timestamp().alias("alert_timestamp"),

  
    transactions_watermarked.transaction_id,
    transactions_watermarked.customer_id,
    customers.email.alias("customer_email"),
    F.concat_ws(" ", customers.first_name, customers.last_name).alias("customer_name"),
    transactions_watermarked.card_number,
    transactions_watermarked.amount,
    transactions_watermarked.currency,
    transactions_watermarked.merchant_id,
    transactions_watermarked.merchant_name,
    transactions_watermarked.merchant_category,
    transactions_watermarked.transaction_type,
    transactions_watermarked.payment_channel,
    transactions_watermarked.device_id,
    transactions_watermarked.city.alias("transaction_city"),
    transactions_watermarked.country.alias("transaction_country"),
    transactions_watermarked.transaction_timestamp,
    transactions_watermarked.is_international,
    transactions_watermarked.status.alias("transaction_status"),

    
    F.col("watchlist_id"),
    F.col("watch_type"),
    F.col("risk_level"),
    F.col("action"),
    F.col("reason_code"),
    F.col("reason_description"),
    F.col("effective_from").alias("watchlist_effective_from"),
    F.col("reported_by"),
    F.col("reported_source"),
    fraud_watchlist_watermarked.city.alias("watchlist_city"),
    fraud_watchlist_watermarked.country.alias("watchlist_country")
  )
  
  return fraud_detected
  
