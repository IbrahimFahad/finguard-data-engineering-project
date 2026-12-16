from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F


@dp.table(
    name='finguard.gold.transaction_count_by_minute_sliding_window'
    ,comment='transaction count over a 5-minute window sliding every 1 minute'
)

def transaction_count_by_minute_sliding_window() -> DataFrame:

    transactions = spark.readStream.table('finguard.silver.transactions')

    # silver.transaction_timestamp is a STRING; watermarks and windows need a TIMESTAMP,
    # so parse it (ISO-8601, e.g. '2026-12-15T13:46:46Z') into transaction_ts.
    transactions = transactions.withColumn(
        'transaction_ts', F.to_timestamp('transaction_timestamp')
    )

    transaction_with_watermark = transactions.withWatermark('transaction_ts', '5 minutes')

    transaction_count_df = (
        transaction_with_watermark
        .groupBy(F.window('transaction_ts','5 minutes', '1 minute'))
        .agg(F.count('*').alias('transaction_count'))
        .select(
            F.col('window.start').alias('window_start'),
            F.col('window.end').alias('window_end'),
            F.col('transaction_count')
        )
    )

    return transaction_count_df