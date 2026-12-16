# FinGuard: End-to-End Real-Time Data Engineering Project on Databricks

> **A hands-on learning project.** I built FinGuard to learn data engineering end to end: ingesting streaming and batch data from three different sources, processing it through a Bronze → Silver → Gold medallion architecture, and serving it to alerts and a live dashboard. I followed a guided project and implemented every layer myself in my own Databricks Free Edition workspace, using synthetic data.

The pipeline covers the full data engineering lifecycle:

- **Ingestion** from a Kafka stream, a stream of JSON files, and a PostgreSQL database
- **Processing** with Spark Structured Streaming and Lakeflow Spark Declarative Pipelines
- **Storage and governance** with Delta Lake and Unity Catalog
- **Data quality** with declarative expectations
- **Orchestration** with Lakeflow Jobs
- **Serving** through real-time email notifications and a dashboard that refreshes every minute

The scenario used to drive the pipeline is a bank's card transactions, where the Gold layer flags high-value transactions and cards that appear on a watchlist.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Spark%20Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Confluent%20Kafka-231F20?logo=apachekafka&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![Python](https://img.shields.io/badge/PySpark-3776AB?logo=python&logoColor=white)

---

## Scenario

The data comes from a simulated bank, **FinGuard Bank**. Its data arrives in three shapes that each need a different ingestion pattern:

| Data | Shape | Why it is interesting to engineer |
|---|---|---|
| Card transactions | Continuous event stream (Kafka) | Needs streaming ingestion, schema parsing, watermarks |
| Watchlist updates | Small JSON files landing every few seconds | Needs incremental file ingestion with schema inference |
| Customer master data | Slowly changing table in PostgreSQL | Needs batch / incremental (CDC-style) ingestion |

The goal of the pipeline is to combine all three into clean, business-ready Gold tables within seconds, then act on them: email notifications when a rule is hit, and a dashboard for monitoring.

## Architecture

![FinGuard end-to-end architecture](docs/architecture.png)

Everything lives in the `finguard` catalog in **Unity Catalog**, stored as **Delta** tables. The customer batch load is scheduled with **Lakeflow Jobs**; the streaming pipeline runs continuously. Kafka and Gmail credentials are kept in a **Databricks Secret Scope** and never hard-coded.

## Data sources

| Source | Type | Ingestion | Notes |
|---|---|---|---|
| Confluent Kafka topic `credit_card_transactions` (6 partitions) | Streaming | Spark Structured Streaming, SASL_SSL | Live card transactions as JSON |
| Fraud watchlist JSON files | Streaming | Auto Loader (`cloudFiles`) | A generator drops one file every ~5 seconds into a Volume |
| Neon PostgreSQL `customers` (~1,000 rows) | Batch / incremental | Lakeflow Connect | `customer_id` primary key, `update_timestamp` cursor |

## Pipeline layers

### Bronze (raw)

| Table | Source | Method |
|---|---|---|
| `finguard.bronze.finguard_streaming_transactions` | Kafka | `readStream.format("kafka")`, key/value cast to string plus Kafka metadata |
| `finguard.bronze.fraud_watchlist` | JSON files | Auto Loader with schema inference, `_rescued_data`, source file path |
| `finguard.bronze.customers` | PostgreSQL | Lakeflow Connect managed ingestion |

### Silver (cleaned and validated)

| Table | Transformations | Data quality |
|---|---|---|
| `finguard.silver.transactions` | Parse Kafka JSON with an explicit schema, rename Kafka metadata, add ingestion timestamps | `expect_or_drop` on transaction, customer, card and merchant IDs; `expect` on `amount > 0` |
| `finguard.silver.fraud_watchlist` | Upper-case keys, parse `effective_from` to timestamp, drop rescued data | Cleaning and standardisation |
| `finguard.silver.customers` | Cast `account_open_date` to date, read as a streaming table for incremental processing | `expect_or_drop` on `customer_id` |

### Gold (business-ready)

| Table | Streaming technique | Purpose |
|---|---|---|
| `finguard.gold.high_value_transactions_alert` | **Stream-static join** (transactions × customers) | `amount > transaction_limit` |
| `finguard.gold.fraud_card_alert` | **Stream-stream join** with 5-minute **watermarks** on both sides, then left join to customers | Card number matches an active watchlist entry |
| `finguard.gold.transaction_count_by_minute` | **Tumbling window** (1 minute) | Transactions per minute |
| `finguard.gold.transaction_count_by_minute_sliding_window` | **Sliding window** (5 minutes, slide 1 minute) | Rolling 5-minute volume |

### Serving: real-time notifications

Two notifiers use `@dp.foreach_batch_sink` together with `@dp.append_flow` to stream each new Gold alert row into an email sender. The flow is checkpointed, so every alert is emailed once. The Gmail app password is read from the secret scope at pipeline start.

> For this demo every alert is sent to a single configured inbox, never to the synthetic customer addresses.

### Serving: dashboard

**FinGuard Monitoring** (Databricks AI/BI dashboard, refresh every minute):

- KPIs: total alerts today, total transactions today, average transaction amount, high-risk customer count
- Alert trends over time, alert type breakdown, alert status distribution
- Transactions per minute (from the windowed Gold tables), amount by merchant category, international vs. domestic, top merchants, country heatmap, payment channels, watchlist risk levels

## What I learned

- **Batch vs. streaming:** when low latency matters and how Spark uses the same API for both (`read` vs. `readStream`).
- **Kafka fundamentals:** topics, partitions, offsets, brokers and consumer groups, and connecting to Confluent Cloud over SASL_SSL.
- **Medallion architecture:** keeping raw data in Bronze, cleaning and validating in Silver, and building business tables in Gold.
- **Lakeflow Spark Declarative Pipelines:** declaring tables with `@dp.table` and letting Databricks manage checkpoints, dependencies and monitoring.
- **Data quality:** declarative expectations with `expect` (warn) and `expect_or_drop` (drop bad rows).
- **Auto Loader:** incremental file ingestion with schema inference and `_rescued_data` for corrupt records.
- **Stateless vs. stateful processing** and why state has to be bounded.
- **Watermarks:** how a 5-minute watermark is measured from the latest event time, not the wall clock, and how it lets Spark drop old state.
- **Stream-static vs. stream-stream joins** and when each one fits.
- **Tumbling vs. sliding windows** for aggregating an unbounded stream.
- **Real-time actions from a stream** with `foreach_batch_sink` and `append_flow`.
- **Secrets management** with Databricks Secret Scopes instead of hard-coded credentials.
- **Unity Catalog, Lakeflow Connect and Lakeflow Jobs** for governance, managed ingestion and orchestration.

### Problems I ran into and solved

- **Watermarks need a real timestamp.** The transaction time arrives as an ISO-8601 string, so it has to be parsed with `to_timestamp` before `withWatermark` and `window` will work.
- **Stream-stream joins in append mode need an event-time bound.** The join only became valid once I added a time-range condition (the transaction must happen after the watchlist entry's `effective_from`, within 365 days) alongside the card-number match.
- **Safe alerting on test data.** The synthetic customers have fake email addresses, so every alert goes to one configured inbox instead.

## Data engineering concepts practised

- Batch vs. streaming ingestion, and combining both in one platform
- Medallion architecture (Bronze → Silver → Gold) on Delta Lake
- Incremental / CDC-style ingestion from a relational database (Lakeflow Connect)
- Orchestration of batch and continuous pipelines (Lakeflow Jobs)
- Data governance with Unity Catalog
- Stateless vs. stateful processing
- Event-time **watermarking** to bound state and handle late data
- **Stream-static** and **stream-stream** joins
- **Tumbling** and **sliding** window aggregations
- Checkpointing and `availableNow` / continuous triggers
- Declarative data-quality expectations (`expect`, `expect_or_drop`)
- Incremental file ingestion with schema inference and rescued data (Auto Loader)

## Repository structure

```
.
├── notebooks/                         # Setup and exploration notebooks (Databricks source format)
│   ├── 01_kafka_streaming_test.py     # Read Kafka into a test Delta table
│   ├── 02_setup_secret_scope.py       # Create the secret scope and store Kafka + Gmail secrets
│   ├── 03_send_email_test.py          # Verify Gmail SMTP from Databricks
│   └── 04_autoloader_test.py          # Verify Auto Loader on the watchlist Volume
├── pipelines/
│   ├── finguard_streaming/            # Main Lakeflow declarative streaming pipeline
│   │   ├── bronze/
│   │   ├── silver/
│   │   ├── gold/
│   │   └── alert/                     # foreach_batch_sink email notifiers
│   └── customer_batch/transformations # Customer bronze → silver pipeline
└── data_generator/
    ├── fraud_watchlist.csv            # Synthetic watchlist records
    └── fraud_watchlist_data_generator.py  # Writes one JSON file every 5 s into the Volume
```

## Reproducing the project

1. **Databricks:** create a `finguard` catalog with `source`, `bronze`, `silver` and `gold` schemas, plus a Volume at `/Volumes/finguard/source/fraud_watchlist/`.
2. **Kafka:** create a Confluent Cloud cluster with a `credit_card_transactions` topic and an API key, and produce transaction JSON to it.
3. **PostgreSQL:** load customer master data into Neon (or any Postgres) and create a Lakeflow Connect ingestion pipeline into `finguard.bronze.customers`.
4. **Secrets:** fill in the placeholders in `notebooks/02_setup_secret_scope.py` and run it once to create the `finguard-scope` secret scope. Never commit real credentials.
5. **Email:** set `EMAIL_SENDER` and `EMAIL_RECIPIENT` in the two notifier files under `pipelines/finguard_streaming/alert/`.
6. **Pipelines:** create one Lakeflow declarative pipeline from `pipelines/customer_batch` (scheduled daily with Lakeflow Jobs) and one from `pipelines/finguard_streaming` (continuous mode).
7. **Generate watchlist data:** run `data_generator/fraud_watchlist_data_generator.py` to start dropping JSON files.
8. Build the dashboard on the Silver and Gold tables with a 1-minute refresh.

## Tech stack

Databricks · Apache Spark Structured Streaming · Lakeflow Spark Declarative Pipelines (formerly DLT) · Auto Loader · Lakeflow Connect · Lakeflow Jobs · Confluent Kafka · Delta Lake · Unity Catalog · Neon PostgreSQL · PySpark · Python · SQL · Gmail SMTP · Databricks Secret Scopes · Databricks Dashboards

## Author

**Ibrahim Fahad** · [GitHub](https://github.com/IbrahimFahad)
