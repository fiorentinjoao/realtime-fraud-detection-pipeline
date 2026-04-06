"""
Fraud Detector — Spark Structured Streaming
Consumes transactions from Kafka, applies fraud rules, sinks alerts to PostgreSQL.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from rules import FRAUD_RULES_SQL, RISK_SCORE_SQL

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://postgres:5432/fraud_detection")
PG_USER = os.getenv("PG_USER", "fraud")
PG_PASSWORD = os.getenv("PG_PASSWORD", "fraud123")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints/fraud_detector")

TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("merchant_name", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("country", StringType(), True),
    StructField("city", StringType(), True),
    StructField("card_last_four", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("is_international", BooleanType(), True),
    StructField("device_type", StringType(), True),
    StructField("ip_address", StringType(), True),
])


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("FraudDetector")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def write_to_postgres(batch_df, batch_id: int, table: str) -> None:
    """Writes a micro-batch to PostgreSQL."""
    if batch_df.isEmpty():
        return
    (
        batch_df.write.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", table)
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )
    print(f"Batch {batch_id}: wrote {batch_df.count()} rows to {table}")


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # --- Read from Kafka ---
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # --- Parse JSON payload ---
    parsed = (
        raw_stream.select(
            F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("data"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("data.*", "kafka_timestamp")
        .withColumn("event_timestamp", F.to_timestamp("timestamp"))
        .withWatermark("event_timestamp", "2 minutes")
    )

    # --- Velocity: count transactions per user in 1-minute windows ---
    velocity = (
        parsed.groupBy(
            F.window("event_timestamp", "1 minute", "30 seconds"),
            F.col("user_id"),
        )
        .agg(F.count("transaction_id").alias("tx_count_1min"))
        .select("user_id", "tx_count_1min", F.col("window.end").alias("window_end"))
    )

    # --- Enrich with velocity ---
    enriched = parsed.join(
        velocity,
        on=(parsed.user_id == velocity.user_id) &
           (parsed.event_timestamp <= velocity.window_end) &
           (parsed.event_timestamp > velocity.window_end - F.expr("INTERVAL 1 MINUTE")),
        how="left",
    ).drop(velocity.user_id)

    enriched = enriched.withColumn(
        "tx_count_1min", F.coalesce(F.col("tx_count_1min"), F.lit(1))
    )

    # --- Apply fraud rules ---
    scored = (
        enriched.withColumn("fraud_rule", F.expr(FRAUD_RULES_SQL))
        .withColumn("risk_score", F.expr(RISK_SCORE_SQL))
    )

    # --- Sink all transactions ---
    all_tx_query = (
        scored.select(
            "transaction_id", "user_id", "amount", "currency", "merchant_id",
            "merchant_name", "merchant_category", "country", "is_international",
            "device_type", "ip_address", "card_last_four", "tx_count_1min",
            "fraud_rule", "risk_score", "event_timestamp",
        )
        .writeStream.foreachBatch(lambda df, bid: write_to_postgres(df, bid, "transactions"))
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/transactions")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # --- Sink only fraud alerts ---
    fraud_alerts_query = (
        scored.filter(F.col("fraud_rule").isNotNull())
        .select(
            "transaction_id", "user_id", "amount", "country", "merchant_category",
            "fraud_rule", "risk_score", "tx_count_1min", "event_timestamp",
        )
        .writeStream.foreachBatch(lambda df, bid: write_to_postgres(df, bid, "fraud_alerts"))
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/fraud_alerts")
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Fraud Detector streaming started.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
