"""
Main Spark Structured Streaming job.
Reads from Kafka, validates events, applies medallion transformations,
and writes to Delta Lake with exactly-once semantics.
"""

import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.schema_registry import RAW_EVENT_SCHEMA
from src.transformations import bronze_to_silver, silver_to_gold_hourly_revenue
from src.delta_writer import DeltaWriter

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "ecommerce_events"
DLQ_TOPIC = "ecommerce_events_dlq"
CHECKPOINT_BASE = "data/checkpoints"
DELTA_BASE = "data/delta"


def create_spark_session() -> SparkSession:
    """Create Spark session with Delta Lake and Kafka packages."""
    return (
        SparkSession.builder
        .appName("RealTimeEventPipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.streaming.schemaInference", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession):
    """Read streaming data from Kafka topic."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 10000)  # Backpressure control
        .load()
        .selectExpr("CAST(value AS STRING) as json_value", "timestamp as kafka_timestamp")
    )


def parse_and_validate(df):
    """Parse JSON events and split into valid/invalid streams."""
    parsed = (
        df
        .withColumn("data", F.from_json(F.col("json_value"), RAW_EVENT_SCHEMA))
        .select("kafka_timestamp", "data.*", "json_value")
    )

    # Valid events: have required fields
    valid = parsed.filter(
        F.col("event_id").isNotNull()
        & F.col("user_id").isNotNull()
        & F.col("event_type").isNotNull()
    )

    # Invalid events: missing required fields → DLQ
    invalid = parsed.filter(
        F.col("event_id").isNull()
        | F.col("user_id").isNull()
        | F.col("event_type").isNull()
    )

    return valid, invalid


def run_pipeline():
    """Main entry point: run the streaming pipeline."""
    logger.info("Starting Real-Time Event Pipeline...")
    spark = create_spark_session()
    writer = DeltaWriter(DELTA_BASE)

    # Read from Kafka
    raw_stream = read_kafka_stream(spark)

    # Parse and validate
    valid_events, invalid_events = parse_and_validate(raw_stream)

    # --- Bronze Layer: write raw valid events ---
    bronze_query = (
        valid_events.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze")
        .option("path", f"{DELTA_BASE}/bronze/events")
        .trigger(processingTime="10 seconds")
        .start()
    )
    logger.info("Bronze layer stream started")

    # --- DLQ: write invalid events ---
    dlq_query = (
        invalid_events
        .select("json_value", "kafka_timestamp")
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/dlq")
        .option("path", f"{DELTA_BASE}/dlq/bad_events")
        .trigger(processingTime="30 seconds")
        .start()
    )
    logger.info("DLQ stream started")

    # --- Silver Layer: micro-batch transformation ---
    silver_query = (
        valid_events.writeStream
        .foreachBatch(lambda batch_df, batch_id: process_silver_batch(batch_df, batch_id, writer))
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/silver")
        .trigger(processingTime="30 seconds")
        .start()
    )
    logger.info("Silver layer stream started")

    # Wait for termination
    spark.streams.awaitAnyTermination()


def process_silver_batch(batch_df, batch_id: int, writer: DeltaWriter):
    """Process a micro-batch: Bronze → Silver → Gold transformations."""
    if batch_df.isEmpty():
        return

    logger.info(f"Processing batch {batch_id}: {batch_df.count()} events")

    # Bronze → Silver
    silver_df = bronze_to_silver(batch_df)
    writer.write_silver(silver_df)

    # Silver → Gold (hourly revenue)
    gold_df = silver_to_gold_hourly_revenue(silver_df)
    if not gold_df.isEmpty():
        writer.merge_gold_hourly(gold_df)

    logger.info(f"Batch {batch_id} complete")


if __name__ == "__main__":
    run_pipeline()
