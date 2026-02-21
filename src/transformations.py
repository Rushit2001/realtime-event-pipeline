"""
Business logic transformations for the medallion architecture.
Bronze (raw) → Silver (cleaned/enriched) → Gold (aggregated).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def bronze_to_silver(df: DataFrame) -> DataFrame:
    """
    Transform raw Bronze events into cleaned Silver layer.
    - Parse timestamps
    - Deduplicate by event_id
    - Cast types and handle nulls
    - Add derived columns
    """
    return (
        df
        # Parse timestamp
        .withColumn(
            "event_ts",
            F.to_timestamp(F.col("event_timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSX")
        )
        # Drop rows with unparseable timestamps
        .filter(F.col("event_ts").isNotNull())
        # Deduplicate: keep first occurrence of each event_id
        .withColumn(
            "_row_num",
            F.row_number().over(
                Window.partitionBy("event_id").orderBy(F.col("event_ts"))
            )
        )
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
        # Cast and clean
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("quantity", F.coalesce(F.col("quantity").cast("int"), F.lit(1)))
        .withColumn("amount", F.when(F.col("amount") < 0, F.lit(None)).otherwise(F.col("amount")))
        # Derived columns
        .withColumn("event_date", F.to_date(F.col("event_ts")))
        .withColumn("event_hour", F.hour(F.col("event_ts")))
        .withColumn("is_purchase", (F.col("event_type") == "purchase").cast("int"))
        # Drop raw timestamp string
        .drop("event_timestamp")
    )


def silver_to_gold_hourly_revenue(df: DataFrame) -> DataFrame:
    """
    Aggregate Silver events into hourly revenue metrics (Gold layer).
    """
    return (
        df
        .filter(F.col("event_type") == "purchase")
        .groupBy("event_date", "event_hour")
        .agg(
            F.count("event_id").alias("total_orders"),
            F.sum("amount").alias("total_revenue"),
            F.avg("amount").alias("avg_order_value"),
            F.countDistinct("user_id").alias("unique_buyers"),
            F.sum("quantity").alias("total_items_sold"),
        )
        .withColumn("revenue_per_buyer", F.round(F.col("total_revenue") / F.col("unique_buyers"), 2))
        .orderBy("event_date", "event_hour")
    )


def silver_to_gold_funnel(df: DataFrame) -> DataFrame:
    """
    Build conversion funnel metrics from Silver layer.
    Tracks: page_view → product_view → cart_add → purchase
    """
    return (
        df
        .groupBy("event_date", "event_hour")
        .agg(
            F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
            F.sum(F.when(F.col("event_type") == "product_view", 1).otherwise(0)).alias("product_views"),
            F.sum(F.when(F.col("event_type") == "cart_add", 1).otherwise(0)).alias("cart_adds"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.countDistinct("user_id").alias("unique_users"),
            F.countDistinct("session_id").alias("unique_sessions"),
        )
        .withColumn(
            "view_to_cart_rate",
            F.round(F.col("cart_adds") / F.greatest(F.col("product_views"), F.lit(1)), 4)
        )
        .withColumn(
            "cart_to_purchase_rate",
            F.round(F.col("purchases") / F.greatest(F.col("cart_adds"), F.lit(1)), 4)
        )
        .orderBy("event_date", "event_hour")
    )


def silver_to_gold_product_performance(df: DataFrame) -> DataFrame:
    """
    Product-level performance metrics from Silver layer.
    """
    purchases = df.filter(F.col("event_type") == "purchase")

    return (
        purchases
        .groupBy("product_id", "product_name", "category")
        .agg(
            F.count("event_id").alias("total_orders"),
            F.sum("amount").alias("total_revenue"),
            F.avg("amount").alias("avg_order_value"),
            F.sum("quantity").alias("total_quantity"),
            F.countDistinct("user_id").alias("unique_buyers"),
        )
        .orderBy(F.desc("total_revenue"))
    )
