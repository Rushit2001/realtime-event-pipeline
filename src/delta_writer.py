"""
Delta Lake writer with merge/upsert logic for idempotent writes.
Handles Silver append writes and Gold merge operations.
"""

import logging
from pyspark.sql import DataFrame

from delta.tables import DeltaTable

logger = logging.getLogger(__name__)


class DeltaWriter:
    """Write DataFrames to Delta Lake with proper merge semantics."""

    def __init__(self, base_path: str):
        self.base_path = base_path

    def write_silver(self, df: DataFrame) -> None:
        """Append cleaned events to Silver layer, partitioned by date."""
        (
            df.write
            .format("delta")
            .mode("append")
            .partitionBy("event_date")
            .option("mergeSchema", "true")
            .save(f"{self.base_path}/silver/events")
        )
        logger.info(f"Silver: appended {df.count()} rows")

    def merge_gold_hourly(self, df: DataFrame) -> None:
        """
        Merge hourly revenue into Gold layer using upsert.
        Ensures reprocessing doesn't create duplicates.
        """
        gold_path = f"{self.base_path}/gold/hourly_revenue"
        spark = df.sparkSession

        try:
            gold_table = DeltaTable.forPath(spark, gold_path)

            # Upsert: update if same date+hour exists, insert otherwise
            (
                gold_table.alias("target")
                .merge(
                    df.alias("source"),
                    "target.event_date = source.event_date AND target.event_hour = source.event_hour"
                )
                .whenMatchedUpdate(set={
                    "total_orders": "source.total_orders",
                    "total_revenue": "source.total_revenue",
                    "avg_order_value": "source.avg_order_value",
                    "unique_buyers": "source.unique_buyers",
                    "total_items_sold": "source.total_items_sold",
                    "revenue_per_buyer": "source.revenue_per_buyer",
                })
                .whenNotMatchedInsertAll()
                .execute()
            )
            logger.info(f"Gold: merged {df.count()} hourly records")

        except Exception:
            # First write — table doesn't exist yet
            (
                df.write
                .format("delta")
                .mode("overwrite")
                .partitionBy("event_date")
                .save(gold_path)
            )
            logger.info(f"Gold: initialized with {df.count()} hourly records")
