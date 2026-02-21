"""
Unit tests for event transformations and schema validation.
Uses PySpark test fixtures for DataFrame operations.
"""

import pytest
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.transformations import bronze_to_silver, silver_to_gold_hourly_revenue, silver_to_gold_funnel
from src.schema_registry import validate_event


@pytest.fixture(scope="session")
def spark():
    """Shared Spark session for all tests."""
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("TestEventPipeline")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


class TestSchemaValidation:
    """Tests for event schema validation."""

    def test_valid_purchase_event(self):
        event = {
            "event_id": "evt_abc123",
            "event_timestamp": "2026-02-21T14:30:00.000000+00:00",
            "event_type": "purchase",
            "user_id": "usr_001",
            "amount": 49.99,
        }
        result = validate_event(event)
        assert result.is_valid is True
        assert len(result.errors) == 0

    def test_missing_user_id(self):
        event = {
            "event_id": "evt_abc123",
            "event_timestamp": "2026-02-21T14:30:00.000000+00:00",
            "event_type": "page_view",
        }
        result = validate_event(event)
        assert result.is_valid is False
        assert any("user_id" in e for e in result.errors)

    def test_invalid_timestamp(self):
        event = {
            "event_id": "evt_abc123",
            "event_timestamp": "INVALID_DATE",
            "event_type": "page_view",
            "user_id": "usr_001",
        }
        result = validate_event(event)
        assert result.is_valid is False
        assert any("timestamp" in e.lower() for e in result.errors)

    def test_negative_amount_rejected(self):
        event = {
            "event_id": "evt_abc123",
            "event_timestamp": "2026-02-21T14:30:00.000000+00:00",
            "event_type": "purchase",
            "user_id": "usr_001",
            "amount": -10.00,
        }
        result = validate_event(event)
        assert result.is_valid is False

    def test_invalid_event_type(self):
        event = {
            "event_id": "evt_abc123",
            "event_timestamp": "2026-02-21T14:30:00.000000+00:00",
            "event_type": "invalid_type",
            "user_id": "usr_001",
        }
        result = validate_event(event)
        assert result.is_valid is False


class TestTransformations:
    """Tests for Bronze → Silver → Gold transformations."""

    def test_bronze_to_silver_deduplicates(self, spark):
        """Duplicate event_ids should be deduplicated, keeping first."""
        data = [
            ("evt_001", "2026-02-21T14:30:00.000000+00:00", "purchase", "usr_001", None, None, None, None, None, None, 1, 50.0, "USD", None, None),
            ("evt_001", "2026-02-21T14:30:01.000000+00:00", "purchase", "usr_001", None, None, None, None, None, None, 1, 50.0, "USD", None, None),
            ("evt_002", "2026-02-21T14:30:02.000000+00:00", "page_view", "usr_002", None, None, None, None, None, None, None, None, None, None, None),
        ]
        columns = ["event_id", "event_timestamp", "event_type", "user_id", "session_id",
                    "product_id", "product_name", "category", "device", "region",
                    "quantity", "amount", "currency", "payment_method", "search_query"]

        df = spark.createDataFrame(data, columns)
        result = bronze_to_silver(df)

        assert result.count() == 2  # Deduplicated
        assert result.filter(F.col("event_id") == "evt_001").count() == 1

    def test_bronze_to_silver_nulls_negative_amounts(self, spark):
        """Negative amounts should be set to null."""
        data = [
            ("evt_003", "2026-02-21T14:30:00.000000+00:00", "purchase", "usr_003", None, None, None, None, None, None, 1, -25.0, "USD", None, None),
        ]
        columns = ["event_id", "event_timestamp", "event_type", "user_id", "session_id",
                    "product_id", "product_name", "category", "device", "region",
                    "quantity", "amount", "currency", "payment_method", "search_query"]

        df = spark.createDataFrame(data, columns)
        result = bronze_to_silver(df)

        row = result.first()
        assert row["amount"] is None

    def test_gold_hourly_revenue_aggregation(self, spark):
        """Gold layer should aggregate purchases by date and hour."""
        data = [
            ("evt_010", "2026-02-21T14:30:00.000000+00:00", "purchase", "usr_010", None, None, None, None, None, None, 1, 50.0, "USD", None, None),
            ("evt_011", "2026-02-21T14:35:00.000000+00:00", "purchase", "usr_011", None, None, None, None, None, None, 2, 100.0, "USD", None, None),
            ("evt_012", "2026-02-21T14:40:00.000000+00:00", "page_view", "usr_012", None, None, None, None, None, None, None, None, None, None, None),
        ]
        columns = ["event_id", "event_timestamp", "event_type", "user_id", "session_id",
                    "product_id", "product_name", "category", "device", "region",
                    "quantity", "amount", "currency", "payment_method", "search_query"]

        df = spark.createDataFrame(data, columns)
        silver = bronze_to_silver(df)
        gold = silver_to_gold_hourly_revenue(silver)

        assert gold.count() == 1  # All in same hour
        row = gold.first()
        assert row["total_orders"] == 2
        assert row["total_revenue"] == 150.0
        assert row["unique_buyers"] == 2
