"""
Schema definitions and validation for e-commerce events.
Validates incoming events before writing to Bronze layer.
Invalid events are routed to the dead-letter queue.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)


# Spark schema for raw events
RAW_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("event_timestamp", StringType(), nullable=False),
    StructField("event_type", StringType(), nullable=False),
    StructField("user_id", StringType(), nullable=False),
    StructField("session_id", StringType(), nullable=True),
    StructField("product_id", StringType(), nullable=True),
    StructField("product_name", StringType(), nullable=True),
    StructField("category", StringType(), nullable=True),
    StructField("device", StringType(), nullable=True),
    StructField("region", StringType(), nullable=True),
    StructField("quantity", IntegerType(), nullable=True),
    StructField("amount", DoubleType(), nullable=True),
    StructField("currency", StringType(), nullable=True),
    StructField("payment_method", StringType(), nullable=True),
    StructField("search_query", StringType(), nullable=True),
])

VALID_EVENT_TYPES = {"page_view", "product_view", "cart_add", "cart_remove", "purchase", "search"}
VALID_DEVICES = {"mobile", "desktop", "tablet"}
VALID_REGIONS = {"US-East", "US-West", "US-Central", "EU-West", "EU-Central", "APAC"}


@dataclass
class ValidationResult:
    """Result of event validation."""
    is_valid: bool
    event: dict
    errors: list[str]


def validate_event(event: dict) -> ValidationResult:
    """
    Validate a single event against business rules.
    Returns ValidationResult with is_valid flag and error details.
    """
    errors = []

    # Required fields
    required = ["event_id", "event_timestamp", "event_type", "user_id"]
    for field in required:
        if field not in event or event[field] is None:
            errors.append(f"Missing required field: {field}")

    # Timestamp format
    if "event_timestamp" in event:
        try:
            datetime.fromisoformat(event["event_timestamp"].replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            errors.append(f"Invalid timestamp format: {event.get('event_timestamp')}")

    # Event type validation
    if event.get("event_type") not in VALID_EVENT_TYPES:
        errors.append(f"Invalid event_type: {event.get('event_type')}")

    # Purchase events must have positive amount
    if event.get("event_type") == "purchase":
        amount = event.get("amount")
        if amount is None or amount <= 0:
            errors.append(f"Purchase event has invalid amount: {amount}")

    # Amount should never be negative
    if "amount" in event and event["amount"] is not None and event["amount"] < 0:
        errors.append(f"Negative amount detected: {event['amount']}")

    return ValidationResult(
        is_valid=len(errors) == 0,
        event=event,
        errors=errors,
    )
