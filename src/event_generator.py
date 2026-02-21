"""
Synthetic e-commerce event generator.
Produces realistic order, click, cart, and session events
for testing the streaming pipeline.
"""

import json
import random
import time
import argparse
import uuid
from datetime import datetime, timezone
from typing import Generator

# Product catalog
PRODUCTS = [
    {"id": "P001", "name": "Wireless Headphones", "category": "Electronics", "price": 79.99},
    {"id": "P002", "name": "Running Shoes", "category": "Sports", "price": 129.99},
    {"id": "P003", "name": "Coffee Maker", "category": "Kitchen", "price": 49.99},
    {"id": "P004", "name": "Yoga Mat", "category": "Sports", "price": 34.99},
    {"id": "P005", "name": "Laptop Stand", "category": "Electronics", "price": 59.99},
    {"id": "P006", "name": "Water Bottle", "category": "Sports", "price": 24.99},
    {"id": "P007", "name": "Desk Lamp", "category": "Home", "price": 44.99},
    {"id": "P008", "name": "Backpack", "category": "Travel", "price": 89.99},
    {"id": "P009", "name": "Bluetooth Speaker", "category": "Electronics", "price": 39.99},
    {"id": "P010", "name": "Notebook Set", "category": "Office", "price": 14.99},
]

EVENT_TYPES = ["page_view", "product_view", "cart_add", "cart_remove", "purchase", "search"]
EVENT_WEIGHTS = [0.35, 0.25, 0.15, 0.05, 0.10, 0.10]  # Realistic funnel distribution

REGIONS = ["US-East", "US-West", "US-Central", "EU-West", "EU-Central", "APAC"]
DEVICES = ["mobile", "desktop", "tablet"]
DEVICE_WEIGHTS = [0.55, 0.35, 0.10]

# Simulate ~1000 active users
USER_POOL = [f"usr_{str(i).zfill(5)}" for i in range(1, 1001)]


def generate_event() -> dict:
    """Generate a single realistic e-commerce event."""
    event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]
    product = random.choice(PRODUCTS)
    user_id = random.choice(USER_POOL)

    event = {
        "event_id": f"evt_{uuid.uuid4().hex[:12]}",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "event_type": event_type,
        "user_id": user_id,
        "session_id": f"sess_{uuid.uuid4().hex[:8]}",
        "product_id": product["id"],
        "product_name": product["name"],
        "category": product["category"],
        "device": random.choices(DEVICES, weights=DEVICE_WEIGHTS, k=1)[0],
        "region": random.choice(REGIONS),
    }

    # Add amount only for purchase events
    if event_type == "purchase":
        quantity = random.randint(1, 3)
        event["quantity"] = quantity
        event["amount"] = round(product["price"] * quantity, 2)
        event["currency"] = "USD"
        event["payment_method"] = random.choice(["credit_card", "debit_card", "paypal", "apple_pay"])
    elif event_type == "cart_add":
        event["quantity"] = random.randint(1, 3)
        event["amount"] = round(product["price"] * event["quantity"], 2)
    elif event_type == "search":
        event["search_query"] = random.choice(
            ["headphones", "running gear", "kitchen appliance", "gift ideas", "desk setup"]
        )

    # Randomly inject ~2% malformed events for DLQ testing
    if random.random() < 0.02:
        corruption = random.choice(["missing_user", "bad_timestamp", "negative_amount"])
        if corruption == "missing_user":
            del event["user_id"]
        elif corruption == "bad_timestamp":
            event["event_timestamp"] = "INVALID_DATE"
        elif corruption == "negative_amount" and "amount" in event:
            event["amount"] = -abs(event["amount"])

    return event


def event_stream(rate: int = 100) -> Generator[dict, None, None]:
    """Continuous event stream at the specified rate (events/second)."""
    interval = 1.0 / rate
    while True:
        yield generate_event()
        time.sleep(interval)


def generate_batch(count: int) -> list[dict]:
    """Generate a batch of events."""
    return [generate_event() for _ in range(count)]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E-commerce Event Generator")
    parser.add_argument("--rate", type=int, default=100, help="Events per second")
    parser.add_argument("--duration", type=int, default=60, help="Duration in seconds (0=infinite)")
    parser.add_argument("--output", choices=["stdout", "kafka"], default="stdout")
    args = parser.parse_args()

    print(f"Generating events at {args.rate}/sec for {args.duration}s...")
    start = time.time()
    count = 0

    for event in event_stream(rate=args.rate):
        if args.output == "stdout":
            print(json.dumps(event))
        count += 1

        if args.duration > 0 and (time.time() - start) >= args.duration:
            break

    print(f"\nGenerated {count:,} events in {time.time() - start:.1f}s")
