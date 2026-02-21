"""
Kafka producer that sends e-commerce events to the streaming pipeline.
Handles serialization, partitioning by user_id, and delivery callbacks.
"""

import json
import logging
import time
from typing import Optional

from confluent_kafka import Producer, KafkaError
from src.event_generator import event_stream, generate_event

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


class EventProducer:
    """Kafka producer for e-commerce events with delivery guarantees."""

    def __init__(self, bootstrap_servers: str = "localhost:9092", topic: str = "ecommerce_events"):
        self.topic = topic
        self.delivered = 0
        self.failed = 0

        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",                    # Wait for all replicas
            "retries": 3,
            "retry.backoff.ms": 1000,
            "enable.idempotence": True,       # Exactly-once producer
            "compression.type": "snappy",     # Reduce network bandwidth
            "linger.ms": 5,                   # Batch small messages
            "batch.size": 32768,              # 32KB batch size
        })

    def _delivery_callback(self, err: Optional[KafkaError], msg):
        """Callback fired on message delivery (success or failure)."""
        if err:
            logger.error(f"Delivery failed: {err}")
            self.failed += 1
        else:
            self.delivered += 1

    def send_event(self, event: dict) -> None:
        """Send a single event to Kafka, partitioned by user_id."""
        key = event.get("user_id", "unknown")
        value = json.dumps(event).encode("utf-8")

        self.producer.produce(
            topic=self.topic,
            key=key.encode("utf-8"),
            value=value,
            callback=self._delivery_callback,
        )
        # Serve delivery callbacks without blocking
        self.producer.poll(0)

    def flush(self) -> None:
        """Flush remaining messages and wait for delivery."""
        remaining = self.producer.flush(timeout=10)
        if remaining > 0:
            logger.warning(f"{remaining} messages still in queue after flush")

    def get_stats(self) -> dict:
        """Return delivery statistics."""
        return {
            "delivered": self.delivered,
            "failed": self.failed,
            "total": self.delivered + self.failed,
        }


def run_producer(rate: int = 100, duration: int = 60, bootstrap_servers: str = "localhost:9092"):
    """Run the event producer for a specified duration."""
    producer = EventProducer(bootstrap_servers=bootstrap_servers)
    logger.info(f"Starting producer: {rate} events/sec for {duration}s → topic '{producer.topic}'")

    start = time.time()
    count = 0

    for event in event_stream(rate=rate):
        producer.send_event(event)
        count += 1

        if count % 1000 == 0:
            elapsed = time.time() - start
            logger.info(f"Sent {count:,} events ({count/elapsed:.0f} evt/s)")

        if duration > 0 and (time.time() - start) >= duration:
            break

    producer.flush()
    stats = producer.get_stats()
    logger.info(f"Complete: {stats['delivered']:,} delivered, {stats['failed']:,} failed in {time.time()-start:.1f}s")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Kafka Event Producer")
    parser.add_argument("--rate", type=int, default=100)
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    args = parser.parse_args()

    run_producer(args.rate, args.duration, args.bootstrap_servers)
