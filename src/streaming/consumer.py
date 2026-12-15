
"""Kafka consumer for TrafficFlow streaming events."""

import logging
import os
from typing import Iterator

from kafka import KafkaConsumer
from kafka.errors import KafkaError

from src.streaming.event_schema import TrafficEvent
from src.streaming.event_validation import validate_event_json


logger = logging.getLogger(__name__)


class TrafficKafkaConsumer:
    """Consumes and validates traffic events from Kafka."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "traffic-events",
        group_id: str = "trafficflow-consumer",
        auto_offset_reset: str = "earliest",
    ) -> None:

        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=False,
            key_deserializer=lambda key: (
                key.decode("utf-8") if key else None
            ),
            value_deserializer=lambda value: value.decode("utf-8"),
            consumer_timeout_ms=10000,
        )

        logger.info(
            "Connected to Kafka consumer: topic=%s, group=%s",
            topic,
            group_id,
        )

    def consume(self) -> Iterator[TrafficEvent]:
        """Consume messages and yield validated traffic events."""

        try:
            for message in self.consumer:
                try:
                    event = validate_event_json(message.value)

                    logger.info(
                        "Consumed event %s from partition %s, offset %s",
                        event.event_id,
                        message.partition,
                        message.offset,
                    )

                    yield event
                    self.consumer.commit()

                except (ValueError, TypeError, UnicodeDecodeError):
                    logger.exception(
                        "Invalid traffic event at offset %s",
                        message.offset,
                    )

        except KafkaError:
            logger.exception("Kafka consumer error")
            raise

    def close(self) -> None:
        """Close the Kafka consumer."""
        self.consumer.close()
        logger.info("Kafka consumer closed.")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


def main() -> None:
    """Run a simple traffic event consumer."""

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092",
    )

    topic = os.getenv("KAFKA_TOPIC", "traffic-events")

    with TrafficKafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        group_id="trafficflow-python-consumer",
    ) as consumer:

        print("Listening for traffic events...")

        for event in consumer.consume():
            print(f"Received: {event.to_json()}")


if __name__ == "__main__":
    main()