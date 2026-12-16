
"""Kafka producer for TrafficFlow streaming events."""

import logging
import os

from kafka import KafkaProducer
from kafka.errors import KafkaError

from src.streaming.event_schema import TrafficEvent
from src.streaming.event_validation import validate_traffic_event


logger = logging.getLogger(__name__)


class TrafficKafkaProducer:
    """Publishes validated traffic events to Kafka."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "traffic-events",
    ) -> None:
        self.topic = topic

        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda key: key.encode("utf-8"),
            value_serializer=lambda value: value.encode("utf-8"),
            acks="all",
            retries=5,
            max_in_flight_requests_per_connection=1,
            request_timeout_ms=30000,
        )

        logger.info(
            "Connected to Kafka at %s; topic=%s",
            bootstrap_servers,
            topic,
        )

    def publish(self, event: TrafficEvent):
        """Validate and publish a traffic event."""

        validate_traffic_event(event)

        try:
            future = self.producer.send(
                self.topic,
                key=event.event_id,
                value=event.to_json(),
            )

            metadata = future.get(timeout=30)

            logger.info(
                "Published event %s to partition %s, offset %s",
                event.event_id,
                metadata.partition,
                metadata.offset,
            )

            return metadata

        except KafkaError:
            logger.exception(
                "Failed to publish event %s",
                event.event_id,
            )
            raise

    def flush(self) -> None:
        """Wait for pending messages to be delivered."""
        self.producer.flush()

    def close(self) -> None:
        """Flush and close the Kafka producer."""
        self.producer.flush()
        self.producer.close()
        logger.info("Kafka producer closed.")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


def main() -> None:
    """Publish one synthetic traffic event as a smoke test."""

    from datetime import datetime, timezone

    from src.streaming.event_schema import create_traffic_event

    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092",
    )

    topic = os.getenv("KAFKA_TOPIC", "traffic-events")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    event = create_traffic_event(
        event_id="traffic-python-test-001",
        event_time=datetime.now(timezone.utc),
        traffic_volume=3250,
        source="trafficflow-python-producer",
    )

    with TrafficKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
    ) as producer:
        metadata = producer.publish(event)

        print("Successfully published traffic event.")
        print(f"Topic: {metadata.topic}")
        print(f"Partition: {metadata.partition}")
        print(f"Offset: {metadata.offset}")
        print(f"Event: {event.to_json()}")


if __name__ == "__main__":
    main()
