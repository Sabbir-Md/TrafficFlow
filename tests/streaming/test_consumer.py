from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from src.streaming.consumer import TrafficKafkaConsumer


def test_consumer_commits_only_after_yielded_event_is_processed():
    message = SimpleNamespace(
        value='{"event_id":"event-1","event_time":"2024-01-01T00:00:00Z","traffic_volume":100,"source":"test"}',
        partition=0,
        offset=0,
    )
    kafka_consumer = MagicMock()
    kafka_consumer.__iter__.return_value = iter([message])

    with patch("src.streaming.consumer.KafkaConsumer", return_value=kafka_consumer):
        consumer = TrafficKafkaConsumer()

    events = consumer.consume()

    event = next(events)
    assert event.event_id == "event-1"
    kafka_consumer.commit.assert_not_called()

    try:
        next(events)
    except StopIteration:
        pass

    kafka_consumer.commit.assert_called_once_with()
