
"""Validation utilities for TrafficFlow streaming events."""

from datetime import datetime
from typing import Any

from src.streaming.event_schema import TrafficEvent


def validate_traffic_event(event: TrafficEvent) -> None:
    """
    Validate a TrafficEvent.

    Raises:
        ValueError: If any event field is invalid.
    """

    if not isinstance(event, TrafficEvent):
        raise ValueError("Input must be a TrafficEvent instance.")

    if not isinstance(event.event_id, str) or not event.event_id.strip():
        raise ValueError("event_id must be a non-empty string.")

    if not isinstance(event.event_time, str) or not event.event_time.strip():
        raise ValueError("event_time must be a non-empty ISO 8601 string.")

    try:
        parsed_time = datetime.fromisoformat(
            event.event_time.replace("Z", "+00:00")
        )
    except ValueError as exc:
        raise ValueError("event_time must be a valid ISO 8601 timestamp.") from exc

    if parsed_time.tzinfo is None or parsed_time.utcoffset() is None:
        raise ValueError("event_time must include a timezone.")

    if (
        isinstance(event.traffic_volume, bool)
        or not isinstance(event.traffic_volume, int)
        or event.traffic_volume < 0
    ):
        raise ValueError("traffic_volume must be a non-negative integer.")

    if not isinstance(event.source, str) or not event.source.strip():
        raise ValueError("source must be a non-empty string.")


def validate_event_dict(data: dict[str, Any]) -> TrafficEvent:
    """Validate a dictionary and return a TrafficEvent."""

    if not isinstance(data, dict):
        raise ValueError("Event data must be a dictionary.")

    try:
        event = TrafficEvent.from_dict(data)
    except (KeyError, TypeError) as exc:
        raise ValueError(f"Invalid traffic event structure: {exc}") from exc

    validate_traffic_event(event)
    return event


def validate_event_json(payload: str) -> TrafficEvent:
    """Validate JSON and return a TrafficEvent."""

    if not isinstance(payload, str):
        raise ValueError("Event payload must be a string.")

    try:
        event = TrafficEvent.from_json(payload)
    except (ValueError, TypeError, KeyError) as exc:
        raise ValueError(f"Invalid traffic event JSON: {exc}") from exc

    validate_traffic_event(event)
    return event
