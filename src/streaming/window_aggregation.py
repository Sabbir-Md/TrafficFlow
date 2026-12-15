
"""Event-time window aggregation for TrafficFlow streaming events.

This module provides a testable Python reference implementation.
The continuous production pipeline will use Apache Flink.
"""

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Iterable

from src.streaming.event_schema import TrafficEvent
from src.streaming.event_validation import validate_traffic_event


UTC = timezone.utc
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

DEFAULT_WINDOW_DURATION = timedelta(minutes=5)
DEFAULT_WATERMARK_DELAY = timedelta(seconds=30)


def _parse_event_time(event: TrafficEvent) -> datetime:
    """Parse an event timestamp and normalize it to UTC."""

    parsed = datetime.fromisoformat(
        event.event_time.replace("Z", "+00:00")
    )

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("event_time must include a timezone.")

    return parsed.astimezone(UTC)


def _get_window_start(
    event_time: datetime,
    window_duration: timedelta,
) -> datetime:
    """Return the UTC start of the event's tumbling window."""

    elapsed = event_time - EPOCH
    window_number = elapsed // window_duration

    return EPOCH + window_number * window_duration


def aggregate_traffic_events(
    events: Iterable[TrafficEvent],
    window_duration: timedelta = DEFAULT_WINDOW_DURATION,
    watermark_delay: timedelta = DEFAULT_WATERMARK_DELAY,
) -> dict[str, list]:
    """Aggregate traffic events into event-time tumbling windows.

    Events are grouped by window start and source.

    The watermark advances to:
        maximum observed event time - watermark delay

    An event is considered late when its window end is at or
    before the watermark that existed when the event arrived.

    Returns:
        A dictionary containing:
            rows: finalized aggregate records
            late_events: events excluded as late
    """

    if not isinstance(window_duration, timedelta):
        raise ValueError("window_duration must be a timedelta.")

    if window_duration <= timedelta(0):
        raise ValueError("window_duration must be positive.")

    if not isinstance(watermark_delay, timedelta):
        raise ValueError("watermark_delay must be a timedelta.")

    if watermark_delay < timedelta(0):
        raise ValueError("watermark_delay cannot be negative.")

    aggregates = defaultdict(
        lambda: {
            "event_count": 0,
            "total_traffic_volume": 0,
            "min_traffic_volume": None,
            "max_traffic_volume": None,
        }
    )

    max_event_time = None
    watermark = None
    late_events = []

    for event in events:
        validate_traffic_event(event)
        event_time = _parse_event_time(event)

        window_start = _get_window_start(
            event_time,
            window_duration,
        )
        window_end = window_start + window_duration

        # Evaluate lateness against the watermark from earlier events.
        if watermark is not None and window_end <= watermark:
            late_events.append(event)
            continue

        key = (window_start, event.source)
        aggregate = aggregates[key]
        volume = event.traffic_volume

        aggregate["event_count"] += 1
        aggregate["total_traffic_volume"] += volume

        if aggregate["min_traffic_volume"] is None:
            aggregate["min_traffic_volume"] = volume
            aggregate["max_traffic_volume"] = volume
        else:
            aggregate["min_traffic_volume"] = min(
                aggregate["min_traffic_volume"],
                volume,
            )
            aggregate["max_traffic_volume"] = max(
                aggregate["max_traffic_volume"],
                volume,
            )

        if max_event_time is None or event_time > max_event_time:
            max_event_time = event_time
            watermark = max_event_time - watermark_delay

    rows = []

    for (window_start, source), aggregate in aggregates.items():
        event_count = aggregate["event_count"]
        total_volume = aggregate["total_traffic_volume"]

        rows.append(
            {
                "window_start": window_start,
                "window_end": window_start + window_duration,
                "source": source,
                "event_count": event_count,
                "avg_traffic_volume": total_volume / event_count,
                "min_traffic_volume": aggregate["min_traffic_volume"],
                "max_traffic_volume": aggregate["max_traffic_volume"],
                "total_traffic_volume": total_volume,
            }
        )

    rows.sort(key=lambda row: (row["window_start"], row["source"]))

    return {
        "rows": rows,
        "late_events": late_events,
    }
