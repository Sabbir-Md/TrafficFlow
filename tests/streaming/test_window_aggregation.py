
"""Tests for TrafficFlow event-time window aggregation."""

from datetime import datetime, timedelta, timezone

import pytest

from src.streaming.event_schema import TrafficEvent
from src.streaming.window_aggregation import (
    aggregate_traffic_events,
)


UTC = timezone.utc


def make_event(
    event_id: str,
    event_time: str,
    traffic_volume: int,
    source: str = "trafficflow",
) -> TrafficEvent:
    return TrafficEvent(
        event_id=event_id,
        event_time=event_time,
        traffic_volume=traffic_volume,
        source=source,
    )


def test_aggregates_events_in_same_window():
    events = [
        make_event("1", "2024-01-01T00:00:00Z", 100),
        make_event("2", "2024-01-01T00:01:00Z", 200),
        make_event("3", "2024-01-01T00:04:59Z", 300),
    ]

    result = aggregate_traffic_events(events)

    assert len(result["rows"]) == 1
    row = result["rows"][0]

    assert row["event_count"] == 3
    assert row["avg_traffic_volume"] == 200
    assert row["min_traffic_volume"] == 100
    assert row["max_traffic_volume"] == 300
    assert row["total_traffic_volume"] == 600
    assert row["window_start"] == datetime(2024, 1, 1, tzinfo=UTC)
    assert row["window_end"] == datetime(2024, 1, 1, 0, 5, tzinfo=UTC)


def test_events_at_window_boundary_go_to_next_window():
    events = [
        make_event("1", "2024-01-01T00:04:59Z", 100),
        make_event("2", "2024-01-01T00:05:00Z", 200),
    ]

    result = aggregate_traffic_events(events)

    assert len(result["rows"]) == 2

    assert result["rows"][0]["window_start"] == datetime(
        2024, 1, 1, 0, 0, tzinfo=UTC
    )
    assert result["rows"][1]["window_start"] == datetime(
        2024, 1, 1, 0, 5, tzinfo=UTC
    )


def test_groups_events_by_source():
    events = [
        make_event("1", "2024-01-01T00:00:00Z", 100, "sensor_a"),
        make_event("2", "2024-01-01T00:01:00Z", 200, "sensor_b"),
        make_event("3", "2024-01-01T00:02:00Z", 300, "sensor_a"),
    ]

    result = aggregate_traffic_events(events)

    assert len(result["rows"]) == 2

    rows = {row["source"]: row for row in result["rows"]}

    assert rows["sensor_a"]["event_count"] == 2
    assert rows["sensor_a"]["total_traffic_volume"] == 400
    assert rows["sensor_b"]["event_count"] == 1
    assert rows["sensor_b"]["total_traffic_volume"] == 200


def test_normalizes_offset_timestamps_to_utc():
    events = [
        make_event("1", "2024-01-01T01:00:00+01:00", 150),
        make_event("2", "2024-01-01T00:01:00Z", 250),
    ]

    result = aggregate_traffic_events(events)

    assert len(result["rows"]) == 1
    assert result["rows"][0]["window_start"] == datetime(
        2024, 1, 1, 0, 0, tzinfo=UTC
    )
    assert result["rows"][0]["total_traffic_volume"] == 400


def test_excludes_events_arriving_after_window_watermark():
    events = [
        make_event("1", "2024-01-01T00:00:00Z", 100),
        # Advances watermark to 00:05:00.
        make_event("2", "2024-01-01T00:05:30Z", 200),
        # Belongs to a window ending at 00:05:00.
        make_event("3", "2024-01-01T00:04:59Z", 300),
    ]

    result = aggregate_traffic_events(events)

    assert len(result["rows"]) == 2
    assert len(result["late_events"]) == 1
    assert result["late_events"][0].event_id == "3"


def test_accepts_event_at_window_end_when_watermark_has_not_reached_it():
    events = [
        make_event("1", "2024-01-01T00:00:00Z", 100),
        # Watermark becomes 00:04:30.
        make_event("2", "2024-01-01T00:05:00Z", 200),
    ]

    result = aggregate_traffic_events(events)

    assert len(result["rows"]) == 2
    assert result["late_events"] == []


def test_empty_input_returns_empty_results():
    result = aggregate_traffic_events([])

    assert result == {
        "rows": [],
        "late_events": [],
    }


@pytest.mark.parametrize(
    "window_duration, watermark_delay",
    [
        (timedelta(0), timedelta(seconds=30)),
        (timedelta(minutes=-5), timedelta(seconds=30)),
        (timedelta(minutes=5), timedelta(seconds=-1)),
    ],
)
def test_rejects_invalid_window_configuration(
    window_duration,
    watermark_delay,
):
    with pytest.raises(ValueError):
        aggregate_traffic_events(
            [],
            window_duration=window_duration,
            watermark_delay=watermark_delay,
        )


@pytest.mark.parametrize(
    "event",
    [
        make_event("1", "2024-01-01T00:00:00", 100),
        make_event("2", "not-a-timestamp", 100),
        make_event("3", "2024-01-01T00:00:00Z", -1),
        make_event("4", "2024-01-01T00:00:00Z", True),
        make_event("5", "2024-01-01T00:00:00Z", 100, ""),
    ],
)
def test_rejects_invalid_events(event):
    with pytest.raises(ValueError):
        aggregate_traffic_events([event])
