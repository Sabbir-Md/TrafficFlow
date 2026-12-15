
"""Event schema definitions for TrafficFlow streaming."""

from dataclasses import dataclass, asdict
from datetime import datetime
import json
from typing import Any


@dataclass(frozen=True)
class TrafficEvent:
    """Represents a single traffic observation."""

    event_id: str
    event_time: str
    traffic_volume: int
    source: str = "trafficflow"

    def to_dict(self) -> dict[str, Any]:
        """Convert the event into a dictionary."""
        return asdict(self)

    def to_json(self) -> str:
        """Serialize the event as JSON."""
        return json.dumps(self.to_dict(), separators=(",", ":"))

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TrafficEvent":
        """Create a traffic event from a dictionary."""
        return cls(
            event_id=data["event_id"],
            event_time=data["event_time"],
            traffic_volume=data["traffic_volume"],
            source=data.get("source", "trafficflow"),
        )

    @classmethod
    def from_json(cls, payload: str) -> "TrafficEvent":
        """Deserialize a JSON traffic event."""
        data = json.loads(payload)

        if not isinstance(data, dict):
            raise ValueError("Traffic event must be a JSON object.")

        return cls.from_dict(data)


def create_traffic_event(
    event_id: str,
    event_time: datetime,
    traffic_volume: int,
    source: str = "trafficflow",
) -> TrafficEvent:
    """Create a traffic event using a timezone-aware datetime."""

    if event_time.tzinfo is None or event_time.utcoffset() is None:
        raise ValueError("event_time must be timezone-aware.")

    return TrafficEvent(
        event_id=event_id,
        event_time=event_time.isoformat(),
        traffic_volume=traffic_volume,
        source=source,
    )