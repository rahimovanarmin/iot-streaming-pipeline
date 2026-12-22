"""Pure validation, independent of the broker and sink."""
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation


@dataclass(frozen=True)
class Event:
    event_id: str
    event_timestamp: datetime
    sensor_id: str
    temperature: Decimal


def validate_event(raw_message, message_key):
    try:
        data = json.loads(raw_message, parse_float=Decimal)
    except (ValueError, TypeError, RecursionError, InvalidOperation):
        raise ValueError("Invalid JSON") from None
    if not isinstance(data, dict):
        raise ValueError("Event must be a JSON object")
    for field in ("event_id", "event_timestamp", "sensor_id", "temperature"):
        if field not in data:
            raise ValueError(f"Missing field: {field}")
    for field in ("event_id", "sensor_id"):
        value = data[field]
        if not isinstance(value, str) or not value.strip() or "\x00" in value or len(value) > 255:
            raise ValueError(f"Invalid {field}")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise ValueError(f"Invalid {field}") from None
    if data["sensor_id"] != message_key:
        raise ValueError("Kafka key does not match sensor_id")
    try:
        timestamp = datetime.fromisoformat(data["event_timestamp"])
        if timestamp.tzinfo is None:
            raise ValueError("Timezone required")
        timestamp = timestamp.astimezone(timezone.utc)
        if not 2000 <= timestamp.year <= 2100:
            raise ValueError("Timestamp outside supported range")
    except (ValueError, TypeError, OverflowError):
        raise ValueError("Invalid event timestamp") from None
    temperature = data["temperature"]
    if isinstance(temperature, bool) or not isinstance(temperature, (int, Decimal)):
        raise ValueError("Temperature must be numeric")
    temperature = Decimal(temperature)
    if not temperature.is_finite() or not Decimal("-80") <= temperature <= Decimal("150"):
        raise ValueError("Temperature outside sensor range")
    return Event(data["event_id"], timestamp, data["sensor_id"], temperature)
