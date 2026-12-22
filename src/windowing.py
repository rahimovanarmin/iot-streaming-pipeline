"""Pure per-sensor event-time window logic."""
from datetime import datetime, timedelta, timezone
from math import floor

WINDOW_SIZE = 60
ALLOWED_LATENESS = 30


def get_window_bounds(event_timestamp):
    start_seconds = floor(event_timestamp.timestamp() / WINDOW_SIZE) * WINDOW_SIZE
    start = datetime.fromtimestamp(start_seconds, tz=timezone.utc)
    return start, start + timedelta(seconds=WINDOW_SIZE)


def get_watermark(max_event_time):
    return max_event_time - timedelta(seconds=ALLOWED_LATENESS)


def is_window_closed(window_end, max_event_time):
    return max_event_time is not None and window_end <= get_watermark(max_event_time)
