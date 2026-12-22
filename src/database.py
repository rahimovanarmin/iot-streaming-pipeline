"""Transactional sink: deduplication and data mutations commit together."""
import os
from pathlib import Path

import psycopg

from src.validation import validate_event
from src.windowing import get_window_bounds, get_watermark, is_window_closed


def connect_database():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        dbname=os.getenv("POSTGRES_DB", "iot_db"),
        user=os.getenv("POSTGRES_USER", "iot_user"),
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=True,
    )


def initialize_database(conn):
    path = Path(__file__).resolve().parents[1] / "sql" / "001_init.sql"
    with conn.transaction():
        conn.execute(path.read_text(encoding="utf-8"))


def safe_text(value):
    return value.replace("\x00", "\\u0000")


def process_event(conn, raw_message, message_key, replay_id):
    raw_text = safe_text((raw_message or b"").decode("utf-8", errors="replace"))
    try:
        event = validate_event(raw_message, message_key)
        event_key = "event:" + event.event_id
        error = None
    except ValueError as exc:
        event = None
        event_key = "invalid:" + safe_text(replay_id)
        error = str(exc)

    # Returning from this context commits ALL writes, or rolls all of them back.
    with conn.transaction():
        inserted = conn.execute(
            """INSERT INTO processed_events (event_key) VALUES (%s)
               ON CONFLICT DO NOTHING RETURNING event_key""",
            (event_key,),
        ).fetchone()
        if inserted is None:
            return "duplicate"
        if error is not None:
            conn.execute(
                """INSERT INTO dead_letters (event_key, message_key, raw_message, reason)
                   VALUES (%s, %s, %s, %s)""",
                (event_key, safe_text(message_key), raw_text, safe_text(error)),
            )
            return "dead_letter"

        start, end = get_window_bounds(event.event_timestamp)
        conn.execute(
            """INSERT INTO sensor_watermarks (sensor_id, max_event_time)
               VALUES (%s, %s) ON CONFLICT DO NOTHING""",
            (event.sensor_id, event.event_timestamp),
        )
        max_seen = conn.execute(
            """SELECT max_event_time FROM sensor_watermarks
               WHERE sensor_id = %s FOR UPDATE""",
            (event.sensor_id,),
        ).fetchone()[0]
        if is_window_closed(end, max_seen):
            conn.execute(
                """INSERT INTO late_events (
                   event_id, sensor_id, event_timestamp, temperature,
                   window_start, watermark, raw_message)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                (event.event_id, event.sensor_id, event.event_timestamp,
                 event.temperature, start, get_watermark(max_seen), raw_text),
            )
            return "late"

        conn.execute(
            """UPDATE sensor_watermarks
               SET max_event_time = GREATEST(max_event_time, %s)
               WHERE sensor_id = %s""",
            (event.event_timestamp, event.sensor_id),
        )
        conn.execute(
            """INSERT INTO window_aggregates (
               sensor_id, window_start, window_end, event_count, temperature_sum)
               VALUES (%s, %s, %s, 1, %s)
               ON CONFLICT (sensor_id, window_start) DO UPDATE SET
               event_count = window_aggregates.event_count + 1,
               temperature_sum = window_aggregates.temperature_sum + EXCLUDED.temperature_sum""",
            (event.sensor_id, start, end, event.temperature),
        )
        return "accepted"
