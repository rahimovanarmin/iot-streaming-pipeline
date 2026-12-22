CREATE TABLE IF NOT EXISTS processed_events (
    event_key TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS sensor_watermarks (
    sensor_id TEXT PRIMARY KEY,
    max_event_time TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS window_aggregates (
    sensor_id TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    event_count BIGINT NOT NULL CHECK (event_count > 0),
    temperature_sum NUMERIC NOT NULL,
    average_temperature NUMERIC GENERATED ALWAYS AS (temperature_sum / event_count) STORED,
    PRIMARY KEY (sensor_id, window_start)
);
CREATE TABLE IF NOT EXISTS dead_letters (
    event_key TEXT PRIMARY KEY,
    message_key TEXT,
    raw_message TEXT NOT NULL,
    reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS late_events (
    event_id TEXT PRIMARY KEY,
    sensor_id TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    temperature NUMERIC NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    watermark TIMESTAMPTZ NOT NULL,
    raw_message TEXT NOT NULL
);
