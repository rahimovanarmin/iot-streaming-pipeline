"""Independent reference calculation from replay file + PostgreSQL comparison."""
import argparse
import json
import math
import time
from datetime import datetime, timezone
from decimal import Decimal

import pandas as pd


def expected_results(path):
    # Do not import the consumer, validation or windowing implementation.
    # Arrival order is meaningful within each key; cross-key interleaving is irrelevant.
    replay = pd.read_json(path, lines=True, dtype=False)
    replay = replay.sort_values(["arrival_seconds", "sequence"], kind="stable")
    valid, dead = [], set()
    seen = set()
    for row in replay.to_dict("records"):
        try:
            event = json.loads(row["value"])
            if not isinstance(event, dict):
                raise ValueError()
            eid, sensor, ts, temp = (
                event["event_id"], event["sensor_id"],
                event["event_timestamp"], event["temperature"],
            )
            if any(not isinstance(v, str) or not v.strip() or "\x00" in v or len(v) > 255 for v in (eid, sensor)):
                raise ValueError()
            if sensor != row["key"] or type(temp) not in (int, float):
                raise ValueError()
            if not math.isfinite(temp) or not -80 <= temp <= 150:
                raise ValueError()
            timestamp = datetime.fromisoformat(ts)
            if timestamp.tzinfo is None:
                raise ValueError()
            timestamp = timestamp.astimezone(timezone.utc)
            if not 2000 <= timestamp.year <= 2100:
                raise ValueError()
        except (ValueError, TypeError, KeyError, OverflowError):
            dead.add("invalid:" + row["replay_id"])
            continue
        if eid in seen:
            continue
        seen.add(eid)
        valid.append({"event_id": eid, "sensor_id": sensor, "event_timestamp": timestamp,
                      "temperature": Decimal(str(temp)), "t": float(temp)})
    columns = ["sensor_id", "window_start", "event_count", "average_temperature"]
    if not valid:
        return pd.DataFrame(columns=columns), set(), dead, dead
    frame = pd.DataFrame(valid)
    frame["event_timestamp"] = pd.to_datetime(frame["event_timestamp"], utc=True)
    frame["window_start"] = frame["event_timestamp"].dt.floor("60s")
    # The prior maximum, not the current arrival, determines window closure.
    prior = frame.groupby("sensor_id")["event_timestamp"].cummax()
    prior = prior.groupby(frame["sensor_id"]).shift()
    closed = prior >= (frame["window_start"] + pd.Timedelta(seconds=90))
    late = set(frame.loc[closed, "event_id"])
    accepted = frame.loc[~closed]
    expected = accepted.groupby(["sensor_id", "window_start"], as_index=False).agg(
        event_count=("event_id", "count"), average_temperature=("t", "mean"),
    )
    processed = {"event:" + eid for eid in seen} | dead
    return expected, late, dead, processed


def compare(conn, path, wait=120):
    expected, late, dead, processed = expected_results(path)
    deadline = time.monotonic() + wait
    while True:
        try:
            count = conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
        except Exception:
            # The migration may not have run yet. Autocommit keeps the connection usable.
            count = 0
        if count >= len(processed) or time.monotonic() >= deadline:
            break
        time.sleep(1)
    # A single repeatable-read transaction ensures tables describe the same instant.
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        rows = conn.execute(
            """SELECT sensor_id, window_start, event_count, average_temperature
               FROM window_aggregates"""
        ).fetchall()
        actual_late = {r[0] for r in conn.execute("SELECT event_id FROM late_events")}
        actual_dead = {r[0] for r in conn.execute("SELECT event_key FROM dead_letters")}
        actual_processed = {r[0] for r in conn.execute("SELECT event_key FROM processed_events")}
        n, first, last = conn.execute(
            "SELECT COUNT(*), MIN(processed_at), MAX(processed_at) FROM processed_events"
        ).fetchone()
    columns = ["sensor_id", "window_start", "event_count", "average_temperature"]
    actual = pd.DataFrame(rows, columns=columns)
    actual["window_start"] = pd.to_datetime(actual["window_start"], utc=True)
    expected["window_start"] = pd.to_datetime(expected["window_start"], utc=True)
    actual["average_temperature"] = actual["average_temperature"].astype(float)
    combined = expected.merge(actual, on=["sensor_id", "window_start"], how="outer",
                              suffixes=("_expected", "_actual"), indicator=True)
    bad = combined.loc[
        (combined["_merge"] != "both")
        | (combined["event_count_expected"] != combined["event_count_actual"])
        | ((combined["average_temperature_expected"] -
            combined["average_temperature_actual"]).abs() > 1e-9)
    ]
    accepted = int(expected["event_count"].sum())
    report = {
        "expected_events": len(processed),
        "accepted": accepted,
        "late": len(late),
        "dead_letters": len(dead),
        "windows": len(expected),
        "database_events": n,
        "window_mismatches": len(bad),
        "late_id_match": actual_late == late,
        "dead_letter_id_match": actual_dead == dead,
        "processed_id_match": actual_processed == processed,
    }
    elapsed = (last - first).total_seconds() if first and last else 0
    report["sink_elapsed_seconds"] = round(elapsed, 6)
    report["sink_events_per_second"] = round((n - 1) / elapsed, 2) if elapsed > 0 else None
    report["passed"] = (
        bad.empty and report["late_id_match"] and report["dead_letter_id_match"]
        and report["processed_id_match"]
    )
    if not bad.empty:
        print(bad.head(10).to_string(index=False))
    print(json.dumps(report, indent=2))
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", default="data/replay.jsonl")
    parser.add_argument("--wait", type=int, default=120)
    args = parser.parse_args()
    from src.database import connect_database
    with connect_database() as conn:
        report = compare(conn, args.file, args.wait)
    if not report["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
