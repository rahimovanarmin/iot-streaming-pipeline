"""Deterministic simulator and fault injection; no Kafka dependency."""
import argparse
import json
import math
import os
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


def generate_events(seed=42, late_rate=0.05, malformed_rate=0.01):
    if not all(math.isfinite(r) and 0 <= r <= 1 for r in (late_rate, malformed_rate)):
        raise ValueError("Rates must be between 0 and 1")
    rng = random.Random(seed)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    events = []
    for tick in range(240):
        for sensor in range(1, 6):
            index = len(events)
            event = {
                "event_id": f"{seed}-{index:06d}",
                "event_timestamp": (start + timedelta(seconds=tick * 5)).isoformat(),
                "sensor_id": f"sensor-{sensor:02d}",
                "temperature": round(rng.uniform(15, 35), 2),
            }
            events.append({
                "replay_id": event["event_id"],
                "sequence": index,
                "arrival_seconds": tick * 5,
                "key": event["sensor_id"],
                "value": json.dumps(event),
            })
    total = len(events)
    late_count = math.ceil(total * late_rate)
    malformed_count = math.ceil(total * malformed_rate)
    eligible = [i for i, event in enumerate(events) if event["arrival_seconds"] <= 950]
    if late_count > len(eligible) or late_count + malformed_count > total:
        raise ValueError("Requested fault rates are too large for this replay")
    late_indices = rng.sample(eligible, late_count)
    late_set = set(late_indices)
    remaining = [i for i in range(total) if i not in late_set]
    malformed_indices = rng.sample(remaining, malformed_count)
    for position, index in enumerate(late_indices):
        events[index]["arrival_seconds"] += 6 if position % 2 == 0 else 240
    for position, index in enumerate(malformed_indices):
        if position % 2 == 0:
            events[index]["value"] = "{invalid_json"
        else:
            event = json.loads(events[index]["value"])
            event["temperature"] = "invalid"
            events[index]["value"] = json.dumps(event)
    events.sort(key=lambda e: (e["arrival_seconds"], e["sequence"]))
    return events, late_count, malformed_count


def write_replay(path, seed=42, late_rate=0.05, malformed_rate=0.01):
    events, late, malformed = generate_events(seed, late_rate, malformed_rate)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as file:
        for event in events:
            file.write(json.dumps(event) + "\n")
    temporary.replace(path)
    print(f"Total events: {len(events)} | Delayed: {late} | Malformed: {malformed} | Seed: {seed}")
    print(f"Replay file: {path}", flush=True)
    return events


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=int(os.getenv("REPLAY_SEED", "42")))
    parser.add_argument("--late-rate", type=float, default=float(os.getenv("LATE_RATE", "0.05")))
    parser.add_argument("--malformed-rate", type=float, default=float(os.getenv("MALFORMED_RATE", "0.01")))
    parser.add_argument("--output", default="data/replay.jsonl")
    args = parser.parse_args()
    write_replay(args.output, args.seed, args.late_rate, args.malformed_rate)


if __name__ == "__main__":
    main()
