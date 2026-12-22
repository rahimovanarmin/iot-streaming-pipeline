import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


def generate_events(seed=42, late_rate=0.05, malformed_rate=0.01):
    rng = random.Random(seed)
    start_time = datetime(2026, 1, 1, tzinfo=timezone.utc)

    events = []

    for tick in range(240):
        for sensor in range(1, 6):
            index = len(events)
            event_time = start_time + timedelta(seconds=tick * 5)

            event = {
                "event_id": f"{seed}-{index:06d}",
                "event_timestamp": event_time.isoformat(),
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
    late_count = int(total * late_rate)
    malformed_count = int(total * malformed_rate)

    eligible = [
        i for i, event in enumerate(events)
        if event["arrival_seconds"] <= 950
    ]

    late_indices = rng.sample(eligible, late_count)
    late_set = set(late_indices)

    remaining = [
        i for i in range(total) if i not in late_set
    ]

    malformed_indices = rng.sample(remaining, malformed_count)

    for position, index in enumerate(late_indices):
        delay = 6 if position % 2 == 0 else 240
        events[index]["arrival_seconds"] += delay

    for position, index in enumerate(malformed_indices):
        if position % 2 == 0:
            events[index]["value"] = "{invalid_json"
        else:
            event = json.loads(events[index]["value"])
            event["temperature"] = "invalid"
            events[index]["value"] = json.dumps(event)

    events.sort(
        key=lambda event: (
            event["arrival_seconds"],
            event["sequence"],
        )
    )

    return events, late_count, malformed_count


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--late-rate", type=float, default=0.05)
    parser.add_argument("--malformed-rate", type=float, default=0.01)
    parser.add_argument("--output", default="data/replay.jsonl")
    args = parser.parse_args()

    events, late_count, malformed_count = generate_events(
        args.seed,
        args.late_rate,
        args.malformed_rate,
    )

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)

    with output.open("w", encoding="utf-8") as file:
        for event in events:
            file.write(json.dumps(event) + "\n")

    print(f"Total events: {len(events)}")
    print(f"Delayed events injected: {late_count}")
    print(f"Malformed events: {malformed_count}")
    print(f"Seed: {args.seed}")
    print(f"Replay file: {output}")


if __name__ == "__main__":
    main()