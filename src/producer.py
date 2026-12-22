"""Read the saved replay, send in arrival order, confirm delivery."""
import argparse
import json
import math
import os
import time

from confluent_kafka import Producer

from src.generate_events import write_replay
from src.kafka_setup import BOOTSTRAP_SERVERS, TOPIC, create_topic


def replay_events(path, speed):
    if not math.isfinite(speed) or speed < 0:
        raise ValueError("Replay speed must be nonnegative (0 = unthrottled)")
    create_topic()
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
        "partitioner": "consistent_random",
    })
    delivered = 0
    errors = []

    def on_delivery(error, message):
        nonlocal delivered
        if error:
            errors.append(str(error))
        else:
            delivered += 1

    start = time.monotonic()
    sent = 0
    with open(path, encoding="utf-8") as file:
        for line in file:
            item = json.loads(line)
            if speed > 0:
                delay = item["arrival_seconds"] / speed - (time.monotonic() - start)
                if delay > 0:
                    time.sleep(delay)
            while True:
                try:
                    producer.produce(
                        TOPIC, key=item["key"], value=item["value"],
                        headers=[("replay_id", item["replay_id"])], on_delivery=on_delivery,
                    )
                    sent += 1
                    break
                except BufferError:
                    producer.poll(0.1)
            producer.poll(0)
    pending = producer.flush(30)
    if errors or pending or delivered != sent:
        raise RuntimeError(f"Delivery failed: errors={errors}, pending={pending}")
    elapsed = time.monotonic() - start
    print(f"Delivered events: {delivered}")
    print(f"Elapsed time: {elapsed:.2f} seconds")
    print(f"Producer rate: {delivered / max(elapsed, 1e-9):.2f} events/sec")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--generate", action="store_true")
    parser.add_argument("--file", default="data/replay.jsonl")
    parser.add_argument("--speed", type=float, default=float(os.getenv("REPLAY_SPEED", "60")))
    args = parser.parse_args()
    if args.generate:
        write_replay(args.file, int(os.getenv("REPLAY_SEED", "42")),
                     float(os.getenv("LATE_RATE", "0.05")),
                     float(os.getenv("MALFORMED_RATE", "0.01")))
    replay_events(args.file, args.speed)


if __name__ == "__main__":
    main()
