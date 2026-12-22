import json
import os
import time

from confluent_kafka import Producer, KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "sensor-events"
REPLAY_FILE = "data/replay.jsonl"
REPLAY_SPEED = float(os.getenv("REPLAY_SPEED", "60"))


def create_topic():
    admin = AdminClient({
        "bootstrap.servers": BOOTSTRAP_SERVERS
    })

    results = admin.create_topics([
        NewTopic(TOPIC, num_partitions=3, replication_factor=1)
    ])

    for future in results.values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def replay_events():
    if REPLAY_SPEED < 0:
        raise ValueError("Replay speed cannot be negative")

    create_topic()

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
    })

    errors = []
    delivered = 0

    def delivery_callback(error, message):
        nonlocal delivered

        if error:
            errors.append(str(error))
        else:
            delivered += 1

    start_time = time.monotonic()

    with open(REPLAY_FILE, encoding="utf-8") as file:
        for line in file:
            event = json.loads(line)

            if REPLAY_SPEED > 0:
                target = event["arrival_seconds"] / REPLAY_SPEED
                remaining = target - (time.monotonic() - start_time)

                if remaining > 0:
                    time.sleep(remaining)

            while True:
                try:
                    producer.produce(
                        topic=TOPIC,
                        key=event["key"],
                        value=event["value"],
                        headers={"replay_id": event["replay_id"]},
                        callback=delivery_callback,
                    )
                    break
                except BufferError:
                    producer.poll(0.1)

            producer.poll(0)

    pending = producer.flush(30)

    if errors or pending:
        raise RuntimeError(
            f"Delivery failed: {errors}, pending={pending}"
        )

    elapsed = time.monotonic() - start_time

    print(f"Delivered events: {delivered}")
    print(f"Elapsed time: {elapsed:.2f} seconds")
    print(f"Producer rate: {delivered / elapsed:.2f} events/sec")


if __name__ == "__main__":
    replay_events()