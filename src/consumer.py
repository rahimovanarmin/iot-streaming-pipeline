"""At-least-once Kafka consumer with an idempotent PostgreSQL sink."""
import os
import signal
import time
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, KafkaException

from src.database import connect_database, initialize_database, process_event
from src.kafka_setup import BOOTSTRAP_SERVERS, TOPIC, create_topic

running = True


def stop_consumer(signum, frame):
    global running
    running = False


def main():
    signal.signal(signal.SIGTERM, stop_consumer)
    signal.signal(signal.SIGINT, stop_consumer)
    stats = Counter()
    start = None
    heartbeat = Path("/tmp/consumer.heartbeat")
    with connect_database() as conn:
        initialize_database(conn)
        create_topic()
        consumer = Consumer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": os.getenv("CONSUMER_GROUP", "iot-consumer"),
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        })
        consumer.subscribe([TOPIC])
        print("Consumer started")
        try:
            while running:
                message = consumer.poll(1.0)
                heartbeat.touch()
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                if start is None:
                    start = time.monotonic()

                key = (message.key() or b"").decode("utf-8", errors="replace")
                header = dict(message.headers() or []).get("replay_id")
                replay_id = header.decode("utf-8", errors="replace") if header else (
                    f"{message.topic()}:{message.partition()}:{message.offset()}"
                )

                result = process_event(conn, message.value(), key, replay_id)

                # Intentional crash exactly after PostgreSQL commit, before Kafka commit.
                if os.getenv("CRASH_AFTER_DB_WRITE") == "1" and result != "duplicate":
                    print("Simulated crash after database commit, before offset commit")
                    os._exit(99)

                offsets = consumer.commit(message=message, asynchronous=False)
                for offset in offsets or []:
                    if offset.error:
                        raise KafkaException(offset.error)
                stats[result] += 1
                total = sum(stats.values())
                if total % 100 == 0:
                    elapsed = max(time.monotonic() - start, 1e-9)
                    print(f"Processed: {total} | Stats: {dict(stats)} | Rate: {total / elapsed:.2f} events/sec")
        finally:
            consumer.close()
            print(f"Final stats: {dict(stats)}")


if __name__ == "__main__":
    main()
