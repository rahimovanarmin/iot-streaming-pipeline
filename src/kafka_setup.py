import os

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "sensor-events"


def create_topic():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    result = admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)])
    try:
        result[TOPIC].result(timeout=30)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    metadata = admin.list_topics(TOPIC, timeout=15).topics[TOPIC]
    if metadata.error or len(metadata.partitions) != 3:
        raise RuntimeError("Expected sensor-events with exactly three partitions")
