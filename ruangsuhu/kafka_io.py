"""One local Kafka topic; create idempotently at startup."""
import os
import logging
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

log = logging.getLogger(__name__)
def bootstrap():
    return os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
def topic():
    return os.environ.get("KAFKA_TOPIC", "sensor-readings")
def ensure_topic():
    client = AdminClient({"bootstrap.servers":bootstrap(),"socket.timeout.ms":10000})
    metadata = client.list_topics(timeout=15)
    if topic() in metadata.topics and metadata.topics[topic()].error is None:
        return
    future = client.create_topics([NewTopic(topic(),num_partitions=1,replication_factor=1)], operation_timeout=15)[topic()]
    try:
        future.result(timeout=20)
    except KafkaException as exc:
        # Concurrency: both stream and simulator can attempt startup creation.
        from confluent_kafka import KafkaError
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise

def producer():
    return Producer({"bootstrap.servers":bootstrap(),"enable.idempotence":True,
                     "message.timeout.ms":15000})
