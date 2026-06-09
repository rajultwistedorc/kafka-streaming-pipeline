import json
import os
import time
import uuid
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = os.getenv("KAFKA_TOPIC", "user-events")

schema_str = Path(__file__).parent.joinpath("schemas/event.avsc").read_text()


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Produced to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")


def main():
    registry = SchemaRegistryClient({"url": REGISTRY})
    serializer = AvroSerializer(registry, schema_str)

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "retries": 3,
        "linger.ms": 10,
    })

    for i in range(int(os.getenv("EVENT_COUNT", "10"))):
        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": f"user-{i % 5}",
            "event_type": "page_view" if i % 2 == 0 else "purchase",
            "timestamp": int(time.time() * 1000),
            "payload": {"page": "/home", "session": str(uuid.uuid4())},
        }
        value = serializer(event, SerializationContext(TOPIC, MessageField.VALUE))
        producer.produce(TOPIC, value=value, key=event["user_id"].encode(), callback=delivery_report)
        producer.poll(0)
        time.sleep(0.2)

    producer.flush()
    print("Producer finished")


if __name__ == "__main__":
    main()
