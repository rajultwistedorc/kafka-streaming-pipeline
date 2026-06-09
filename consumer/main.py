import os
import signal
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

from processors.event_processor import EventProcessor

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = os.getenv("KAFKA_TOPIC", "user-events")
GROUP = os.getenv("GROUP_ID", "event-consumer-group")

running = True


def shutdown(*_):
    global running
    running = False


def main():
    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    schema_str = Path(__file__).parent.joinpath("schemas/event.avsc").read_text()
    registry = SchemaRegistryClient({"url": REGISTRY})
    deserializer = AvroDeserializer(registry, schema_str)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC])
    processor = EventProcessor()

    print(f"Consumer started: group={GROUP} topic={TOPIC}")
    while running:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            print(f"Consumer error: {msg.error()}")
            continue
        try:
            event = deserializer(msg.value(), SerializationContext(TOPIC, MessageField.VALUE))
            result = processor.process(event)
            print(f"Processed: {result['event_id']} type={result['event_type']}")
        except Exception as exc:
            print(f"Processing failed: {exc}")

    consumer.close()
    print("Stats:", processor.stats())


if __name__ == "__main__":
    main()
