"""Kafka Streams-style aggregation using confluent-kafka consumer/producer."""
import os
from collections import defaultdict

from confluent_kafka import Consumer, Producer, KafkaError

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "user-events")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "user-event-counts")
GROUP = os.getenv("STREAM_GROUP", "stream-processor")


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    consumer.subscribe([INPUT_TOPIC])

    counts = defaultdict(int)
    print(f"Stream processor: {INPUT_TOPIC} -> {OUTPUT_TOPIC}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                if msg and msg.error().code() != KafkaError._PARTITION_EOF:
                    print(msg.error())
                continue
            # Simplified: count raw messages per key
            key = msg.key().decode() if msg.key() else "unknown"
            counts[key] += 1
            out = f"{key}:{counts[key]}".encode()
            producer.produce(OUTPUT_TOPIC, key=key.encode(), value=out)
            producer.poll(0)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        producer.flush()


if __name__ == "__main__":
    main()
