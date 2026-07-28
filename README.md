# Kafka Streaming Pipeline

Kafka + Schema Registry + Avro producer/consumer, stream processor, monitoring, and ops scripts.

## Architecture

```text
Producer (Avro) -> user-events -> Consumer -> EventProcessor
                              -> Stream Processor -> user-event-counts
Schema Registry + Kafka UI
```

## Topics

| Topic | Partitions | Purpose |
|-------|------------|---------|
| user-events | 3 | Raw user events |
| user-event-counts | 3 | Aggregated counts |

## Quick start

```bash
make up
make create-topics
make produce
make lag
open http://localhost:8080  # Kafka UI
```

## License

MIT

## Live Screenshots

### Kafka UI
![Kafka UI](screenshots/kafka-ui.png)

## Live Screenshots

### Kafka UI
![Kafka UI](screenshots/kafka-ui.png)
