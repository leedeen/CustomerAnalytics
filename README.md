# CustomerAnalytics

A scalable pipeline for collecting and storing website click-stream data. The system ingests batched events from a frontend, routes them through a microservice and message queue, and writes them durably to a database.

## Architecture

```
Frontend  →  Microservice (HTTP/REST)  →  Message Queue  →  Worker  →  Database
```

### Frontend → Microservice

The frontend batches click events (e.g., every 5 seconds) and sends them via a single `POST` request to the microservice's REST API.

HTTP/REST is chosen over WebSockets because periodic batch uploads don't require a persistent connection per user — making the service cheaper to run and easier to scale horizontally.

The microservice validates the incoming payload (schema check, JSON parsing) and immediately hands it off to the message queue.

### Microservice → Database

The microservice publishes each validated batch to a message queue (e.g., Apache Kafka). A separate background worker consumes from the queue at a controlled pace and writes records to the database.

This decoupling prevents traffic spikes from overwhelming the database. If the site experiences a sudden surge, the queue absorbs the burst while the worker drains it steadily — the API stays responsive and the database stays healthy.

## Tech Stack

| Layer | Technology |
|---|---|
| Transport | HTTP/REST |
| Message Queue | Apache Kafka (or compatible) |
| Worker | Background consumer service |
| Storage | Database (TBD) |

## Documentation

Architecture and design live in [`docs/`](docs/). Start with [`docs/README.md`](docs/README.md) for the reading order. Highlights:

- [System Design](docs/system-design.md) — components, data flow, and key decisions
- [Non-Functional Requirements](docs/non-functional-requirements.md) — scale, latency, and durability targets
- [Data Model](docs/data-model.md) and [API Contract](docs/api-contract.md)
- [Architecture Decision Records](docs/adr/) — the "why" behind each major choice

Task planning and the issue backlog live in [`TRACKER.md`](TRACKER.md).

## Getting Started

> Setup instructions will be added as services are implemented.

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/my-change`)
3. Commit your changes
4. Open a pull request
