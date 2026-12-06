# Event-Driven Distributed Order Platform

[![CI](https://github.com/AloneRider-pixel/event-driven-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/AloneRider-pixel/event-driven-platform/actions/workflows/ci.yml)
[![CodeQL](https://github.com/AloneRider-pixel/event-driven-platform/actions/workflows/codeql.yml/badge.svg)](https://github.com/AloneRider-pixel/event-driven-platform/actions/workflows/codeql.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Distributed order-processing reference system demonstrating Kafka messaging, microservice boundaries, an outbox for order events, basic idempotency checks, dead-letter handling, inventory release on order cancellation, and operational visibility. Kafka publishing retries up to three times and the outbox republishes unpublished rows. Refunds, payment-failure compensation and payment or workflow retries are not implemented; payment outcomes are simulated. AI-assisted reference build: Docker Compose and Kafka are used in this project (project-level use, not production or professional experience).

## Why it matters

Distributed transactions fail at boundaries: a database commit can succeed while a broker is unavailable, or a consumer can crash after handling an event but before acknowledging it. This repository makes those failure modes explicit and testable.

## System flow

```mermaid
graph TB
    CLIENT[Client] --> GW[API Gateway]
    GW --> ORDER[Order Service]
    ORDER --> KAFKA[(Kafka)]
    KAFKA --> PAY[Payment]
    KAFKA --> INV[Inventory]
    KAFKA --> NOTIF[Notification]
    PAY --> PG[(PostgreSQL)]
    INV --> PG
    ORDER --> PG
    GW --> REDIS[(Redis)]
    KAFKA -.-> DLQ[Dead-letter queues]
```

## Engineering capabilities

- API gateway authentication and rate limiting.
- Independent order, payment, inventory, and notification services.
- Shared versioned event contracts.
- At-least-once delivery with consumer idempotency.
- Transactional outbox for database/event durability.
- Inventory release when an order is cancelled. Refunds, payment-failure compensation and payment or workflow retries are not implemented yet.
- Dead-letter and replay-oriented failure handling.
- Health/readiness checks, correlation IDs, structured logs, and metrics.

## Event contracts

| Topic | Producer | Consumers |
|---|---|---|
| `order.created` | Order | Payment, Inventory, Notification |
| `order.cancelled` | Order | Payment, Inventory, Notification |
| `payment.completed` | Payment | Order, Notification |
| `payment.failed` | Payment | Order, Notification |
| `inventory.reserved` | Inventory | Order, Notification |
| `inventory.insufficient` | Inventory | Order, Notification |
| `*.dlq` | Services | Investigation / replay |

## Stack

| Layer | Technology |
|---|---|
| Services | Python 3.11, FastAPI, SQLAlchemy |
| Messaging | Apache Kafka, aiokafka |
| Data | PostgreSQL 16, Redis 7 |
| Auth | JWT, bcrypt |
| Tests | Pytest, HTTPX |
| Delivery | Docker Compose, GitHub Actions |

## Repository map

```text
shared/
api-gateway/
order-service/
payment-service/
inventory-service/
notification-service/
scripts/
docs/
.github/workflows/
```

## Quick start

```bash
git clone https://github.com/AloneRider-pixel/event-driven-platform.git
cd event-driven-platform
cp .env.example .env
docker compose up -d
```

## Verification

```bash
pytest shared/tests/ -v
pytest order-service/tests/ -v
pytest inventory-service/tests/ -v
```

CI additionally validates the service matrix, event contracts, container builds, CodeQL, dependency review, and Scorecard.

## Reliability contract

Assume at-least-once event delivery. Order mutations and their outbound events are committed together through the transactional outbox. A publisher drains durable outbox rows to Kafka, so a broker outage does not lose an event after the database transaction succeeds. Consumers remain idempotent because a crash after publication but before acknowledgement can legitimately produce a duplicate.

## Security

Keep authentication keys, database credentials, and provider credentials out of source control. Treat event payloads as untrusted input and preserve authorization at service boundaries.

## Evidence policy

Load-test and reliability claims should identify workload, duration, environment, tooling, sample count, and producing commit. Synthetic scenarios are validation fixtures.

## Documentation

- [Architecture](docs/architecture.md)
- [Verification](docs/verification.md)
- [Evidence policy](docs/evidence-policy.md)

## Contribution standard

When changing a service contract, update the producer, consumer, fixtures, and contract validation together. New retry or compensation behavior should include an explicit failure-path test.

## Roadmap

Outbox replay tooling, schema-registry integration, Kafka lag dashboards, distributed tracing, and Kubernetes deployment examples.

## License

MIT
