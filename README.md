# Retail Order Flow — Kafka Demo

A small event-driven retail order processing prototype built with TypeScript,
Apache Kafka, KafkaJS, and Zod.

## What it demonstrates

- Publishing order events to a Kafka topic.
- Validating event contracts at the consumer boundary.
- Rejecting malformed or invalid events.
- In-process duplicate detection using event IDs.
- Structured JSON logs and processing counters.
- Unit tests for valid, invalid, and duplicate events.

## Architecture

`Producer -> Kafka topic -> Consumer -> Contract validation -> Processing result`

Topic: `retail.orders.v1`

## Prerequisites

- Node.js 22
- npm
- Docker Desktop with the Docker engine running

## Run locally

Install dependencies:

```bash
npm ci
```

Start Kafka:

```bash
docker compose up -d
docker compose ps
```

Build and test:

```bash
npm run build
npm test
npm run lint
npm run format:check
```

Start the consumer in terminal one:

```bash
npm start
```

Publish synthetic events from terminal two:

```bash
npm run demo
```

The demo publishes a valid event, an invalid event, and a duplicate of the
valid event. Inspect the consumer's JSON output to see the processing results.

Stop Kafka when finished:

```bash
docker compose down
```

To remove the local Kafka data volume as well, use
`docker compose down -v`. This permanently deletes the demo broker's stored data.

## Important limitations

This is an interview-sized prototype, not a production-ready order platform.

- Idempotency uses an in-memory set and does not survive restarts or coordinate
  across multiple consumer instances.
- Kafka is configured for a single local broker, not high availability.
- The demo does not implement a database, transactional outbox, dead-letter
  topic, schema registry, authentication, or TLS.
- Business processing is represented by a result and structured log, not by a
  persisted order record.
- The sample validates the event shape; it does not prove that the declared
  monetary total equals the sum of its items.

A production design would require durable idempotency, explicit delivery and
retry semantics, schema evolution, secure broker configuration, persistence,
and operational monitoring.

All order and customer identifiers in this demo are synthetic.
