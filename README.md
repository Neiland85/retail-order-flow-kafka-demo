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

Start Kafka and create the topic before starting the consumer:

```bash
docker compose up -d
docker compose ps
npm run topic:create
```

The topic setup command waits for the broker and creates the topic if it does
not exist. It does not change the partition count of an existing topic.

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

## Validación local con Apache Kafka

El 8 de diciembre de 2026 se verificó el flujo productor → Kafka → consumidor con TypeScript, KafkaJS y un broker local en Docker Compose. La compilación, el chequeo de tipos y las 5 pruebas de Vitest pasaron correctamente.

| Partición | Offset | Evento publicado | Resultado del consumidor |
|---:|---:|---|---|
| 0 | 0 | `evt-demo-001` | Pedido `ord-demo-001` procesado. |
| 0 | 1 | `evt-demo-invalid` | Pedido rechazado porque `data.items` estaba vacío. |
| 0 | 2 | `evt-demo-001` | Duplicado detectado. El contador de procesados se mantuvo en 1. |

Métricas finales: `received=3`, `processed=1`, `rejected=1`, `duplicates=1`.

La deduplicación se verificó dentro de una misma ejecución del consumidor. Su comportamiento tras un reinicio queda pendiente de prueba.

## Engineering and reliability scope

This repository is a local event-driven engineering laboratory
demonstrating durable order processing with Kafka and PostgreSQL.

The implementation includes:

- Transactional inbox and idempotent order processing.
- Durable event quarantine and payload verification.
- Bounded retries and connection deadlines.
- Consumer lifecycle management and automatic recovery.
- Operational delivery metrics.
- Database access and payload integrity policies.
- Integration and failure-oriented resilience test suites.
- Software bill of materials and dependency verification.

### Environment and security boundaries

The supplied Compose configuration is a reference development
environment, not a production-approved deployment configuration.

Use synthetic data and isolated local infrastructure.
Review dependency and container security advisories before use.

Internal deployment configurations, security evidence, private
risk approvals and recovery artifacts are intentionally excluded.

No production certification or availability guarantee is implied.
