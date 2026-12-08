# Retail Order Flow — Kafka Demo

A small event-driven retail order processing prototype built with TypeScript,
Apache Kafka, KafkaJS, and Zod.

## What it demonstrates

- Publishing order events to a Kafka topic.
- Validating event contracts at the consumer boundary.
- Rejecting malformed or invalid events.
- Durable duplicate detection keyed by topic and event ID in a local SQLite database.
- Structured JSON logs and processing counters.
- Unit tests for valid, invalid, and duplicate events.

## Architecture

`Producer -> Kafka topic -> Consumer -> Contract validation -> Processing result`

Topic: `retail.orders.v1`

## Prerequisites

- Node.js 22.13 or later in the 22.x series (tested with 22.23.3)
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

- The durable effect is one accepted event row per (topic, event ID) in a single SQLite file. Multiple hosts with separate files do not coordinate. External effects such as charges or stock reservations are outside this guarantee.
- The demo uses a single local broker. Monetary reconciliation, retries to external services and high availability are outside its scope.

## Recovery drill: write succeeded, consumer died before offset acknowledgement

The previous processor kept seen IDs in memory. A fresh processor accepted the same event again. The consumer now stores the validated payload in SQLite using one atomic insert with a unique key. Matching replays are duplicates. A conflicting payload is rejected and the original row stays intact. A storage error propagates so processing can be retried. Counters remain per process.

The default database is `retail-orders.sqlite` in the working directory. Set `ORDER_DB_PATH` to choose another file. Reuse the same database after restarting. Each topic has its own ID namespace.

Run `npm test` for the processor and SQLite recovery tests. To exercise Kafka locally:

```bash
docker compose up -d --wait kafka
npm run test:recovery:kafka
```

The drill creates a temporary topic and database, publishes one order, then terminates a worker after its SQLite write and before it commits the Kafka offset. A second process joins the same group, receives offset 0 again and acknowledges it. Assertions check the committed offset is 1 and exactly one original payload exists. For determinism, the test workers commit offsets explicitly; the regular consumer uses KafkaJS automatic commits. This is a simulated failure using synthetic data.

All order and customer identifiers in this demo are synthetic.

## Validación local con Apache Kafka

El 8 de diciembre de 2026 se verificó el flujo productor → Kafka → consumidor con TypeScript, KafkaJS y un broker local en Docker Compose. La compilación, el chequeo de tipos y las 5 pruebas de Vitest pasaron correctamente.

| Partición | Offset | Evento publicado   | Resultado del consumidor                                        |
| --------: | -----: | ------------------ | --------------------------------------------------------------- |
|         0 |      0 | `evt-demo-001`     | Pedido `ord-demo-001` procesado.                                |
|         0 |      1 | `evt-demo-invalid` | Pedido rechazado porque `data.items` estaba vacío.              |
|         0 |      2 | `evt-demo-001`     | Duplicado detectado. El contador de procesados se mantuvo en 1. |

Métricas finales: `received=3`, `processed=1`, `rejected=1`, `duplicates=1`.

La deduplicación se verificó dentro de una misma ejecución del consumidor. Su comportamiento tras un reinicio queda pendiente de prueba.
