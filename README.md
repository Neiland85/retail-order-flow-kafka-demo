# Retail Order Flow — Kafka Demo

## Engineering showcase

**Transactional integrity, distributed fault recovery and software assurance.**

This project demonstrates an event-driven retail order processing
system using TypeScript, Apache Kafka and PostgreSQL.

### Failure recovery: RES-001

A consumer is deliberately terminated after the PostgreSQL
transaction commits but before the Kafka offset is acknowledged.

The recovered consumer receives the original event again.
Persistent deduplication prevents a second business order.

| Observed checkpoint | Result |
|---|---|
| Persisted events after consumer crash | 1 |
| Persisted orders after consumer crash | 1 |
| Committed Kafka offset before recovery | -1 |
| Replayed event offset | 0 |
| Committed Kafka offset after recovery | 1 |
| Additional business orders | 0 |

The experiment uses real Kafka and PostgreSQL services in an
isolated local laboratory with synthetic data.

### Local engineering validation

| Test suite | Validated result |
|---|---:|
| TypeScript unit tests | 85/85 |
| PostgreSQL integration tests | 20/20 |
| Distributed resilience tests | 11/11 |

Additional internal engineering validation includes:

- 51 Python security and governance tests.
- 19 denied database operations under restricted runtime privileges.
- 86 compiled files reproduced with identical content in a second build.
- A cryptographically signed local candidate and standalone verification.
- Six negative candidate verification tests.

These results were obtained across controlled local executions.
A selected subset of internal engineering controls is available
in this public repository. Private operational evidence remains undisclosed.

Remote CI execution and production authorization are not established
by these results. This project is a technical laboratory, not a
production-ready or independently certified service.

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

## Executable engineering controls

The public repository includes reference implementations for:

- Signed deployment authorization.
- Effective configuration equivalence.
- Storage identity and volume ownership verification.
- Backup integrity verification.
- Fail-closed deployment dispatch.

### Run isolated security regression tests

Using Python 3.11 or later:

    python3 -B -m unittest discover -s tests/security -v

The 51 regression tests use synthetic fixtures and mocked
external operations. Docker, live services and private
evidence are not required to run these tests.

### Scope and operational limitations

The deployment verifier is a reference implementation tied
to a specific controlled laboratory authorization model.

Operational execution requires authorized configuration,
signed evidence, a trusted fingerprint and compatible runtime
storage. Those private operational assets are not distributed.

The verifier is not a production deployment authorization
mechanism for arbitrary environments.

An inactive CI workflow example is available at
[docs/examples/engineering-ci.yml](docs/examples/engineering-ci.yml).

Remote CI execution remains unverified.
