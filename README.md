# Retail Order Flow — Kafka Demo

**Engineering showcase: transactional integrity, distributed fault recovery and software assurance.**

A public, isolated engineering laboratory using TypeScript, Apache Kafka and PostgreSQL. It demonstrates how a business operation can remain consistent when message delivery or infrastructure fails. It is not a production-ready order platform or an independently certified service.

## Highlight: RES-001 — recovery after commit, before acknowledgement

A consumer is deliberately terminated after PostgreSQL commits the event and order, but before Kafka acknowledges the offset. A second consumer receives the same event. Persistent deduplication prevents a second order.

| Observed checkpoint | Result |
| --- | ---: |
| Persisted events after crash | 1 |
| Persisted orders after crash | 1 |
| Committed Kafka offset before recovery | -1 |
| Replayed event offset | 0 |
| Committed Kafka offset after recovery | 1 |
| Additional business orders | 0 |

The experiment uses real Kafka and PostgreSQL services in an isolated local laboratory with synthetic data. See the [executable test](test/resilience/kafka-crash-recovery.test.ts) and [historical validation report](docs/INC-001-validation.md).

## Architecture

```mermaid
flowchart LR
    P[Producer] --> K[Kafka topic]
    K --> C[Consumer and contract validation]
    C --> T[PostgreSQL transactional inbox and order]
    C --> Q[Durable quarantine]
    T --> A[Offset acknowledgement]
    Q --> A
    C --> M[Delivery metrics]
```

Delivery is at-least-once. Persistent idempotency protects the tested database business effect; no universal exactly-once or external payment guarantee is claimed.

## Engineering capabilities

| Capability | Public implementation or evidence |
| --- | --- |
| Event contracts and processing | [Domain](src/domain/order-event.ts), [processor](src/application/order-processor.ts) |
| Transactional persistence and payload verification | [PostgreSQL repository](src/infrastructure/postgres-order-repository.ts), [migrations](migrations/) |
| Durable quarantine | [Quarantine design](docs/engineering/INC-001-durable-quarantine.md) |
| Bounded retries and connection deadlines | [Retry implementation](src/infrastructure/storage-retry.ts), [recovery deadlines](docs/engineering/INC-001-recovery-deadline.md) |
| Consumer lifecycle and recovery | [Lifecycle](docs/engineering/INC-001-consumer-lifecycle.md), [runtime recovery](docs/engineering/INC-001-runtime-recovery.md) |
| Operational metrics | [Observability](docs/engineering/INC-001-operational-observability.md) |
| Topic ownership and storage | [Topic provisioning](docs/engineering/INC-002-kafka-topic-provisioning.md), [persistent storage](docs/engineering/INF-001-kafka-persistent-storage.md) |
| Restricted database privileges | [Runtime policy](scripts/postgres-runtime-policy.sql), [payload policy](scripts/postgres-payload-policy.sql) |
| Dependency assurance | [SBOMs](docs/security/sbom/), [verification script](scripts/security/verify-production-sbom.mjs) |
| Signed deployment and storage controls | [Reference controls](scripts/security/), [security regression tests](tests/security/) |
| Engineering CI | [Workflow](.github/workflows/engineering-ci.yml), [execution history](https://github.com/Neiland85/retail-order-flow-kafka-demo/actions) |

## Recorded local engineering validation

| Test suite | Previously validated result |
| --- | ---: |
| TypeScript unit tests | 85/85 |
| PostgreSQL integration tests | 20/20 |
| Distributed resilience tests | 11/11 |
| Python security and governance tests | 51/51 |
| Total accumulated | 167/167 |

Additional internal validation documented in the previous public showcase includes 19 denied database operations under restricted runtime privileges, 86 compiled files reproduced with identical content, a cryptographically signed local candidate with standalone verification, and six negative candidate verification tests.

These are results from successive controlled local executions, not a new CI run against this documentation revision. Private operational evidence is intentionally excluded. Remote CI validation and production authorization are not established by these results.

## Engineering governance and research

The laboratory is guided by documented engineering
principles and a structured research methodology.

- [Clarity Engineering Standard](docs/engineering/ENGINEERING-STANDARD.md)
- [EAGLE - Engineering Anticipation & Guided Learning](docs/engineering/EAGLE.md)

These documents describe engineering objectives,
research methods and their relationship to validated
laboratory mechanisms.

## Executable engineering showcase

Run the public engineering validation suites using:

    npm run showcase

### Requirements

- Node.js 22 and npm.
- Git and Bash.
- Docker Engine and Docker Compose.
- Docker Compose support for the !reset YAML tag.
- Network access for package installation.

Required local images:

    docker pull apache/kafka:4.1.0
    docker pull postgres:17
    docker pull node:22.23.3-bookworm
    docker pull python:3.11.14-slim-bookworm

The showcase accepts a clean committed source revision
and uses a clean Git archive.

It creates temporary Docker infrastructure without
publishing host ports or reusing existing external volumes.

The validation includes:

- TypeScript typecheck and static analysis.
- Unit regression and compilation.
- PostgreSQL integration.
- Distributed Kafka resilience.
- Python security regression and Ruff.
- Source integrity and temporary resource cleanup.

See the [engineering validation record](docs/validation/2026-12-16.md)
for recorded results and validation boundaries.

## Reproduce and inspect

Prerequisites: Node.js 22.x, npm and Python 3.11 or later. Infrastructure-backed testing additionally requires Docker Compose.

```bash
npm ci
npm run typecheck
npm run lint
npm test
npm run build
python3 -B -m unittest discover -s tests/security -v
```

The Python tests use synthetic fixtures and mocked external operations. For PostgreSQL integration and distributed resilience, use isolated local services and a dedicated database named `retail_orders_test`, following the [public review runbook](docs/public-review-runbook.md).

```bash
npm run test:integration
npm run test:resilience
```

Do not point these tests at shared or production infrastructure. The Compose reference alone does not provision the restricted application runtime role or all database migrations. Fully automated fresh-clone application startup remains pending.

## Boundaries and historical evolution

- The original in-memory and intermediate SQLite implementations are historical stages, replaced by the current PostgreSQL design.
- The broker and database are single local instances; high availability and production SLAs are not established.
- External financial and inventory side effects are outside the tested idempotency boundary.
- The deployment verifier is a reference implementation tied to a controlled laboratory authorization model. Private signing material, operational configurations and recovery artifacts are excluded.
- All business data is synthetic. No production authorization or independent certification is implied.

## Further reading

- [Public review runbook](docs/public-review-runbook.md)
- [Incident validation](docs/INC-001-validation.md)
- [Recovery hardening](docs/INC-001-recovery-hardening.md)
- [Engineering notes](docs/engineering/)
- [Security tests](tests/security/)
