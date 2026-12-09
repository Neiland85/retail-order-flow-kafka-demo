# INC-001 — Recovery Engineering and Runtime Hardening

## Metadata

- Validation date: 2026-12-08
- Previous checkpoint: 2240488
- Environment: Local Docker Compose
- Incident classification: Controlled fault injection
- Data classification: Synthetic

## Engineering improvements

- Storage failure classification.
- Bounded retry policy.
- Exponential backoff with full jitter.
- Heartbeat-aware retry integration.
- Independent storage and Kafka acknowledgement boundaries.
- PostgreSQL session timeout policy.
- Client-side query timeout.
- Disposal of compromised database connections.
- TCP reset and silent network fault injection.
- Deterministic transaction interruption.
- Ambiguous commit recovery.

## Observed test results

| Suite       | Passed |
| ----------- | -----: |
| Unit        |     29 |
| Integration |     11 |
| Resilience  |      6 |
| Total       |     46 |

Results collected from successive successful executions.
Consolidated validation remains required.

## Resilience matrix

| Scenario                        | Result | Observed duration |
| ------------------------------- | ------ | ----------------: |
| RES-001: Crash after commit     | PASS   |           9290 ms |
| RES-002: Network outage         | PASS   |            829 ms |
| RES-003: Crash before commit    | PASS   |           9195 ms |
| RES-004: Automatic recovery     | PASS   |           5929 ms |
| RES-005: Silent network failure | PASS   |           6221 ms |
| RES-006: Ambiguous commit       | PASS   |           6378 ms |

These are individual local experiment durations,
not production performance benchmarks or SLAs.

## RES-004 — Automatic recovery

- Handler invocations: 1
- Storage attempts: 3
- Storage retries: 2
- Heartbeat calls: 4
- Kafka commit calls: 1
- Persisted orders: 1
- Duplicate business orders: 0

The same consumer recovered without restarting.
Connectivity restoration was controlled by the test.

## PostgreSQL runtime timeouts

| Control              | Configured | Observed |
| -------------------- | ---------: | -------: |
| Lock timeout         |    1000 ms |  1011 ms |
| Statement timeout    |    3000 ms |  3001 ms |
| Transaction timeout  |    5000 ms |  5002 ms |
| Client query timeout |    6000 ms |  6004 ms |

## RES-006 — Ambiguous transaction commit

The transaction reached a deferred SQL trigger during COMMIT.

TCP communication was suspended before releasing
the transaction barrier.

An independent PostgreSQL connection verified:

- Persisted events: 1
- Persisted orders: 1
- Original client operation still pending.

The original client subsequently received a query read timeout.

The affected connection was discarded.

- Original backend PID: 8074
- Replacement backend PID: 8084
- Retry result: duplicate
- Final persisted events: 1
- Final persisted orders: 1
- Original state preserved: true

The persisted payload, identifiers, amount and timestamps
remained unchanged after retry.

## Guarantee boundaries

- Kafka delivery remains at-least-once.
- Tested PostgreSQL business effects are idempotent.
- No universal exactly-once guarantee is claimed.
- RES-005 and RES-006 exercise the persistence layer directly.
- RES-006 uses an explicit retry, not automatic Kafka recovery.
- External payment effects remain outside the scope.
- Retry policy is not yet enabled in the main consumer.
- Heartbeat checkpoints do not guarantee continuous heartbeats.
- Query timeouts do not constitute an absolute event deadline.
- Long-duration outage recovery remains unverified.
- Persistent quarantine and dead-letter handling remain pending.
- Production load testing and infrastructure HA remain pending.

## Next engineering targets

- Consumer lifecycle and runtime crash handling.
- End-to-end processing deadline.
- Production retry policy activation.
- Persistent outage and retry exhaustion.
- Persistent quarantine and dead-letter handling.
- Operational telemetry.
- Infrastructure durability.
- Automated CI quality gates.

## Consolidated validation

Validation completed on 2026-12-08 at 18:36 CET.

| Quality gate                | Result     |
| --------------------------- | ---------- |
| TypeScript strict           | PASS       |
| Build                       | PASS       |
| ESLint                      | PASS       |
| Unit testing                | 29/29 PASS |
| Integration testing         | 11/11 PASS |
| Resilience testing          | 6/6 PASS   |
| Total automated tests       | 46/46 PASS |
| Git diff validation         | PASS       |
| Kafka container health      | Healthy    |
| PostgreSQL container health | Healthy    |

## Resilience reproducibility

| Scenario | Initial run | Consolidated run |
| -------- | ----------: | ---------------: |
| RES-001  |     9290 ms |          9146 ms |
| RES-002  |      829 ms |           840 ms |
| RES-003  |     9195 ms |          9120 ms |
| RES-004  |     5929 ms |          5882 ms |
| RES-005  |     6221 ms |          6260 ms |
| RES-006  |     6378 ms |          6252 ms |

All six resilience scenarios passed during the same
consolidated quality gate execution.

RES-006 again confirmed durable business state preservation
after an ambiguous transaction commit.

No production SLA or statistical reliability claim is made.
