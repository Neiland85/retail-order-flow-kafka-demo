# INC-001 — Durable Event Processing and Consumer Recovery

## Assessment metadata

- Validation date: 2026-12-08
- Incident classification: Controlled simulated failure
- Data classification: Synthetic
- Baseline commit: 2a52af0
- Previous SQLite implementation: d20fa47

## Environment

- Node.js: 22.23.3
- Apache Kafka: 4.1.0
- PostgreSQL: 17.12
- KafkaJS: 2.2.4
- Vitest: 5.0.5
- Infrastructure: Docker Compose

## Root cause

The original consumer relied on an in-memory Set to detect
duplicate events. This state was lost when the process restarted.

A failure after a successful business write but before Kafka
offset acknowledgement can therefore result in duplicate effects
when durable idempotency is absent.

## Architectural remediation

- Persistent idempotency using PostgreSQL.
- Transactional Inbox pattern.
- Atomic persistence of event identity and business order.
- Unique database constraints.
- Semantic JSONB payload comparison.
- Explicit event identity conflict detection.
- Repository dependency inversion.
- Manual Kafka offset acknowledgement.
- BigInt offset arithmetic.
- Independent integration test schemas.
- Controlled process termination using SIGKILL.

## Observed validation results

| Suite                  | Passed | Failed |
| ---------------------- | -----: | -----: |
| Unit                   |     14 |      0 |
| PostgreSQL integration |      7 |      0 |
| Kafka crash recovery   |      1 |      0 |
| Total                  |     22 |      0 |

Results were collected from successive successful executions.

## Concurrent delivery experiment

- Submitted operations: 20
- Independent connection pools: 2
- Successful new event processing: 1
- Duplicate deliveries: 19
- Persisted event records: 1
- Persisted business orders: 1

## Atomicity experiment

A PostgreSQL trigger deliberately rejected the business order
insert after the transactional inbox insert.

Observed state after failure:

- Persisted events: 0
- Persisted orders: 0

Observed state after removing the trigger and retrying:

- Persisted events: 1
- Persisted orders: 1

## RES-001 — Consumer crash recovery

The first consumer was terminated with SIGKILL after the
PostgreSQL commit and before Kafka offset acknowledgement.

Observed state after termination:

- Committed Kafka offset: -1
- Persisted events: 1
- Persisted orders: 1

A second independent process joined the same consumer group.

Observed recovery:

- Redelivered offset: 0
- Processing result: duplicate
- Final committed offset: 1
- Persisted events: 1
- Persisted orders: 1
- Duplicate business orders: 0

Measured scenario duration: 9290 ms.
Second consumer group join duration: 7625 ms.

These measurements describe one observed local experiment,
not a production recovery SLA.

## Guarantee boundaries

- Kafka delivery remains at-least-once.
- Idempotency applies to the tested PostgreSQL business effect.
- No universal exactly-once guarantee is claimed.
- External payment and inventory effects are outside the scope.
- Event identity is global within this processing service.
- Consumer crash recovery uses a shared production message handler
  inside independent test worker processes.
- The broker and database run as single local instances.
- Invalid messages are currently acknowledged after rejection.
- Identity conflicts propagate without acknowledgement.
- Persistent quarantine and dead-letter handling are pending.
- Database outage recovery remains unverified.
- Broker replacement durability remains unverified.

## Next validation targets

- Database unavailability during event processing.
- Recovery before SQL commit.
- Retry classification and bounded backoff.
- Persistent quarantine and dead-letter handling.
- Operational telemetry.
- Broker storage configuration verification.

## Reproducibility confirmation

A second independent crash recovery experiment was executed
on 2026-12-08 at 17:56 CET as part of the consolidated
quality gate execution.

| Metric                      | First run | Second run |
| --------------------------- | --------: | ---------: |
| Scenario duration (ms)      |      9290 |       8920 |
| Recovery consumer join (ms) |      7625 |       7660 |
| Persisted events            |         1 |          1 |
| Persisted orders            |         1 |          1 |
| Duplicate business orders   |         0 |          0 |
| Replayed offset             |         0 |          0 |
| Final committed offset      |         1 |          1 |

Both experiments used independent temporary Kafka resources.

Consolidated quality gates:

- TypeScript: PASS
- Build: PASS
- ESLint: PASS
- Unit tests: 14/14 PASS
- PostgreSQL integration tests: 7/7 PASS
- Kafka resilience tests: 1/1 PASS
- Git diff validation: PASS

The two successful experiments demonstrate reproducibility
under the tested local conditions, not statistical reliability
or a production recovery SLA.
