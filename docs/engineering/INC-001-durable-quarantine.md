# INC-001 — Durable Event Quarantine

## Metadata

- Organization: Clarity Structures Digital S.L.U.
- Engineering standard: CS-ENG-STD-001
- Validation date: 2026-12-08
- Environment: isolated local development
- Release authorization: blocked

## Problem statement

Malformed messages were previously acknowledged
without durable quarantine.

Conflicting event identities could also prevent
continued partition processing.

## Implemented controls

- PostgreSQL-backed durable quarantine.
- Original binary message value preservation.
- Strict UTF-8 decoding.
- Exact Kafka offset representation.
- Composite message identity.
- Idempotent quarantine persistence.
- Conflicting quarantine records cannot overwrite
  existing evidence.
- Eight-second owned connection deadline.
- One quarantine persistence attempt per invocation.
- Acknowledgement only after confirmed persistence.
- Missing quarantine configuration fails closed.
- Explicit event identity conflict classification.
- Infrastructure failures are not automatically
  classified as invalid business events.
- Startup checks for table access and insertion
  privileges.

## Persistent identity

The composite primary key consists of:

- Consumer group.
- Topic.
- Partition.
- Message offset.

Original message values are stored as BYTEA,
including the distinction between null and empty
binary values.

The maximum stored payload size is 1048576 bytes.

## Database integration evidence

QRT-001 through QRT-006 verified:

- Binary integrity and exact large offsets.
- Idempotent duplicate handling.
- Evidence preservation after identity conflicts.
- Twelve concurrent writes producing one record.
- Distinction between null and empty payloads.
- Rejection of oversized or invalid input.

## Acknowledgement safety

ACK-007 was replaced with a fail-closed assertion.

QAK-001 through QAK-008 cover persistence ordering,
explicit identity conflicts, infrastructure failures,
quarantine failures, duplicate handling, Kafka commit
failures, valid events and invalid UTF-8.

## Real runtime evidence

Command 174 exercised the actual compiled consumer
against real Kafka and PostgreSQL instances.

| Scenario | Committed offset | Orders | Quarantine |
| --- | ---: | ---: | ---: |
| QDL-002 | 1 | 0 | 1 |
| QDL-003 | 2 | 1 | 1 |
| QDL-004 | 3 | 1 | 2 |
| QDL-005 | 3 | 1 | 2 |
| QDL-006 recovery | 4 | 1 | 3 |
| QDL-006 replay | 4 | 1 | 3 |

QDL-001 verified startup rejection when the quarantine
migration was absent.

QDL-005 used a synthetic PostgreSQL trigger failure
with SQLSTATE 23514.

Exactly one quarantine write attempt was observed.
The consumer exited with code 1 without advancing
the committed offset.

QDL-006 verified recovery using the same group.

A controlled group offset rewind verified that
repeated delivery preserved the original persisted
snapshot without creating an additional record.

The rewind was an administrative replay, not an
injected process crash between persistence and ACK.

Observed command 174 test duration: 17808 ms.

## Permanent regression

| Suite | Passed |
| --- | ---: |
| Unit | 77 |
| PostgreSQL integration | 19 |
| Distributed resilience | 10 |
| Total | 106 |

The QDL scenarios constitute one permanent
sequential runtime test.

RUN-001 through RUN-005 from the preceding runtime
validation remain separate operational experiments.

## Operational limitations

- Quarantine stores message values but not original
  keys or headers.
- This is not a fully replayable Kafka DLQ.
- Retention, encryption and access policy are pending.
- Quarantined payloads may contain sensitive data.
- Payloads exceeding the configured limit fail closed.
- Cluster identity and topic incarnation are not
  represented in the composite key.
- Classification changes across application versions
  require a controlled replay policy.
- Startup checks do not prove all future writes succeed.
- Durability depends on PostgreSQL configuration and
  infrastructure.
- Physical interruption between quarantine persistence
  and acknowledgement has not been separately tested.
- Infrastructure security and CI/CD remain incomplete.

## Deployment status

Migration 002 was exercised only in isolated databases.

The ordinary application database has not been migrated.

The updated consumer requires the quarantine migration
before startup.

No production release or remote publication performed.
