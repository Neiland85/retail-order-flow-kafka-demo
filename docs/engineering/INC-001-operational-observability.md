# INC-001 — Operational Observability and Runtime Regression

## Metadata

- Organization: Clarity Structures Digital S.L.U.
- Engineering standard: CS-ENG-STD-001
- Validation date: 2026-12-08
- Environment: isolated local development
- Production release authorization: blocked

## Objective

Distinguish business persistence outcomes from Kafka
acknowledgement outcomes without treating an unconfirmed
operation as a definitively rolled-back transaction.

## Implemented instrumentation

Delivery-level metrics distinguish:

- Received, completed and in-flight deliveries.
- Processed orders and verified duplicates.
- Confirmed quarantine and quarantine duplicates.
- Unconfirmed persistence.
- Acknowledgement not attempted.
- Unconfirmed acknowledgement.
- Confirmed acknowledgement.
- Failures after persistence but before acknowledgement.
- Terminal failures and storage deadline failures.
- Planned storage retries.
- Total and maximum handler duration.

Metrics are cumulative within each consumer process.

## Conservation invariants

    received = completed + inFlight

    completed = processed + duplicate
              + quarantined + quarantineDuplicate
              + persistenceUnconfirmed

    completed = ackConfirmed + ackUnconfirmed
              + ackNotAttempted

These invariants describe observed deliveries rather
than globally unique events or infrastructure-wide
delivery guarantees.

## Unit evidence

OBS-001 through OBS-007 verified outcome classification,
failure boundaries, in-flight accounting, snapshot
isolation and conservation invariants.

## Runtime evidence

OBS-RUNTIME-001 through OBS-RUNTIME-004 verified
telemetry against the actual quarantine-enabled consumer.

OBS-RUNTIME-005 through OBS-RUNTIME-008 verified
retry exhaustion, controlled recovery, ambiguous
commit deadlines and idempotent replay.

RUN-001 through RUN-005 are now incorporated into
a permanent sequential resilience test.

This supersedes the earlier limitation stating that
the RUN scenarios were only operational experiments.

## Observed ambiguous commit experiment

Command 178 recorded:

- Configured storage attempt deadline: 8000 ms.
- Observed handler duration: 8006.256582 ms.
- Publication-to-process-exit duration: 8084 ms.
- Measured order write attempts: 1.
- Additional storage retries: 0.
- Committed Kafka offset before replay: 2.
- Persisted orders before replay: 3.
- Persistence outcome: unconfirmed by consumer.
- Process exit code: 1.

After controlled replay:

- Existing order recognized as duplicate.
- Additional order writes: 0.
- Original database snapshot preserved.
- Committed Kafka offset: 3.
- Process exit code: 0.

The handler duration and storage attempt deadline
measure different scopes.

The observed values do not establish a production
latency guarantee, percentile or throughput benchmark.

## Permanent regression

| Suite | Passed |
| --- | ---: |
| Unit | 84 |
| PostgreSQL integration | 19 |
| Distributed resilience | 11 |
| Total | 114 |

Independent inventories verified preservation of
pre-existing Kafka resources and absence of matching
experimental PostgreSQL databases and schemas.

## Remaining limitations

- Metrics reset when the consumer process restarts.
- No persistent telemetry backend is configured.
- No OpenTelemetry or Prometheus exporter is configured.
- Forced process termination can prevent final reporting.
- Planned retries are not completed retry attempts.
- No wire-level heartbeat guarantee is established.
- No infrastructure-wide exactly-once guarantee.
- Quarantine retention and access policies remain pending.
- Container security and durability require further review.
- CI/CD and remote release gates remain incomplete.

## Disposition

The implemented recovery and quarantine behavior is
validated under the documented local test conditions.

Functional development is considered sufficient for
the current engineering case study.

Further changes should focus on material defects,
security, reproducibility and release preparation.

No production release or remote publication performed.
