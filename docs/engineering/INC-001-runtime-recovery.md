# INC-001 — Runtime Recovery Policy Activation

## Metadata

- Organization: Clarity Structures Digital S.L.U.
- Engineering standard: CS-ENG-STD-001
- Validation date: 2026-12-08
- Environment: isolated local development
- Release authorization: blocked

## Runtime recovery configuration

| Control | Value |
| --- | ---: |
| Maximum storage attempts | 3 |
| Storage attempt deadline | 8000 ms |
| Recovery admission budget | 25000 ms |
| Minimum attempt reservation | 8000 ms |
| Initial backoff | 100 ms |
| Maximum backoff | 1000 ms |
| Kafka session timeout | 60000 ms |
| Kafka heartbeat interval | 3000 ms |
| Automatic offset commit | Disabled |
| Automatic consumer restart | Disabled |

## Runtime evidence

Commands 167 and 169 exercised the actual compiled
consumer against isolated PostgreSQL databases and
Kafka topics and consumer groups.

### RUN-001 — Transient recovery

- Synthetic SQLSTATE 40001 failures.
- Three storage attempts.
- Two retries.
- Observed retry delays: 93 ms and 106 ms.
- One persisted event and order.
- Committed offset: 1.
- Consumer remained running.

### RUN-002 — Retry exhaustion

- Three additional storage attempts.
- Two additional retries.
- Observed retry delays: 55 ms and 170 ms.
- Automatic restart disabled.
- Process exit code: 1.
- Committed offset remained 1.
- Previous database state preserved.

### RUN-003 — Controlled replay

- Same Kafka consumer group.
- Committed offset advanced to 2.
- Two persisted events and orders.
- No duplicate orders observed.
- No additional retries.
- Graceful process exit code: 0.

### RUN-004 — Ambiguous commit deadline

- TCP response delivery deliberately stalled.
- Server-side commit independently verified.
- Committed Kafka offset remained -1.
- One persisted event and order.
- One measured order write attempt.
- No storage retries.
- Configured attempt deadline: 8000 ms.
- Observed publication-to-process-exit time: 8238 ms.
- Process exit code: 1.

Observed error chain:

    KafkaJSNonRetriableError
    StorageAttemptDeadlineError
    Error

### RUN-005 — Idempotent replay

- Same Kafka consumer group.
- Existing event recognized as duplicate.
- No additional order write attempts.
- Original persisted snapshot preserved.
- Committed Kafka offset advanced to 1.
- Graceful process exit code: 0.

## Resource ownership

Experimental child processes, Kafka topics, consumer
groups, TCP proxies and PostgreSQL databases were
cleaned up successfully in the recorded experiments.

Independent Kafka inventory checks passed.

## Observability

Structured retry logs contain attempt numbers and
planned backoff durations.

Terminal error logs contain a bounded exception type
chain rather than raw SQL or exception messages.

The failed-event metric describes consumer-observed
failure, not definitive database rollback.

## Regression

- Unit tests: 69 passed.
- PostgreSQL integration tests: 13 passed.
- Distributed resilience tests: 9 passed.
- Total permanent tests: 91 passed.

RUN-001 through RUN-005 remain separate operational
experiments and are not included in the permanent count.

## Remaining limitations

- Admission budgets are not hard end-to-end deadlines.
- Publication-to-exit duration includes other overhead.
- Runtime experiments require permanent automation.
- Heartbeat calls do not prove wire-level delivery.
- Exception type logging is not a complete telemetry system.
- Malformed events still require durable quarantine.
- Infrastructure security and durability remain blockers.
- No production release or remote publication performed.
