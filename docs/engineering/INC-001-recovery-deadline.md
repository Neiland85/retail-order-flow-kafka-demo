# INC-001 — Bounded Storage Recovery and Connection Deadlines

## Document metadata

- Organization: Clarity Structures Digital S.L.U.
- Incident reference: INC-001
- Validation date: 2026-12-08
- Engineering standard: CS-ENG-STD-001
- Environment: controlled local development
- Data classification: synthetic test data
- Release authorization: blocked

## Engineering objective

Prevent uncontrolled storage retries and bound the admission of
additional attempts without abandoning active database operations.

Preserve transactional consistency when the database confirms a
transaction but the client cannot determine its outcome.

## Implemented controls

### Monotonic recovery budget

- Uses a monotonic clock.
- Accounts for elapsed operation and retry callback time.
- Reserves time before admitting another attempt.
- Rechecks available time before and after retry delays.
- Rejects invalid budget configuration and jitter values.
- Preserves the original error cause.
- Does not cancel an active operation.

### Owned connection deadline

- Explicit ownership of acquired database connections.
- Single release invocation per acquired connection.
- Connection disposal when the attempt deadline expires.
- SQL admission checkpoints within the transactional repository.
- Acquisition time included in elapsed attempt time.
- Original operation settlement awaited.
- Connection disposal failures retained.

### Transactional recovery

- Transactional inbox and order write remain atomic.
- Persistent event identity and deduplication are preserved.
- Expired connections are discarded.
- Deadline errors are not classified as transient.
- Controlled replay preserves previously committed business state.
- Repository deadline configuration remains optional.

## Verified experimental observations

### DDL-001 and DDL-002

Command 149 independently observed:

- Local query rejection: 2 ms.
- Original backend disappearance observed: 3008 ms.
- Original backend PID: 22309.
- Replacement backend PID: 22311.
- Remaining experimental sessions: 0.

Local connection termination and server-side termination are
distinct events.

The observed backend lifetime is compatible with the configured
statement timeout but does not independently establish causation.

### DDL-011 and DDL-012

Command 152 observed:

- Configured attempt deadline: 800 ms.
- Local rejection: 801 ms and 802 ms.
- Application write attempts: 1.
- Database write attempts: 1.
- Persisted events after interrupted transaction: 0.
- Persisted orders after interrupted transaction: 0.
- Persisted events after controlled recovery: 1.
- Persisted orders after controlled recovery: 1.
- Persistent deduplication: verified.

### RES-006 and RES-007

Command 155 observed a committed transaction whose response
was deliberately withheld from the client.

Full resilience regression observations:

| Measurement | RES-006 | RES-007 |
| --- | ---: | ---: |
| Observed rejection time | 6016 ms | 4001 ms |
| Storage attempts before replay | 1 | 1 |
| Connections remaining in affected pool | 0 | 0 |
| Persisted events | 1 | 1 |
| Persisted orders | 1 | 1 |

The difference in observed local rejection time was 2015 ms,
approximately 33.49 percent for these two controlled executions.

This comparison does not establish a general performance,
throughput or latency improvement.

RES-007 was also executed independently and produced a local
rejection time of 4001 ms.

The server-side commit was verified while the client remained
unaware of its successful completion.

The subsequent controlled replay returned duplicate.
The original persisted business state remained unchanged.

## Functional regression

The checkpoint requires all permanent test suites to pass
against the same validated functional artifacts.

| Suite | Passed |
| --- | ---: |
| Unit | 61 |
| PostgreSQL integration | 13 |
| Distributed resilience | 7 |
| Total | 81 |

The suite count excludes independent manual experiments.

## Explicit limitations

- No absolute end-to-end operation deadline is established.
- An acquisition that never settles is not forcibly interrupted.
- An operation that never settles can delay completion.
- JavaScript timer execution remains subject to event-loop delays.
- Connection disposal does not prove immediate backend termination.
- A deadline error does not prove that a transaction rolled back.
- Late successful results may require controlled replay.
- RES-007 does not directly validate Kafka offset acknowledgement.
- Consumer session timeout is not an application deadline.
- The main consumer has not enabled the new attempt deadline.
- Automatic storage recovery is not enabled in the main consumer.
- KafkaJS partitioner warning remains unresolved.
- No production load or latency guarantee is established.
- No universal exactly-once delivery guarantee is established.
- Container security release blockers remain open.

## Next engineering phase

1. Define explicit consumer recovery configuration.
2. Connect the attempt deadline and monotonic retry budget.
3. Validate temporary storage outage recovery.
4. Validate retry exhaustion during persistent storage failure.
5. Verify Kafka offsets under application deadline expiration.
6. Verify controlled replay of ambiguous commits.
7. Establish shutdown escalation and operational observability.
8. Preserve release blocking until security gates are satisfied.
