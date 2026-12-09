# INC-001 — Consumer Lifecycle and Failure Ownership

## Assessment metadata

- Organization: Clarity Structures Digital S.L.U.
- Assessment date: 2026-12-08.
- Runtime: Node.js 22.23.3.
- KafkaJS: 2.2.4.
- Scope: controlled synthetic engineering experiments.
- Release authorization: BLOCKED.

## Architecture

The consumer lifecycle controller coordinates startup,
shutdown and terminal failure handling.

Concurrent shutdown requests share a single application
cleanup operation. Startup continuation is prevented
after a shutdown request.

KafkaJS automatic consumer restart is explicitly disabled.

The application failure boundary translates generic
processing failures into non-retriable KafkaJS errors
while preserving native KafkaJS errors and original causes.

Automatic application storage retries remain disabled
in the main consumer.

## Unit evidence

- LCM-001 through LCM-009: 9 lifecycle tests passed.
- FB-001 through FB-006: 6 failure boundary tests passed.
- Existing unit tests: 29 passed.
- Combined unit suite: 44 tests.

## Native runtime compatibility

Static compilation and unit tests initially failed to
detect an ESM/CommonJS named-export incompatibility.

The implementation and tests were corrected to use
the KafkaJS default import and destructured error classes.

Native loading of the compiled boundary was verified
with Node.js.

No dependency versions or TypeScript safety settings
were changed to resolve the incompatibility.

## Retry amplification experiment

FB-007 and FB-008 exercised the installed KafkaJS
retry engine directly with synthetic errors.

With five configured retries:

- Generic application failure: 6 observed attempts.
- Protected application failure: 1 observed attempt.
- Avoided attempts: 5.
- Observed reduction: 83.33 percent.
- Original storage error cause preserved.

This measurement is specific to the tested retry engine
and does not establish a system-wide performance gain.

## Live lifecycle experiments

LCM-010: graceful shutdown.

- Real compiled consumer process.
- SIGTERM exit code: 0.
- Final lifecycle state: stopped.
- PostgreSQL consumer sessions: 1 to 0.
- Kafka active group members: 1 to 0.

LCM-011: startup failure.

- Deliberately nonexistent database.
- Exit code: 1.
- Final lifecycle state: failed.
- False readiness announcement: none.
- Kafka consumer group created: none.

LCM-012: terminal application failure.

- Isolated database and Kafka topic.
- Persistent SQL exception injected before order insert.
- Write attempts measured using a PostgreSQL sequence.
- Observed write attempts: 1.
- Consumer exit code: 1.
- Automatic consumer restart: false.
- Committed Kafka offset: -1.
- Persisted inbox records: 0.
- Persisted orders: 0.

LCM-013: controlled replay.

- Failure injection removed.
- New consumer process using the same Kafka group.
- Committed Kafka offset: 1.
- Persisted inbox records: 1.
- Persisted orders: 1.
- Persisted order identity: verified.
- Duplicate orders: 0.
- Graceful recovery process exit code: 0.

## Resource ownership

The live experiments verified removal of their owned
temporary database, Kafka topics and consumer groups,
as applicable.

Consumer processes and observer connections were closed.

The existing Kafka and PostgreSQL services remained
healthy after the experiments.

## Engineering limitations

The six external controls FB-007, FB-008 and LCM-010
through LCM-013 were executed as independent experiments.
They are not yet permanent automated regression tests.

The current lifecycle controller does not establish
an absolute shutdown deadline.

A persistent transient storage outage with retry
exhaustion has not yet been verified in the main consumer.

Native KafkaJS protocol recovery remains enabled.
An external process supervisor policy is not implemented.

Malformed-event durable quarantine remains pending.

The Kafka partitioner warning remains unresolved.
The single-partition replay experiment does not validate
multi-partition ordering behavior.

Container vulnerability clearance and CI enforcement
remain pending.

These experiments do not establish universal exactly-once
delivery or production deployment readiness.

## Next engineering phase

Implement a bounded storage recovery budget before
activating automatic application storage retries.

Validate persistent failure, recovery exhaustion,
offset preservation and shutdown behavior.
