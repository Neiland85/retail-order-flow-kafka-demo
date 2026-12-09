# INC-002 — Kafka Topic Provisioning and Resource Ownership

## Metadata

- Organization: Clarity Structures Digital S.L.U.
- Engineering standard: CS-ENG-STD-001
- Incident date: 2026-12-08
- Environment: controlled local development
- Kafka client: KafkaJS 2.2.4
- Broker: Apache Kafka 4.1.0
- Classification: test infrastructure reliability incident
- Release authorization: blocked

## Incident

During command 157, RES-002 and RES-004 failed while
waiting for Kafka topic metadata.

The observed exception was UNKNOWN_TOPIC_OR_PARTITION.

Both topics were subsequently observed on the broker.
Neither resource was removed by its original test.

## Root cause and contributing conditions

The installed KafkaJS implementation combines topic
creation and optional leader readiness verification.

Its specific readiness polling handles
LEADER_NOT_AVAILABLE but propagates other metadata errors.

The original test harness registered ownership only after
the complete createTopics operation returned successfully.

A metadata exception could therefore prevent ownership
registration even when topic creation had succeeded.

Broker logs and subsequent inventory queries confirmed
the existence of both affected experimental resources.

## Observed timing

| Scenario | Client error UTC | Broker log creation UTC | Difference |
| --- | --- | --- | ---: |
| RES-004 | 20:15:24.276 | 20:15:24.322 | 46 ms |
| RES-002 | 20:15:24.326 | 20:15:24.434 | 108 ms |

These are observed log timestamp differences, subject to
clock synchronization and logging behavior.

They are not precise measurements of metadata propagation.

## Resource reconciliation

Command 159 independently verified:

- Two experimental topics existed.
- Both logs were empty.
- Associated consumer groups were absent.
- Exactly two authorized topics were removed.
- Four pre-existing topics were preserved.
- No experimental topics remained.

## Implemented remediation

- Separate topic creation from metadata readiness.
- Disable combined leader waiting for test topic creation.
- Register ownership after confirmed creation.
- Poll metadata using explicitly classified transient errors.
- Preserve ownership when readiness verification fails.
- Delete only confirmed owned resources.
- Independently verify resource removal.
- Reject pre-existing resources and unconfirmed ownership.

The reusable test topic lease is integrated into
RES-001, RES-002, RES-003 and RES-004.

No application source or dependency version was changed.

## Experimental validation

KMD-001 through KMD-008 cover deterministic ownership,
metadata transitions, failure classification and cleanup.

KMD-009 verified eight concurrent real topic creations
with independently confirmed metadata and ownership.

Observed provisioning duration in command 164: 392 ms.

All eight resources were subsequently removed.

KMD-010 injected a permanent metadata verification failure
after a real Kafka topic creation.

Original failure preservation, retained ownership and
independent resource cleanup were verified.

The metadata failure was synthetic.
Topic creation and deletion were real broker operations.

## Final regression

| Suite | Passed |
| --- | ---: |
| Unit | 69 |
| PostgreSQL integration | 13 |
| Distributed resilience | 9 |
| Total | 91 |

Independent Kafka resource inventories matched before
and after the final regression.

## Remaining limitations

- Ambiguous initial creation responses require reconciliation.
- Ownership is maintained in memory, not durably journaled.
- Abrupt test process termination may leave resources.
- Administrative calls do not have a guaranteed hard deadline.
- Cleanup verification relies on broker observations.
- Eight concurrent creations do not establish maximum capacity.
- A successful regression does not prove absence of future races.
- KafkaJS partitioner warning remains unresolved.
- Broker security and storage durability remain release blockers.
- Main consumer recovery activation remains pending.

## Disposition

The reproduced test harness ownership defect is remediated
and validated under the documented experimental conditions.

No claim of universal Kafka reliability is established.

The next engineering phase is main consumer recovery policy
activation and failure-boundary validation.
