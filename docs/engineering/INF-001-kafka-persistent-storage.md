# INF-001 / INF-002 — Kafka Persistence and Network Binding

## Metadata

- Organization: Clarity Structures Digital S.L.U.
- Engineering standard: CS-ENG-STD-001
- Validation date: 2026-12-08
- Environment: local development
- Production release authorization: blocked

## INF-001 — Storage configuration defect

The effective Kafka log directory was /tmp/kafka-logs.

The named Docker volume was mounted at
/var/lib/kafka/data but was empty.

Kafka partition data and KRaft metadata were stored
in the container writable layer.

Replacing the container could therefore compromise
data preservation.

## INF-002 — Network binding discrepancy

The original Docker port publication included the
IPv6 wildcard address.

Host-level inspection observed an IPv4 loopback
listener only. External accessibility was not proven.

Compose now explicitly publishes Kafka on:

    127.0.0.1:9092:9092

## Recovery procedure

1. Independent logical inventory.
2. Controlled Kafka shutdown.
3. Two cold archive extractions.
4. SHA-256 verification of individual files.
5. Restoration into an isolated named volume.
6. Logical identity and offset verification.
7. Replacement of the isolated container.
8. Restoration into the intended Compose volume.
9. Minimal Compose configuration correction.
10. Activation and full regression.

## Physical backup evidence

- Archived entries: 414.
- Regular files: 355.
- Logical file bytes: 3845976.
- Required entries verified: 60.
- Clean shutdown marker: verified.
- File contents, ownership and permissions: matched.

Both archives are retained outside the repository.

## Restore readiness incident

The initial restored broker returned an empty
consumer group inventory immediately after startup.

The validation failed closed.

Subsequent bounded readiness polling recovered
the expected group without recreating it or
manually modifying offsets.

The container replacement experiment reproduced
a transient empty group inventory before successful
recovery.

The evidence supports premature readiness checking
as the likely explanation.

The exact internal root cause was not conclusively
established.

## Container replacement evidence

- Container identity changed.
- Existing restored volume reused.
- Backup reimports: zero.
- Cluster identity preserved.
- Topic identities preserved: 4/4.
- Partitions recovered: 57/57.
- Consumer group recovered: 1/1.
- Committed offsets preserved.
- Loopback port binding verified.

## Corrected Compose configuration

    KAFKA_LOG_DIRS: /var/lib/kafka/data
    KAFKA_METADATA_LOG_DIR: /var/lib/kafka/data

The existing named volume remains mounted at
/var/lib/kafka/data.

The Kafka image identity was unchanged.

PostgreSQL was not recreated or reconfigured.

## Observed logical validation durations

- Isolated restore recovery: 4784 ms.
- Isolated container replacement: 7366 ms.
- Main Compose activation: 5208 ms.

These observations are not recovery SLAs.

## Regression after infrastructure correction

| Suite                  | Passed |
| ---------------------- | -----: |
| Unit                   |     84 |
| PostgreSQL integration |     19 |
| Distributed resilience |     11 |
| Total                  |    114 |

Pre-existing business topic offsets and consumer
group offsets were preserved.

Internal Kafka partition identities were checked.

Internal offset-topic log positions were not
required to remain identical during regression,
because temporary consumer group activity can
legitimately modify them.

Matching experimental resources remaining: zero.

## Remaining limitations

- Single Kafka broker and controller.
- No high availability guarantee.
- Backups reside on the same physical host.
- No individual message-content comparison through
  the Kafka consumer API was performed.
- No production TLS or SASL policy configured.
- No production authorization.
- Container vulnerability assessment remains open.
- PostgreSQL runtime privilege separation remains open.

## Disposition

INF-001 is corrected and validated under local
development conditions.

INF-002 is corrected at the Docker publication layer.

No production security certification is implied.
