import type { Pool } from 'pg';

import {
  QuarantineIdentityConflictError,
  type QuarantineRecord,
  type QuarantineRepository,
  type QuarantineWriteResult,
} from '../application/quarantine-repository.js';

import { withOwnedConnectionDeadline } from './connection-deadline.js';

const MAX_PAYLOAD_BYTES = 1048576;
const MAX_OFFSET = 9223372036854775807n;

function validate(record: QuarantineRecord): void {
  if (
    record.consumerGroup.length < 1 ||
    record.consumerGroup.length > 255 ||
    record.topic.length < 1 ||
    record.topic.length > 249
  ) {
    throw new Error('Invalid quarantine message coordinates');
  }

  if (
    !Number.isInteger(record.partition) ||
    record.partition < 0 ||
    record.partition > 2147483647
  ) {
    throw new Error('Invalid quarantine partition');
  }

  if (!/^(0|[1-9][0-9]{0,18})$/.test(record.offset) || BigInt(record.offset) > MAX_OFFSET) {
    throw new Error('Invalid quarantine offset');
  }

  if (record.reason !== 'invalid_payload' && record.reason !== 'event_identity_conflict') {
    throw new Error('Invalid quarantine reason');
  }

  if (
    record.payload !== null &&
    (!Buffer.isBuffer(record.payload) || record.payload.length > MAX_PAYLOAD_BYTES)
  ) {
    throw new Error('Invalid quarantine payload size or type');
  }
}

export class PostgresQuarantineRepository implements QuarantineRepository {
  constructor(
    private readonly pool: Pool,
    private readonly attemptTimeoutMs: number,
  ) {}

  async save(record: QuarantineRecord): Promise<QuarantineWriteResult> {
    validate(record);

    const parameters = [
      record.consumerGroup,
      record.topic,
      record.partition,
      record.offset,
      record.reason,
      record.payload === null ? null : Buffer.from(record.payload),
    ];

    return withOwnedConnectionDeadline(
      () => this.pool.connect(),
      this.attemptTimeoutMs,
      async (client, controls) => {
        const onClientError = () => controls.discardOnRelease();

        client.on('error', onClientError);

        try {
          controls.checkpoint();

          const inserted = await client.query(
            `
            INSERT INTO quarantined_events (
              consumer_group,
              topic,
              partition_id,
              message_offset,
              reason,
              payload
            )
            VALUES ($1, $2, $3, $4::bigint, $5, $6)
            ON CONFLICT (
              consumer_group,
              topic,
              partition_id,
              message_offset
            ) DO NOTHING
            RETURNING message_offset
            `,
            parameters,
          );

          if (inserted.rowCount === 1) {
            return 'quarantined';
          }

          if (inserted.rowCount !== 0) {
            throw new Error('Quarantine insertion invariant violated');
          }

          controls.checkpoint();

          const existing = await client.query<{
            matches: boolean;
          }>(
            `
            SELECT matches
            FROM verify_quarantine_payload(
              $1, $2, $3::integer,
              $4::bigint, $5, $6::bytea
            )
            `,
            parameters,
          );

          if (existing.rows.length !== 1) {
            throw new Error('Quarantine identity invariant violated');
          }

          if (!existing.rows[0]?.matches) {
            throw new QuarantineIdentityConflictError();
          }

          return 'duplicate';
        } finally {
          client.off('error', onClientError);
        }
      },
    );
  }
}
