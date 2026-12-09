import type { Pool, PoolClient } from 'pg';

import {
  withOwnedConnectionDeadline,
  type ConnectionDeadlineControls,
} from './connection-deadline.js';

import {
  EventIdentityConflictError,
  type OrderRepository,
  type OrderWriteResult,
} from '../application/order-repository.js';

import type { OrderCreated } from '../domain/order-event.js';

function shouldDiscardConnection(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }

  if (error.message.toLowerCase() === 'query read timeout') {
    return true;
  }

  if ('severity' in error && (error.severity === 'FATAL' || error.severity === 'PANIC')) {
    return true;
  }

  if ('code' in error && typeof error.code === 'string') {
    return (
      error.code.startsWith('08') ||
      [
        '25P03',
        '25P04',
        '57P01',
        '57P02',
        'ECONNRESET',
        'ECONNABORTED',
        'ETIMEDOUT',
        'EPIPE',
      ].includes(error.code)
    );
  }

  return false;
}

export class PostgresOrderRepository implements OrderRepository {
  constructor(
    private readonly pool: Pool,
    private readonly attemptTimeoutMs?: number,
  ) {}

  async save(event: OrderCreated): Promise<OrderWriteResult> {
    if (this.attemptTimeoutMs !== undefined) {
      return withOwnedConnectionDeadline(
        () => this.pool.connect(),
        this.attemptTimeoutMs,
        (client, controls) => this.saveWithClient(event, client, controls),
      );
    }

    const client = await this.pool.connect();

    return this.saveWithClient(event, client);
  }

  private async saveWithClient(
    event: OrderCreated,
    client: PoolClient,
    controls?: ConnectionDeadlineControls,
  ): Promise<OrderWriteResult> {
    let destroyConnection = false;

    const onClientError = () => {
      destroyConnection = true;
    };

    client.on('error', onClientError);

    try {
      controls?.checkpoint();
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');

      const payload = JSON.stringify(event);

      controls?.checkpoint();
      const inserted = await client.query(
        `
          INSERT INTO processed_events (
            event_id,
            event_type,
            payload
          )
          VALUES ($1, $2, $3::jsonb)
          ON CONFLICT (event_id) DO NOTHING
          RETURNING event_id
        `,
        [event.eventId, event.eventType, payload],
      );

      let result: OrderWriteResult;

      if (inserted.rowCount === 0) {
        controls?.checkpoint();
        const existing = await client.query<{ matches: boolean }>(
          `
            SELECT matches
            FROM verify_inbox_payload($1, $2::jsonb)
          `,
          [event.eventId, payload],
        );

        if (existing.rows.length !== 1) {
          throw new Error('Transactional inbox invariant violated');
        }

        if (!existing.rows[0]?.matches) {
          throw new EventIdentityConflictError(event.eventId);
        }

        result = 'duplicate';
      } else {
        controls?.checkpoint();
        await client.query(
          `
            INSERT INTO orders (
              order_id,
              source_event_id,
              customer_id,
              currency,
              total_cents
            )
            VALUES ($1, $2, $3, $4, $5)
          `,
          [
            event.data.orderId,
            event.eventId,
            event.data.customerId,
            event.data.currency,
            event.data.totalCents,
          ],
        );

        result = 'processed';
      }

      controls?.checkpoint();
      await client.query('COMMIT');

      return result;
    } catch (error) {
      destroyConnection = destroyConnection || shouldDiscardConnection(error);

      if (!destroyConnection) {
        try {
          controls?.checkpoint();
          await client.query('ROLLBACK');
        } catch {
          destroyConnection = true;
        }
      }

      throw error;
    } finally {
      client.off('error', onClientError);
      if (controls) {
        if (destroyConnection) {
          controls.discardOnRelease();
        }
      } else {
        client.release(destroyConnection);
      }
    }
  }
}
