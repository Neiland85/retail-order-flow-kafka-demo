import { StorageAttemptDeadlineError } from './connection-deadline.js';

import type {
  DeliveryMetrics,
  PersistenceOutcome,
  AcknowledgementOutcome,
} from './delivery-metrics.js';
import type { Consumer, EachMessagePayload } from 'kafkajs';
import { setTimeout as delay } from 'node:timers/promises';

import { retryStorageOperation, type RetryOptions } from './storage-retry.js';

import type { OrderProcessor, ProcessingResult } from '../application/order-processor.js';

import { EventIdentityConflictError } from '../application/order-repository.js';

import type {
  QuarantineRepository,
  QuarantineReason,
} from '../application/quarantine-repository.js';

type AfterProcessing = (result: ProcessingResult) => void | Promise<void>;

type QuarantineOptions = {
  readonly consumerGroup: string;
  readonly repository: QuarantineRepository;
};

export function createOrderMessageHandler(
  processor: OrderProcessor,
  consumer: Pick<Consumer, 'commitOffsets'>,
  afterProcessing?: AfterProcessing,
  retryOptions?: RetryOptions,
  quarantine?: QuarantineOptions,
  deliveryMetrics?: DeliveryMetrics,
): (payload: EachMessagePayload) => Promise<void> {
  return async ({ topic, partition, message, heartbeat }) => {
    const finish = deliveryMetrics?.begin();

    let persistence: PersistenceOutcome = 'persistenceUnconfirmed';

    let acknowledgement: AcknowledgementOutcome = 'ackNotAttempted';

    let failed = false;
    let deadlineFailure = false;

    try {
      const originalPayload = message.value === null ? null : Buffer.from(message.value);

      let raw: unknown;

      try {
        raw =
          originalPayload === null
            ? null
            : (JSON.parse(
                new TextDecoder('utf-8', {
                  fatal: true,
                  ignoreBOM: true,
                }).decode(originalPayload),
              ) as unknown);
      } catch {
        raw = null;
      }

      async function persistQuarantine(reason: QuarantineReason): Promise<void> {
        if (!quarantine) {
          throw new Error('Persistent quarantine is required');
        }

        await heartbeat();

        const result = await quarantine.repository.save({
          consumerGroup: quarantine.consumerGroup,
          topic,
          partition,
          offset: message.offset,
          reason,
          payload: originalPayload,
        });

        if (result !== 'quarantined' && result !== 'duplicate') {
          throw new Error('Unconfirmed quarantine outcome');
        }

        persistence = result === 'quarantined' ? 'quarantined' : 'quarantineDuplicate';

        console.warn(
          JSON.stringify({
            level: 'warn',
            message: 'event_quarantined',
            topic,
            partition,
            offset: message.offset,
            reason,
            outcome: result,
          }),
        );
      }

      let result: ProcessingResult | undefined;

      try {
        result = await processor.process(
          raw,
          retryOptions
            ? (operation) =>
                retryStorageOperation(operation, {
                  ...retryOptions,

                  onRetry: async (notice) => {
                    await heartbeat();
                    await retryOptions.onRetry?.(notice);
                  },

                  sleep: async (milliseconds) => {
                    await (retryOptions.sleep ?? delay)(milliseconds);
                    await heartbeat();
                  },
                })
            : undefined,
        );
      } catch (error) {
        if (!(error instanceof EventIdentityConflictError)) {
          throw error;
        }

        if (!quarantine) {
          throw error;
        }

        await persistQuarantine('event_identity_conflict');
      }

      if (result?.status === 'rejected') {
        await persistQuarantine('invalid_payload');
      } else if (result !== undefined) {
        persistence = result.status;
        console.log(
          JSON.stringify({
            level: 'info',
            message: `order_${result.status}`,
            topic,
            partition,
            offset: message.offset,
            ...result,
            metrics: { ...processor.metrics },
          }),
        );
      }

      if (result !== undefined) {
        await afterProcessing?.(result);
      }

      const nextOffset = (BigInt(message.offset) + 1n).toString();

      acknowledgement = 'ackUnconfirmed';

      await consumer.commitOffsets([
        {
          topic,
          partition,
          offset: nextOffset,
        },
      ]);

      acknowledgement = 'ackConfirmed';

      console.log(
        JSON.stringify({
          level: 'info',
          message: 'offset_committed',
          topic,
          partition,
          offset: nextOffset,
        }),
      );
    } catch (error) {
      failed = true;

      deadlineFailure = error instanceof StorageAttemptDeadlineError;

      throw error;
    } finally {
      finish?.({
        persistence,
        acknowledgement,
        failed,
        deadlineFailure,
      });
    }
  };
}
