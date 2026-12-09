import { DeliveryMetrics } from '../src/infrastructure/delivery-metrics.js';
import { StorageAttemptDeadlineError } from '../src/infrastructure/connection-deadline.js';
import type { EachMessagePayload } from 'kafkajs';
import { describe, expect, it, vi } from 'vitest';

import { OrderProcessor } from '../src/application/order-processor.js';

import {
  EventIdentityConflictError,
  type OrderRepository,
} from '../src/application/order-repository.js';

import type { QuarantineRepository } from '../src/application/quarantine-repository.js';

import { createOrderMessageHandler } from '../src/infrastructure/kafka-order-handler.js';

const validEvent = {
  eventId: 'evt-quarantine-test',
  eventType: 'OrderCreated',
  occurredAt: '2026-12-08T12:00:00.000Z',
  data: {
    orderId: 'ord-quarantine-test',
    customerId: 'synthetic',
    currency: 'EUR',
    items: [
      {
        productId: 'synthetic-product',
        quantity: 1,
        unitPriceCents: 1000,
      },
    ],
    totalCents: 1000,
  },
};

function fixture() {
  const save = vi.fn<OrderRepository['save']>().mockResolvedValue('processed');

  const quarantineSave = vi.fn<QuarantineRepository['save']>().mockResolvedValue('quarantined');

  const commitOffsets = vi.fn(async () => {});
  const heartbeat = vi.fn(async () => {});

  const processor = new OrderProcessor({ save });

  const consumer = { commitOffsets };

  const handler = createOrderMessageHandler(processor, consumer, undefined, undefined, {
    consumerGroup: 'synthetic-group',
    repository: { save: quarantineSave },
  });

  function message(value: Buffer | null): EachMessagePayload {
    return {
      topic: 'synthetic-topic',
      partition: 0,
      message: {
        key: null,
        value,
        offset: '9007199254740993',
        timestamp: '0',
        attributes: 0,
        headers: {},
      },
      heartbeat,
      pause: () => () => {},
    };
  }

  return {
    processor,
    consumer,
    save,
    quarantineSave,
    commitOffsets,
    heartbeat,
    handler,
    message,
  };
}

describe('Durable quarantine acknowledgement safety', () => {
  it('ACK-007: never acknowledges malformed data without quarantine', async () => {
    const f = fixture();

    const handler = createOrderMessageHandler(f.processor, f.consumer);

    await expect(handler(f.message(Buffer.from('{invalid')))).rejects.toThrow(
      'Persistent quarantine is required',
    );

    expect(f.save).not.toHaveBeenCalled();
    expect(f.commitOffsets).not.toHaveBeenCalled();
  });

  it('QAK-001: persists original bytes before acknowledging', async () => {
    const f = fixture();

    const bytes = Buffer.from([255, 0, 123]);

    let confirmed = false;

    f.quarantineSave.mockImplementationOnce(async () => {
      expect(f.commitOffsets).not.toHaveBeenCalled();

      confirmed = true;

      return 'quarantined';
    });

    f.commitOffsets.mockImplementationOnce(async () => {
      expect(confirmed).toBe(true);
    });

    await f.handler(f.message(bytes));

    expect(f.save).not.toHaveBeenCalled();

    expect(f.quarantineSave).toHaveBeenCalledExactlyOnceWith({
      consumerGroup: 'synthetic-group',
      topic: 'synthetic-topic',
      partition: 0,
      offset: '9007199254740993',
      reason: 'invalid_payload',
      payload: bytes,
    });

    expect(f.commitOffsets).toHaveBeenCalledExactlyOnceWith([
      {
        topic: 'synthetic-topic',
        partition: 0,
        offset: '9007199254740994',
      },
    ]);
  });

  it('QAK-002: quarantines explicit event identity conflicts', async () => {
    const f = fixture();

    f.save.mockRejectedValueOnce(new EventIdentityConflictError(validEvent.eventId));

    await f.handler(f.message(Buffer.from(JSON.stringify(validEvent))));

    expect(f.save).toHaveBeenCalledTimes(1);

    expect(f.quarantineSave).toHaveBeenCalledWith(
      expect.objectContaining({
        reason: 'event_identity_conflict',
      }),
    );

    expect(f.commitOffsets).toHaveBeenCalledTimes(1);
  });

  it('QAK-003: never quarantines infrastructure failures as business errors', async () => {
    const f = fixture();

    const failure = Object.assign(new Error('Synthetic database failure'), { code: 'ECONNRESET' });

    f.save.mockRejectedValueOnce(failure);

    await expect(f.handler(f.message(Buffer.from(JSON.stringify(validEvent))))).rejects.toBe(
      failure,
    );

    expect(f.quarantineSave).not.toHaveBeenCalled();
    expect(f.commitOffsets).not.toHaveBeenCalled();
  });

  it('QAK-004: preserves the offset when quarantine persistence fails', async () => {
    const f = fixture();

    const failure = new Error('Synthetic quarantine failure');

    f.quarantineSave.mockRejectedValueOnce(failure);

    await expect(f.handler(f.message(Buffer.from('{invalid')))).rejects.toBe(failure);

    expect(f.quarantineSave).toHaveBeenCalledTimes(1);
    expect(f.commitOffsets).not.toHaveBeenCalled();
  });

  it('QAK-005: acknowledges an independently verified quarantine duplicate', async () => {
    const f = fixture();

    f.quarantineSave.mockResolvedValueOnce('duplicate');

    await f.handler(f.message(null));

    expect(f.quarantineSave).toHaveBeenCalledWith(expect.objectContaining({ payload: null }));

    expect(f.save).not.toHaveBeenCalled();
    expect(f.commitOffsets).toHaveBeenCalledTimes(1);
  });

  it('QAK-006: never repeats quarantine because Kafka acknowledgement failed', async () => {
    const f = fixture();

    const failure = new Error('Synthetic Kafka acknowledgement failure');

    f.commitOffsets.mockRejectedValueOnce(failure);

    await expect(f.handler(f.message(Buffer.from('{invalid')))).rejects.toBe(failure);

    expect(f.quarantineSave).toHaveBeenCalledTimes(1);
    expect(f.commitOffsets).toHaveBeenCalledTimes(1);
  });

  it('QAK-007: valid events bypass quarantine', async () => {
    const f = fixture();

    await f.handler(f.message(Buffer.from(JSON.stringify(validEvent))));

    expect(f.save).toHaveBeenCalledTimes(1);
    expect(f.quarantineSave).not.toHaveBeenCalled();
    expect(f.commitOffsets).toHaveBeenCalledTimes(1);
  });

  it('QAK-008: rejects invalid UTF-8 rather than silently replacing bytes', async () => {
    const f = fixture();

    const valid = Buffer.from(JSON.stringify(validEvent));

    const marker = Buffer.from('synthetic');

    const index = valid.indexOf(marker);

    expect(index).toBeGreaterThanOrEqual(0);

    valid[index] = 255;

    await f.handler(f.message(valid));

    expect(f.save).not.toHaveBeenCalled();

    expect(f.quarantineSave).toHaveBeenCalledWith(
      expect.objectContaining({
        reason: 'invalid_payload',
        payload: valid,
      }),
    );

    expect(f.commitOffsets).toHaveBeenCalledTimes(1);
  });
});

function observed(
  f: ReturnType<typeof fixture>,
  metrics: DeliveryMetrics,
  afterProcessing?: Parameters<typeof createOrderMessageHandler>[2],
) {
  return createOrderMessageHandler(
    f.processor,
    f.consumer,
    afterProcessing,
    undefined,
    {
      consumerGroup: 'synthetic-group',
      repository: { save: f.quarantineSave },
    },
    metrics,
  );
}

function verifyInvariants(metrics: DeliveryMetrics): void {
  const m = metrics.snapshot();

  expect(m.received).toBe(m.completed + m.inFlight);

  expect(m.completed).toBe(
    m.processed + m.duplicate + m.quarantined + m.quarantineDuplicate + m.persistenceUnconfirmed,
  );

  expect(m.completed).toBe(m.ackNotAttempted + m.ackUnconfirmed + m.ackConfirmed);

  expect(m.durationMsTotal).toBeGreaterThanOrEqual(m.durationMsMax);

  expect(m.inFlight).toBeGreaterThanOrEqual(0);
}

describe('Independent delivery telemetry', () => {
  it('OBS-001: distinguishes processed and duplicate deliveries', async () => {
    const f = fixture();
    const metrics = new DeliveryMetrics();

    const handler = observed(f, metrics);

    const bytes = Buffer.from(JSON.stringify(validEvent));

    await handler(f.message(bytes));

    f.save.mockResolvedValueOnce('duplicate');

    await handler(f.message(bytes));

    expect(metrics.snapshot()).toMatchObject({
      received: 2,
      completed: 2,
      processed: 1,
      duplicate: 1,
      ackConfirmed: 2,
      failures: 0,
      inFlight: 0,
    });

    verifyInvariants(metrics);
  });

  it('OBS-002: distinguishes quarantine and quarantine duplicates', async () => {
    const f = fixture();
    const metrics = new DeliveryMetrics();

    const handler = observed(f, metrics);

    await handler(f.message(Buffer.from('{invalid')));

    f.quarantineSave.mockResolvedValueOnce('duplicate');

    await handler(f.message(Buffer.from('{invalid')));

    expect(metrics.snapshot()).toMatchObject({
      received: 2,
      quarantined: 1,
      quarantineDuplicate: 1,
      ackConfirmed: 2,
      processed: 0,
      failures: 0,
    });

    verifyInvariants(metrics);
  });

  it('OBS-003: records unconfirmed persistence without claiming rollback', async () => {
    const f = fixture();
    const metrics = new DeliveryMetrics();

    const failure = new StorageAttemptDeadlineError(8000);

    f.save.mockRejectedValueOnce(failure);

    await expect(
      observed(f, metrics)(f.message(Buffer.from(JSON.stringify(validEvent)))),
    ).rejects.toBe(failure);

    expect(metrics.snapshot()).toMatchObject({
      persistenceUnconfirmed: 1,
      ackNotAttempted: 1,
      ackConfirmed: 0,
      failures: 1,
      deadlineFailures: 1,
      inFlight: 0,
    });

    expect(f.commitOffsets).not.toHaveBeenCalled();

    verifyInvariants(metrics);
  });

  it('OBS-004: distinguishes a failed quarantine from confirmed persistence', async () => {
    const f = fixture();
    const metrics = new DeliveryMetrics();

    const failure = new Error('Synthetic quarantine failure');

    f.quarantineSave.mockRejectedValueOnce(failure);

    await expect(observed(f, metrics)(f.message(Buffer.from('{invalid')))).rejects.toBe(failure);

    expect(metrics.snapshot()).toMatchObject({
      quarantined: 0,
      persistenceUnconfirmed: 1,
      ackNotAttempted: 1,
      failures: 1,
      deadlineFailures: 0,
    });

    verifyInvariants(metrics);
  });

  it('OBS-005: distinguishes confirmed persistence from unconfirmed acknowledgement', async () => {
    const f = fixture();
    const metrics = new DeliveryMetrics();

    const failure = new Error('Synthetic Kafka acknowledgement failure');

    f.commitOffsets.mockRejectedValueOnce(failure);

    await expect(
      observed(f, metrics)(f.message(Buffer.from(JSON.stringify(validEvent)))),
    ).rejects.toBe(failure);

    expect(metrics.snapshot()).toMatchObject({
      processed: 1,
      persistenceUnconfirmed: 0,
      ackUnconfirmed: 1,
      ackConfirmed: 0,
      failures: 1,
    });

    expect(f.save).toHaveBeenCalledTimes(1);

    verifyInvariants(metrics);
  });

  it('OBS-006: records failures after persistence but before ACK', async () => {
    const f = fixture();
    const metrics = new DeliveryMetrics();

    const failure = new Error('Synthetic post-persistence failure');

    const handler = observed(f, metrics, () => {
      throw failure;
    });

    await expect(handler(f.message(Buffer.from(JSON.stringify(validEvent))))).rejects.toBe(failure);

    expect(metrics.snapshot()).toMatchObject({
      processed: 1,
      ackNotAttempted: 1,
      ackNotAttemptedAfterPersistence: 1,
      ackConfirmed: 0,
      failures: 1,
    });

    expect(f.commitOffsets).not.toHaveBeenCalled();

    verifyInvariants(metrics);
  });

  it('OBS-007: preserves in-flight counters and isolates snapshots', async () => {
    const f = fixture();
    const metrics = new DeliveryMetrics();

    let release!: () => void;

    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });

    f.save.mockImplementationOnce(async () => {
      await gate;
      return 'processed';
    });

    const pending = observed(f, metrics)(f.message(Buffer.from(JSON.stringify(validEvent))));

    try {
      expect(metrics.snapshot()).toMatchObject({
        received: 1,
        completed: 0,
        inFlight: 1,
      });

      metrics.recordRetryPlanned();
      metrics.recordRetryPlanned();

      const copy = metrics.snapshot();

      copy.received = 999;

      expect(metrics.snapshot().received).toBe(1);

      verifyInvariants(metrics);
    } finally {
      release();
      await pending;
    }

    expect(metrics.snapshot()).toMatchObject({
      received: 1,
      completed: 1,
      inFlight: 0,
      processed: 1,
      ackConfirmed: 1,
      retriesPlanned: 2,
    });

    verifyInvariants(metrics);
  });
});
