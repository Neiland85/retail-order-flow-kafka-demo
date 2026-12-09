import { describe, expect, it, vi } from 'vitest';

import KafkaJS from 'kafkajs';

const { KafkaJSError, KafkaJSNonRetriableError } = KafkaJS;

import { withKafkaFailureBoundary } from '../src/infrastructure/kafka-failure-boundary.js';

describe('Kafka application failure boundary', () => {
  it('FB-001: preserves successful message processing', async () => {
    const handler = vi.fn<(payload: string) => Promise<void>>().mockResolvedValue(undefined);

    const boundary = withKafkaFailureBoundary(handler);

    await expect(boundary('event')).resolves.toBeUndefined();

    expect(handler).toHaveBeenCalledExactlyOnceWith('event');
  });

  it('FB-002: marks generic application failures as non-retriable', async () => {
    const error = new Error('Synthetic application failure');

    const handler = vi.fn<(payload: string) => Promise<void>>().mockRejectedValue(error);

    const boundary = withKafkaFailureBoundary(handler);

    await expect(boundary('event')).rejects.toMatchObject({
      name: 'KafkaJSNonRetriableError',
      retriable: false,
      cause: error,
    });

    expect(handler).toHaveBeenCalledTimes(1);
  });

  it('FB-003: preserves the original storage failure as cause', async () => {
    const error = Object.assign(new Error('Synthetic connection reset'), { code: 'ECONNRESET' });

    const handler = vi.fn<(payload: string) => Promise<void>>().mockRejectedValue(error);

    const boundary = withKafkaFailureBoundary(handler);

    await expect(boundary('event')).rejects.toMatchObject({
      retriable: false,
      cause: error,
    });

    expect(handler).toHaveBeenCalledTimes(1);
  });

  it('FB-004: preserves native retriable Kafka errors', async () => {
    const error = new KafkaJSError('Synthetic Kafka failure');

    const handler = vi.fn<(payload: string) => Promise<void>>().mockRejectedValue(error);

    const boundary = withKafkaFailureBoundary(handler);

    await expect(boundary('event')).rejects.toBe(error);
    expect(error.retriable).toBe(true);
    expect(handler).toHaveBeenCalledTimes(1);
  });

  it('FB-005: preserves native non-retriable Kafka errors', async () => {
    const error = new KafkaJSNonRetriableError('Synthetic terminal Kafka failure');

    const handler = vi.fn<(payload: string) => Promise<void>>().mockRejectedValue(error);

    const boundary = withKafkaFailureBoundary(handler);

    await expect(boundary('event')).rejects.toBe(error);
    expect(error.retriable).toBe(false);
    expect(handler).toHaveBeenCalledTimes(1);
  });

  it('FB-006: fails closed for non-Error rejections', async () => {
    const handler = vi
      .fn<(payload: string) => Promise<void>>()
      .mockRejectedValue('synthetic unknown rejection');

    const boundary = withKafkaFailureBoundary(handler);

    await expect(boundary('event')).rejects.toMatchObject({
      name: 'KafkaJSNonRetriableError',
      retriable: false,
      cause: {
        message: 'Non-Error application rejection',
      },
    });

    expect(handler).toHaveBeenCalledTimes(1);
  });
});
