import { describe, expect, it, vi } from 'vitest';

import { EventIdentityConflictError } from '../src/application/order-repository.js';

import {
  classifyStorageFailure,
  retryStorageOperation,
} from '../src/infrastructure/storage-retry.js';

function failure(code: string): Error {
  return Object.assign(new Error(`Storage failure: ${code}`), { code });
}

describe('Storage failure classification', () => {
  it('RET-001: classifies recoverable network and SQL failures', () => {
    for (const code of [
      'ECONNRESET',
      'ECONNREFUSED',
      'ETIMEDOUT',
      '40001',
      '40P01',
      '57P01',
      '08006',
    ]) {
      expect(classifyStorageFailure(failure(code))).toBe('transient');
    }

    expect(classifyStorageFailure(new Error('Connection terminated unexpectedly'))).toBe(
      'transient',
    );
  });

  it('RET-002: classifies permanent failures', () => {
    for (const code of ['23505', '23503', '22003', '28P01', '42P01']) {
      expect(classifyStorageFailure(failure(code))).toBe('permanent');
    }

    expect(classifyStorageFailure(new EventIdentityConflictError('evt-conflict'))).toBe(
      'permanent',
    );
  });

  it('RET-003: does not retry unknown errors', () => {
    expect(classifyStorageFailure(new Error('unexpected failure'))).toBe('unknown');

    expect(classifyStorageFailure(failure('UNKNOWN'))).toBe('unknown');

    expect(classifyStorageFailure(null)).toBe('unknown');
  });
});

describe('Bounded storage retries', () => {
  it('RET-004: returns immediately on successful execution', async () => {
    const operation = vi.fn<() => Promise<string>>().mockResolvedValue('processed');

    const sleep = vi.fn<(ms: number) => Promise<void>>().mockResolvedValue(undefined);

    expect(await retryStorageOperation(operation, { sleep })).toBe('processed');

    expect(operation).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('RET-005: applies exponential backoff, jitter and delay cap', async () => {
    const error = failure('ECONNRESET');

    const operation = vi
      .fn<() => Promise<string>>()
      .mockRejectedValueOnce(error)
      .mockRejectedValueOnce(error)
      .mockRejectedValueOnce(error)
      .mockResolvedValueOnce('processed');

    const sleep = vi.fn<(ms: number) => Promise<void>>().mockResolvedValue(undefined);

    const onRetry = vi.fn();

    expect(
      await retryStorageOperation(operation, {
        maxAttempts: 4,
        baseDelayMs: 100,
        maxDelayMs: 250,
        random: () => 0.5,
        sleep,
        onRetry,
      }),
    ).toBe('processed');

    expect(operation).toHaveBeenCalledTimes(4);

    expect(sleep.mock.calls).toEqual([[50], [100], [125]]);

    expect(onRetry).toHaveBeenCalledTimes(3);

    expect(onRetry).toHaveBeenLastCalledWith({
      attempt: 3,
      nextAttempt: 4,
      delayMs: 125,
      error,
    });
  });

  it('RET-006: propagates failure after exhausting retries', async () => {
    const error = failure('ECONNREFUSED');

    const operation = vi.fn<() => Promise<string>>().mockRejectedValue(error);

    const sleep = vi.fn<(ms: number) => Promise<void>>().mockResolvedValue(undefined);

    await expect(
      retryStorageOperation(operation, {
        maxAttempts: 3,
        sleep,
      }),
    ).rejects.toBe(error);

    expect(operation).toHaveBeenCalledTimes(3);
    expect(sleep).toHaveBeenCalledTimes(2);
  });

  it('RET-007: does not retry permanent identity conflicts', async () => {
    const error = new EventIdentityConflictError('evt-conflict');

    const operation = vi.fn<() => Promise<string>>().mockRejectedValue(error);

    const sleep = vi.fn<(ms: number) => Promise<void>>().mockResolvedValue(undefined);

    await expect(retryStorageOperation(operation, { sleep })).rejects.toBe(error);

    expect(operation).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('RET-008: propagates unknown errors without retrying', async () => {
    const error = new Error('unexpected failure');

    const operation = vi.fn<() => Promise<string>>().mockRejectedValue(error);

    await expect(retryStorageOperation(operation)).rejects.toBe(error);

    expect(operation).toHaveBeenCalledTimes(1);
  });

  it('RET-009: rejects unsafe retry configuration', async () => {
    const operation = vi.fn<() => Promise<string>>().mockResolvedValue('processed');

    await expect(
      retryStorageOperation(operation, {
        maxAttempts: 0,
      }),
    ).rejects.toThrow('Invalid retry attempt limit');

    await expect(
      retryStorageOperation(operation, {
        baseDelayMs: 1000,
        maxDelayMs: 100,
      }),
    ).rejects.toThrow('Invalid retry delay configuration');

    expect(operation).not.toHaveBeenCalled();
  });
});
