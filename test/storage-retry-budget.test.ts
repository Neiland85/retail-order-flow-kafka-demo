import { describe, expect, it, vi } from 'vitest';

import {
  retryStorageOperation,
  StorageRetryBudgetExceededError,
} from '../src/infrastructure/storage-retry.js';

function transientFailure() {
  return Object.assign(new Error('Synthetic transient storage failure'), { code: 'ECONNRESET' });
}

function createClock() {
  let time = 0;

  return {
    now: () => time,
    advance: (milliseconds: number) => {
      time += milliseconds;
    },
  };
}

describe('Monotonic storage recovery budget', () => {
  it('BUD-001: preserves recovery within the available budget', async () => {
    const clock = createClock();
    let attempts = 0;

    const operation = async () => {
      attempts += 1;
      clock.advance(100);

      if (attempts === 1) {
        throw transientFailure();
      }

      return 'processed';
    };

    await expect(
      retryStorageOperation(operation, {
        budget: {
          maxElapsedMs: 1000,
          minimumAttemptMs: 200,
          now: clock.now,
        },
        random: () => 0.5,
        sleep: async (ms) => clock.advance(ms),
      }),
    ).resolves.toBe('processed');

    expect(attempts).toBe(2);
    expect(clock.now()).toBe(250);
  });

  it('BUD-002: refuses retry when the available budget is insufficient', async () => {
    const clock = createClock();
    const failure = transientFailure();

    const operation = vi.fn(async () => {
      clock.advance(850);
      throw failure;
    });

    const sleep = vi.fn(async () => {});
    const onRetry = vi.fn();

    await expect(
      retryStorageOperation(operation, {
        budget: {
          maxElapsedMs: 1000,
          minimumAttemptMs: 200,
          now: clock.now,
        },
        random: () => 0.5,
        sleep,
        onRetry,
      }),
    ).rejects.toMatchObject({
      name: 'StorageRetryBudgetExceededError',
      elapsedMs: 850,
      remainingMs: 150,
      requiredMs: 250,
      cause: failure,
    });

    expect(operation).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
    expect(onRetry).not.toHaveBeenCalled();
  });

  it('BUD-003: accounts for retry callback latency', async () => {
    const clock = createClock();

    const operation = vi.fn(async () => {
      clock.advance(600);
      throw transientFailure();
    });

    const sleep = vi.fn(async () => {});

    await expect(
      retryStorageOperation(operation, {
        budget: {
          maxElapsedMs: 1000,
          minimumAttemptMs: 200,
          now: clock.now,
        },
        random: () => 0.5,
        onRetry: async () => clock.advance(200),
        sleep,
      }),
    ).rejects.toBeInstanceOf(StorageRetryBudgetExceededError);

    expect(operation).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('BUD-004: refuses retry after an unexpectedly prolonged sleep', async () => {
    const clock = createClock();

    const operation = vi.fn(async () => {
      clock.advance(500);
      throw transientFailure();
    });

    await expect(
      retryStorageOperation(operation, {
        budget: {
          maxElapsedMs: 1000,
          minimumAttemptMs: 200,
          now: clock.now,
        },
        random: () => 0.5,
        sleep: async () => clock.advance(400),
      }),
    ).rejects.toBeInstanceOf(StorageRetryBudgetExceededError);

    expect(operation).toHaveBeenCalledTimes(1);
  });

  it('BUD-005: preserves permanent failures without retry', async () => {
    const clock = createClock();

    const failure = Object.assign(new Error('Synthetic constraint violation'), { code: '23514' });

    const operation = vi.fn(async () => {
      clock.advance(1100);
      throw failure;
    });

    await expect(
      retryStorageOperation(operation, {
        budget: {
          maxElapsedMs: 1000,
          minimumAttemptMs: 200,
          now: clock.now,
        },
      }),
    ).rejects.toBe(failure);

    expect(operation).toHaveBeenCalledTimes(1);
  });

  it('BUD-006: preserves a successful operation that exceeds the budget', async () => {
    const clock = createClock();

    const operation = vi.fn(async () => {
      clock.advance(1100);
      return 'processed';
    });

    await expect(
      retryStorageOperation(operation, {
        budget: {
          maxElapsedMs: 1000,
          minimumAttemptMs: 200,
          now: clock.now,
        },
      }),
    ).resolves.toBe('processed');

    expect(operation).toHaveBeenCalledTimes(1);
  });

  it('BUD-007: rejects an invalid budget before performing a write', async () => {
    const operation = vi.fn(async () => 'processed');

    await expect(
      retryStorageOperation(operation, {
        budget: {
          maxElapsedMs: 100,
          minimumAttemptMs: 200,
        },
      }),
    ).rejects.toThrow('Invalid storage recovery budget');

    expect(operation).not.toHaveBeenCalled();
  });

  it('BUD-008: fails closed when the injected clock moves backwards', async () => {
    const clock = createClock();

    const operation = vi.fn(async () => {
      clock.advance(-100);
      throw transientFailure();
    });

    await expect(
      retryStorageOperation(operation, {
        budget: {
          maxElapsedMs: 1000,
          minimumAttemptMs: 200,
          now: clock.now,
        },
        random: () => 0.5,
      }),
    ).rejects.toThrow('Invalid monotonic clock');

    expect(operation).toHaveBeenCalledTimes(1);
  });

  it('BUD-009: preserves the original failure when jitter is invalid', async () => {
    const clock = createClock();
    const failure = transientFailure();

    const operation = vi.fn(async () => {
      throw failure;
    });

    const sleep = vi.fn(async () => {});
    const onRetry = vi.fn();

    await expect(
      retryStorageOperation(operation, {
        budget: {
          maxElapsedMs: 1000,
          minimumAttemptMs: 200,
          now: clock.now,
        },
        random: () => Number.NaN,
        sleep,
        onRetry,
      }),
    ).rejects.toMatchObject({
      message: 'Invalid retry jitter sample',
      cause: failure,
    });

    expect(operation).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
    expect(onRetry).not.toHaveBeenCalled();
  });
});
