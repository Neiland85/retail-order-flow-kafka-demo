import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import {
  StorageAttemptDeadlineError,
  withOwnedConnectionDeadline,
} from '../src/infrastructure/connection-deadline.js';

function createClient() {
  return {
    release: vi.fn<(destroy?: boolean) => void>(),
  };
}

describe('Owned connection deadline', () => {
  beforeEach(() => {
    vi.useFakeTimers({
      toFake: ['setTimeout', 'clearTimeout', 'performance'],
    });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('DDL-003: releases a successful connection exactly once', async () => {
    const client = createClient();

    await expect(
      withOwnedConnectionDeadline(
        async () => client,
        1000,
        async (_, controls) => {
          controls.checkpoint();

          return 'processed';
        },
      ),
    ).resolves.toBe('processed');

    expect(client.release).toHaveBeenCalledExactlyOnceWith(false);

    expect(vi.getTimerCount()).toBe(0);
  });

  it('DDL-004: preserves operation failure and discards the connection', async () => {
    const client = createClient();
    const failure = new Error('Synthetic SQL failure');

    await expect(
      withOwnedConnectionDeadline(
        async () => client,
        1000,
        async () => {
          throw failure;
        },
      ),
    ).rejects.toBe(failure);

    expect(client.release).toHaveBeenCalledExactlyOnceWith(true);

    expect(vi.getTimerCount()).toBe(0);
  });

  it('DDL-005: expires and discards an active connection only once', async () => {
    const client = createClient();

    const pending = withOwnedConnectionDeadline(
      async () => client,
      1000,
      async (_, controls) => {
        await new Promise<void>((resolve) => {
          setTimeout(resolve, 1500);
        });

        controls.checkpoint();

        return 'processed';
      },
    );

    const assertion = expect(pending).rejects.toBeInstanceOf(StorageAttemptDeadlineError);

    await vi.advanceTimersByTimeAsync(1000);

    expect(client.release).toHaveBeenCalledExactlyOnceWith(true);

    await vi.advanceTimersByTimeAsync(500);
    await assertion;

    expect(client.release).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it('DDL-006: includes acquisition time in the admission deadline', async () => {
    const client = createClient();

    const operation = vi.fn(async () => 'processed');

    const pending = withOwnedConnectionDeadline(
      async () => {
        await new Promise<void>((resolve) => {
          setTimeout(resolve, 1500);
        });

        return client;
      },
      1000,
      operation,
    );

    const assertion = expect(pending).rejects.toBeInstanceOf(StorageAttemptDeadlineError);

    await vi.advanceTimersByTimeAsync(1500);
    await assertion;

    expect(operation).not.toHaveBeenCalled();

    expect(client.release).toHaveBeenCalledExactlyOnceWith(true);

    expect(vi.getTimerCount()).toBe(0);
  });

  it('DDL-007: does not abandon an unsettled operation', async () => {
    const client = createClient();

    let settled = false;

    const pending = withOwnedConnectionDeadline(
      async () => client,
      1000,
      async () => {
        await new Promise<void>((resolve) => {
          setTimeout(resolve, 2000);
        });

        return 'late success';
      },
    );

    const observation = pending.then(
      () => {
        settled = true;
        return undefined;
      },
      (error: unknown) => {
        settled = true;
        return error;
      },
    );

    await vi.advanceTimersByTimeAsync(1000);

    expect(settled).toBe(false);

    expect(client.release).toHaveBeenCalledExactlyOnceWith(true);

    await vi.advanceTimersByTimeAsync(1000);

    expect(await observation).toBeInstanceOf(StorageAttemptDeadlineError);

    expect(settled).toBe(true);
    expect(client.release).toHaveBeenCalledTimes(1);
  });

  it('DDL-008: rejects invalid deadlines before acquiring resources', async () => {
    const acquire = vi.fn(async () => createClient());

    await expect(withOwnedConnectionDeadline(acquire, 0, async () => 'processed')).rejects.toThrow(
      'Invalid storage attempt deadline',
    );

    expect(acquire).not.toHaveBeenCalled();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('DDL-009: preserves connection disposal failures', async () => {
    const client = createClient();

    const operationFailure = new Error('SQL failure');
    const releaseFailure = new Error('Release failure');

    client.release.mockImplementation(() => {
      throw releaseFailure;
    });

    await expect(
      withOwnedConnectionDeadline(
        async () => client,
        1000,
        async () => {
          throw operationFailure;
        },
      ),
    ).rejects.toMatchObject({
      name: 'AggregateError',
      errors: [operationFailure, releaseFailure],
    });

    expect(client.release).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it('DDL-010: supports explicit connection disposal', async () => {
    const client = createClient();

    await expect(
      withOwnedConnectionDeadline(
        async () => client,
        1000,
        async (_, controls) => {
          controls.discardOnRelease();

          return 'processed';
        },
      ),
    ).resolves.toBe('processed');

    expect(client.release).toHaveBeenCalledExactlyOnceWith(true);

    expect(vi.getTimerCount()).toBe(0);
  });
});
