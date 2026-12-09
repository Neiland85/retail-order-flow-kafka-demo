import type { PoolClient } from 'pg';

export class StorageAttemptDeadlineError extends Error {
  constructor(
    public readonly timeoutMs: number,
    cause?: unknown,
  ) {
    super('Storage attempt deadline exceeded', { cause });
    this.name = 'StorageAttemptDeadlineError';
  }
}

export type ConnectionDeadlineControls = {
  checkpoint: () => void;
  discardOnRelease: () => void;
};

type OperationOutcome<T> = { ok: true; value: T } | { ok: false; error: unknown };

export async function withOwnedConnectionDeadline<C extends Pick<PoolClient, 'release'>, T>(
  acquire: () => Promise<C>,
  timeoutMs: number,
  operation: (client: C, controls: ConnectionDeadlineControls) => Promise<T>,
): Promise<T> {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 30000) {
    throw new Error('Invalid storage attempt deadline');
  }

  const startedAt = performance.now();

  let client: C;

  try {
    client = await acquire();
  } catch (error) {
    if (performance.now() - startedAt >= timeoutMs) {
      throw new StorageAttemptDeadlineError(timeoutMs, error);
    }

    throw error;
  }

  let released = false;
  let expired = false;
  let discard = false;
  let releaseFailure: { error: unknown } | undefined;

  function release(destroy: boolean): void {
    if (released) return;

    released = true;

    try {
      client.release(destroy);
    } catch (error) {
      releaseFailure = { error };
    }
  }

  function expire(): void {
    expired = true;
    discard = true;

    release(true);
  }

  function checkpoint(): void {
    if (performance.now() - startedAt >= timeoutMs) {
      expire();
    }

    if (expired) {
      throw new StorageAttemptDeadlineError(timeoutMs);
    }
  }

  const remainingMs = Math.max(0, timeoutMs - (performance.now() - startedAt));

  const timer = setTimeout(expire, Math.ceil(remainingMs));

  let outcome: OperationOutcome<T>;

  try {
    checkpoint();

    const value = await operation(client, {
      checkpoint,
      discardOnRelease: () => {
        discard = true;
      },
    });

    outcome = { ok: true, value };
  } catch (error) {
    discard = true;

    outcome = { ok: false, error };
  } finally {
    clearTimeout(timer);

    if (performance.now() - startedAt >= timeoutMs) {
      expire();
    }

    release(discard);
  }

  const originalError = outcome.ok ? undefined : outcome.error;

  if (expired) {
    const cause = releaseFailure
      ? new AggregateError(
          [originalError, releaseFailure.error],
          'Deadline and connection disposal failure',
        )
      : originalError;

    throw new StorageAttemptDeadlineError(timeoutMs, cause);
  }

  if (releaseFailure) {
    throw new AggregateError([originalError, releaseFailure.error], 'Connection release failed');
  }

  if (!outcome.ok) {
    throw outcome.error;
  }

  return outcome.value;
}
