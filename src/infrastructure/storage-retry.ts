import { setTimeout as delay } from 'node:timers/promises';
import { performance } from 'node:perf_hooks';
import { EventIdentityConflictError } from '../application/order-repository.js';

export type FailureClassification = 'transient' | 'permanent' | 'unknown';

const transientCodes = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ECONNABORTED',
  'ETIMEDOUT',
  'EPIPE',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'EAI_AGAIN',
  '08000',
  '08001',
  '08003',
  '08006',
  '08007',
  '40001',
  '25P04',
  '40P01',
  '55P03',
  '53300',
  '57P01',
  '57P02',
  '57P03',
]);

const transientMessages = new Set([
  'query read timeout',
  'connection terminated unexpectedly',
  'connection terminated',
  'timeout exceeded when trying to connect',
  'connection terminated due to connection timeout',
]);

export function classifyStorageFailure(error: unknown): FailureClassification {
  if (error instanceof EventIdentityConflictError) {
    return 'permanent';
  }

  if (
    typeof error === 'object' &&
    error !== null &&
    'code' in error &&
    typeof error.code === 'string'
  ) {
    const code = error.code;

    if (transientCodes.has(code)) {
      return 'transient';
    }

    if (/^(22|23|28|42)/.test(code)) {
      return 'permanent';
    }

    return 'unknown';
  }

  if (error instanceof Error && transientMessages.has(error.message.toLowerCase())) {
    return 'transient';
  }

  return 'unknown';
}

export type RetryNotice = {
  attempt: number;
  nextAttempt: number;
  delayMs: number;
  error: unknown;
};

export type RetryBudget = {
  maxElapsedMs: number;
  minimumAttemptMs: number;
  now?: () => number;
};

export class StorageRetryBudgetExceededError extends Error {
  constructor(
    public readonly elapsedMs: number,
    public readonly remainingMs: number,
    public readonly requiredMs: number,
    cause: unknown,
  ) {
    super('Insufficient storage recovery budget', { cause });
    this.name = 'StorageRetryBudgetExceededError';
  }
}

export type RetryOptions = {
  budget?: RetryBudget;
  maxAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  random?: () => number;
  sleep?: (milliseconds: number) => Promise<void>;
  onRetry?: (notice: RetryNotice) => void | Promise<void>;
};

export async function retryStorageOperation<T>(
  operation: () => Promise<T>,
  options: RetryOptions = {},
): Promise<T> {
  const {
    maxAttempts = 3,
    baseDelayMs = 100,
    maxDelayMs = 1000,
    random = Math.random,
    sleep = delay,
    onRetry,
    budget,
  } = options;

  if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 10) {
    throw new Error('Invalid retry attempt limit');
  }

  if (
    !Number.isSafeInteger(baseDelayMs) ||
    !Number.isSafeInteger(maxDelayMs) ||
    baseDelayMs < 1 ||
    maxDelayMs < baseDelayMs ||
    maxDelayMs > 30000
  ) {
    throw new Error('Invalid retry delay configuration');
  }

  if (
    budget &&
    (!Number.isSafeInteger(budget.maxElapsedMs) ||
      !Number.isSafeInteger(budget.minimumAttemptMs) ||
      budget.minimumAttemptMs < 1 ||
      budget.maxElapsedMs < budget.minimumAttemptMs)
  ) {
    throw new Error('Invalid storage recovery budget');
  }

  const now = budget?.now ?? (() => performance.now());
  const startedAt = budget ? now() : 0;
  let previousTime = startedAt;
  let lastError: unknown;

  if (!Number.isFinite(startedAt)) {
    throw new Error('Invalid monotonic clock');
  }

  function requireBudget(delayMs = 0): void {
    if (!budget) return;

    const currentTime = now();

    if (!Number.isFinite(currentTime) || currentTime < previousTime) {
      throw new Error('Invalid monotonic clock');
    }

    previousTime = currentTime;

    const elapsedMs = currentTime - startedAt;
    const remainingMs = budget.maxElapsedMs - elapsedMs;
    const requiredMs = budget.minimumAttemptMs + delayMs;

    if (remainingMs < requiredMs) {
      throw new StorageRetryBudgetExceededError(
        elapsedMs,
        Math.max(0, remainingMs),
        requiredMs,
        lastError,
      );
    }
  }

  for (let attempt = 1; ; attempt += 1) {
    requireBudget();
    try {
      return await operation();
    } catch (error) {
      if (attempt >= maxAttempts || classifyStorageFailure(error) !== 'transient') {
        throw error;
      }

      const ceiling = Math.min(maxDelayMs, baseDelayMs * 2 ** (attempt - 1));

      const sample = random();

      if (!Number.isFinite(sample) || sample < 0 || sample >= 1) {
        throw new Error('Invalid retry jitter sample', { cause: error });
      }

      const delayMs = Math.floor(sample * ceiling);

      lastError = error;

      requireBudget(delayMs);

      await onRetry?.({
        attempt,
        nextAttempt: attempt + 1,
        delayMs,
        error,
      });

      requireBudget(delayMs);

      await sleep(delayMs);
    }
  }
}
