import { describe, expect, it, vi } from 'vitest';

import { createConsumerLifecycle } from '../src/infrastructure/consumer-lifecycle.js';

function deferred() {
  let release!: () => void;

  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });

  return { promise, release };
}

function fixture() {
  const calls: string[] = [];

  function operation(name: string) {
    return vi.fn(async () => {
      calls.push(name);
    });
  }

  const dependencies = {
    checkDatabase: operation('check_database'),
    connect: operation('connect'),
    subscribe: operation('subscribe'),
    run: operation('run'),
    disconnect: operation('disconnect'),
    closeDatabase: operation('close_database'),
  };

  return {
    calls,
    dependencies,
    lifecycle: createConsumerLifecycle(dependencies),
  };
}

describe('Consumer lifecycle management', () => {
  it('LCM-001: starts and shuts down in the expected order', async () => {
    const { lifecycle, calls } = fixture();

    expect(lifecycle.snapshot().state).toBe('created');

    await lifecycle.start();

    expect(lifecycle.snapshot().state).toBe('running');

    await lifecycle.shutdown('SIGTERM');

    expect(calls).toEqual([
      'check_database',
      'connect',
      'subscribe',
      'run',
      'disconnect',
      'close_database',
    ]);

    expect(lifecycle.snapshot()).toEqual({
      state: 'stopped',
      reason: 'SIGTERM',
      exitCode: 0,
      failures: [],
    });
  });

  it('LCM-002: shares startup and shutdown operations', async () => {
    const { lifecycle, dependencies } = fixture();

    const firstStart = lifecycle.start();
    const secondStart = lifecycle.start();

    expect(firstStart).toBe(secondStart);

    await firstStart;

    const firstStop = lifecycle.shutdown('SIGTERM');
    const secondStop = lifecycle.shutdown('SIGINT');

    expect(firstStop).toBe(secondStop);

    await Promise.all([firstStop, secondStop]);

    expect(dependencies.run).toHaveBeenCalledTimes(1);
    expect(dependencies.disconnect).toHaveBeenCalledTimes(1);
    expect(dependencies.closeDatabase).toHaveBeenCalledTimes(1);
    expect(lifecycle.snapshot().reason).toBe('SIGTERM');
  });

  it('LCM-003: closes resources after startup failure', async () => {
    const { lifecycle, dependencies } = fixture();

    const error = new Error('Synthetic database failure');

    dependencies.checkDatabase.mockRejectedValueOnce(error);

    await lifecycle.start();
    await lifecycle.shutdown('test_completion');

    expect(dependencies.connect).not.toHaveBeenCalled();
    expect(dependencies.subscribe).not.toHaveBeenCalled();
    expect(dependencies.run).not.toHaveBeenCalled();

    expect(dependencies.disconnect).toHaveBeenCalledTimes(1);
    expect(dependencies.closeDatabase).toHaveBeenCalledTimes(1);

    expect(lifecycle.snapshot()).toEqual({
      state: 'failed',
      reason: 'startup_failure',
      exitCode: 1,
      failures: [{ stage: 'startup_failure', error }],
    });
  });

  it('LCM-004: prevents startup continuation after shutdown request', async () => {
    const { lifecycle, dependencies } = fixture();

    const gate = deferred();
    const entered = deferred();

    dependencies.connect.mockImplementationOnce(async () => {
      entered.release();
      await gate.promise;
    });

    const startup = lifecycle.start();

    await entered.promise;

    const closing = lifecycle.shutdown('SIGTERM');

    expect(lifecycle.snapshot().state).toBe('stopping');
    expect(dependencies.disconnect).not.toHaveBeenCalled();

    gate.release();

    await startup;
    await closing;

    expect(dependencies.subscribe).not.toHaveBeenCalled();
    expect(dependencies.run).not.toHaveBeenCalled();
    expect(dependencies.disconnect).toHaveBeenCalledTimes(1);
    expect(dependencies.closeDatabase).toHaveBeenCalledTimes(1);
    expect(lifecycle.snapshot().state).toBe('stopped');
  });

  it('LCM-005: handles a crash reported during startup', async () => {
    const { lifecycle, dependencies } = fixture();

    const error = new Error('Synthetic consumer crash');

    dependencies.run.mockImplementationOnce(async () => {
      void lifecycle.shutdown('consumer_crash', { error });

      expect(lifecycle.snapshot().state).toBe('stopping');
    });

    await lifecycle.start();
    await lifecycle.shutdown('test_completion');

    expect(lifecycle.snapshot().state).toBe('failed');
    expect(lifecycle.snapshot().exitCode).toBe(1);
    expect(dependencies.disconnect).toHaveBeenCalledTimes(1);
    expect(dependencies.closeDatabase).toHaveBeenCalledTimes(1);
  });

  it('LCM-006: preserves failure severity during concurrent shutdown', async () => {
    const { lifecycle, dependencies } = fixture();

    const gate = deferred();
    const entered = deferred();

    dependencies.disconnect.mockImplementationOnce(async () => {
      entered.release();
      await gate.promise;
    });

    await lifecycle.start();

    const closing = lifecycle.shutdown('SIGTERM');

    await entered.promise;

    const error = new Error('Synthetic terminal crash');

    const failed = lifecycle.shutdown('consumer_crash', { error });

    expect(closing).toBe(failed);

    gate.release();

    await closing;

    expect(lifecycle.snapshot().state).toBe('failed');
    expect(lifecycle.snapshot().exitCode).toBe(1);
    expect(dependencies.disconnect).toHaveBeenCalledTimes(1);
    expect(dependencies.closeDatabase).toHaveBeenCalledTimes(1);
  });

  it('LCM-007: attempts database cleanup after disconnect failure', async () => {
    const { lifecycle, dependencies } = fixture();

    const kafkaError = new Error('Synthetic Kafka cleanup failure');
    const databaseError = new Error('Synthetic database cleanup failure');

    dependencies.disconnect.mockRejectedValueOnce(kafkaError);
    dependencies.closeDatabase.mockRejectedValueOnce(databaseError);

    await lifecycle.start();
    await lifecycle.shutdown('SIGTERM');

    expect(dependencies.closeDatabase).toHaveBeenCalledTimes(1);

    expect(lifecycle.snapshot()).toEqual({
      state: 'failed',
      reason: 'SIGTERM',
      exitCode: 1,
      failures: [
        { stage: 'disconnect', error: kafkaError },
        { stage: 'close_database', error: databaseError },
      ],
    });
  });

  it('LCM-008: prevents startup after shutdown', async () => {
    const { lifecycle, dependencies } = fixture();

    await lifecycle.shutdown('SIGTERM');
    await lifecycle.start();

    expect(dependencies.checkDatabase).not.toHaveBeenCalled();
    expect(dependencies.connect).not.toHaveBeenCalled();
    expect(dependencies.run).not.toHaveBeenCalled();
    expect(lifecycle.snapshot().state).toBe('stopped');
  });

  it('LCM-009: does not restart after a terminal crash', async () => {
    const { lifecycle, dependencies } = fixture();

    await lifecycle.start();

    await lifecycle.shutdown('consumer_crash', {
      error: new Error('Synthetic terminal failure'),
    });

    await lifecycle.start();

    expect(dependencies.run).toHaveBeenCalledTimes(1);
    expect(lifecycle.snapshot().state).toBe('failed');
    expect(lifecycle.snapshot().exitCode).toBe(1);
  });
});
