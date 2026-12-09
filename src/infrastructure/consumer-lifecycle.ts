export type LifecycleState = 'created' | 'starting' | 'running' | 'stopping' | 'stopped' | 'failed';

type Operation = () => Promise<void>;

export type LifecycleDependencies = {
  checkDatabase: Operation;
  connect: Operation;
  subscribe: Operation;
  run: Operation;
  disconnect: Operation;
  closeDatabase: Operation;
};

type LifecycleFailure = {
  stage: string;
  error: unknown;
};

export function createConsumerLifecycle(dependencies: LifecycleDependencies) {
  let state: LifecycleState = 'created';
  let stopRequested = false;
  let reason: string | undefined;

  let startup: Promise<void> | undefined;
  let closing: Promise<void> | undefined;

  const failures: LifecycleFailure[] = [];

  function recordFailure(stage: string, error: unknown): void {
    failures.push({ stage, error });

    if (state === 'stopped') {
      state = 'failed';
    }
  }

  function snapshot() {
    return {
      state,
      reason,
      exitCode: failures.length > 0 ? 1 : 0,
      failures: [...failures],
    };
  }

  function shutdown(requestedReason: string, failure?: { error: unknown }): Promise<void> {
    stopRequested = true;
    reason ??= requestedReason;

    if (failure) {
      recordFailure(requestedReason, failure.error);
    }

    if (state !== 'stopped' && state !== 'failed') {
      state = 'stopping';
    }

    closing ??= Promise.resolve().then(async () => {
      await startup;

      try {
        await dependencies.disconnect();
      } catch (error) {
        recordFailure('disconnect', error);
      }

      try {
        await dependencies.closeDatabase();
      } catch (error) {
        recordFailure('close_database', error);
      }

      state = failures.length > 0 ? 'failed' : 'stopped';
    });

    return closing;
  }

  function start(): Promise<void> {
    if (startup) return startup;
    if (stopRequested) return Promise.resolve();

    state = 'starting';

    startup = Promise.resolve().then(async () => {
      const steps = [
        dependencies.checkDatabase,
        dependencies.connect,
        dependencies.subscribe,
        dependencies.run,
      ];

      try {
        for (const step of steps) {
          if (stopRequested) return;

          await step();
        }

        if (!stopRequested) {
          state = 'running';
        }
      } catch (error) {
        void shutdown('startup_failure', { error });
      }
    });

    return startup;
  }

  return {
    start,
    shutdown,
    snapshot,
  };
}
