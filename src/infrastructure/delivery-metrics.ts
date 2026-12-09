import { performance } from 'node:perf_hooks';

export type PersistenceOutcome =
  'processed' | 'duplicate' | 'quarantined' | 'quarantineDuplicate' | 'persistenceUnconfirmed';

export type AcknowledgementOutcome = 'ackNotAttempted' | 'ackUnconfirmed' | 'ackConfirmed';

type DeliveryObservation = {
  persistence: PersistenceOutcome;
  acknowledgement: AcknowledgementOutcome;
  failed: boolean;
  deadlineFailure: boolean;
};

export class DeliveryMetrics {
  private readonly counters = {
    received: 0,
    completed: 0,
    inFlight: 0,

    processed: 0,
    duplicate: 0,
    quarantined: 0,
    quarantineDuplicate: 0,
    persistenceUnconfirmed: 0,

    ackNotAttempted: 0,
    ackUnconfirmed: 0,
    ackConfirmed: 0,

    ackNotAttemptedAfterPersistence: 0,

    failures: 0,
    deadlineFailures: 0,
    retriesPlanned: 0,

    durationMsTotal: 0,
    durationMsMax: 0,
  };

  begin(): (observation: DeliveryObservation) => void {
    const started = performance.now();

    let completed = false;

    this.counters.received += 1;
    this.counters.inFlight += 1;

    return (observation) => {
      if (completed) return;

      completed = true;

      const elapsed = performance.now() - started;

      this.counters.completed += 1;
      this.counters.inFlight -= 1;

      this.counters[observation.persistence] += 1;

      this.counters[observation.acknowledgement] += 1;

      if (
        observation.persistence !== 'persistenceUnconfirmed' &&
        observation.acknowledgement === 'ackNotAttempted'
      ) {
        this.counters.ackNotAttemptedAfterPersistence += 1;
      }

      if (observation.failed) {
        this.counters.failures += 1;
      }

      if (observation.deadlineFailure) {
        this.counters.deadlineFailures += 1;
      }

      this.counters.durationMsTotal += elapsed;

      this.counters.durationMsMax = Math.max(this.counters.durationMsMax, elapsed);
    };
  }

  recordRetryPlanned(): void {
    this.counters.retriesPlanned += 1;
  }

  snapshot() {
    return { ...this.counters };
  }
}
