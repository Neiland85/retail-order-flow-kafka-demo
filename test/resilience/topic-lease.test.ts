import { randomUUID } from 'node:crypto';

import KafkaJS from 'kafkajs';
import { describe, expect, it } from 'vitest';

import { createTestTopicLease } from '../helpers/test-topic-lease.js';

const { Kafka, logLevel } = KafkaJS;

function createKafka() {
  return new Kafka({
    clientId: `topic-lease-${randomUUID()}`,
    brokers: ['127.0.0.1:9092'],
    logLevel: logLevel.ERROR,
    connectionTimeout: 2000,
    requestTimeout: 5000,
    retry: { retries: 0 },
  });
}

function createResource(scenario: '008' | '009', readinessFailure?: Error) {
  const topic = `res-${scenario}-${randomUUID()}`;

  const admin = createKafka().admin();

  const lease = createTestTopicLease(
    {
      listTopics: () => admin.listTopics(),

      createTopics: (options) => admin.createTopics(options),

      fetchTopicMetadata: async (options) => {
        if (readinessFailure) {
          throw readinessFailure;
        }

        return admin.fetchTopicMetadata(options);
      },

      deleteTopics: (options) => admin.deleteTopics(options),
    },
    topic,
  );

  return { topic, admin, lease };
}

type Resource = ReturnType<typeof createResource>;

function requireFulfilled(results: PromiseSettledResult<unknown>[], description: string): void {
  const errors: unknown[] = [];

  for (const result of results) {
    if (result.status === 'rejected') {
      errors.push(result.reason);
    }
  }

  if (errors.length > 0) {
    throw new AggregateError(errors, description);
  }
}

async function withResources(
  resources: Resource[],
  operation: (observer: ReturnType<KafkaJS.Kafka['admin']>) => Promise<void>,
): Promise<void> {
  const observer = createKafka().admin();

  const failures: unknown[] = [];

  const names = resources.map((resource) => resource.topic);

  let observerConnected = false;
  let absenceVerified = false;

  try {
    await observer.connect();

    observerConnected = true;

    const before = await observer.listTopics();

    expect(names.filter((name) => before.includes(name))).toEqual([]);

    absenceVerified = true;

    requireFulfilled(
      await Promise.allSettled(resources.map((resource) => resource.admin.connect())),
      'Experimental admin connection failed',
    );

    await operation(observer);
  } catch (error) {
    failures.push(error);
  } finally {
    try {
      requireFulfilled(
        await Promise.allSettled(resources.map((resource) => resource.lease.cleanup())),
        'Experimental topic cleanup failed',
      );
    } catch (error) {
      failures.push(error);
    }

    if (observerConnected && absenceVerified) {
      try {
        await expect
          .poll(
            async () => {
              const remaining = await observer.listTopics();

              return names.filter((name) => remaining.includes(name));
            },
            { timeout: 5000, interval: 100 },
          )
          .toEqual([]);

        console.log(
          JSON.stringify({
            checkpoint: 'independent_topic_cleanup',
            inspectedResources: names.length,
            remainingResources: 0,
            status: 'PASS',
          }),
        );
      } catch (error) {
        failures.push(error);
      }
    }

    try {
      requireFulfilled(
        await Promise.allSettled([
          ...resources.map((resource) => resource.admin.disconnect()),
          observer.disconnect(),
        ]),
        'Experimental admin disconnection failed',
      );
    } catch (error) {
      failures.push(error);
    }
  }

  if (failures.length > 0) {
    throw new AggregateError(failures, `Topic lease validation failed: ${names.join(', ')}`);
  }
}

describe('Real Kafka topic lease resilience', () => {
  it('KMD-009: provisions eight independent topics concurrently', async () => {
    const resources = Array.from({ length: 8 }, () => createResource('008'));

    await withResources(resources, async (observer) => {
      const started = performance.now();

      requireFulfilled(
        await Promise.allSettled(resources.map((resource) => resource.lease.provision())),
        'Concurrent topic provisioning failed',
      );

      const elapsedMs = Math.round(performance.now() - started);

      const names = resources.map((resource) => resource.topic);

      expect(new Set(names).size).toBe(8);

      for (const resource of resources) {
        expect(resource.lease.owned).toBe(true);
      }

      const inventory = await observer.listTopics();

      expect(inventory).toEqual(expect.arrayContaining(names));

      const metadata = await observer.fetchTopicMetadata({
        topics: names,
      });

      expect(metadata.topics.map((topic) => topic.name).sort()).toEqual([...names].sort());

      for (const topic of metadata.topics) {
        expect(topic.partitions).toHaveLength(1);

        const partition = topic.partitions[0];

        expect(partition).toMatchObject({
          partitionId: 0,
          partitionErrorCode: 0,
          leader: 1,
          replicas: [1],
          isr: [1],
        });
      }

      console.log(
        JSON.stringify({
          scenario: 'KMD-009',
          concurrentResources: 8,
          confirmedOwnership: 8,
          independentlyVerifiedTopics: 8,
          healthyPartitions: 8,
          observedProvisioningMs: elapsedMs,
          status: 'PASS',
        }),
      );
    });

    for (const resource of resources) {
      expect(resource.lease.state).toBe('released');
    }
  });

  it('KMD-010: cleans up a real topic after metadata verification fails', async () => {
    const failure = new Error('Synthetic permanent metadata verification failure');

    const resource = createResource('009', failure);

    await withResources([resource], async (observer) => {
      await expect(resource.lease.provision()).rejects.toBe(failure);

      expect(resource.lease.owned).toBe(true);

      const inventory = await observer.listTopics();

      expect(inventory).toContain(resource.topic);

      const metadata = await observer.fetchTopicMetadata({
        topics: [resource.topic],
      });

      expect(metadata.topics).toHaveLength(1);

      expect(metadata.topics[0]?.name).toBe(resource.topic);

      console.log(
        JSON.stringify({
          scenario: 'KMD-010',
          creationConfirmed: true,
          readinessFailureInjected: true,
          originalFailurePreserved: true,
          ownershipRetained: true,
          resourceExistsIndependently: true,
          status: 'PASS',
        }),
      );
    });

    expect(resource.lease.state).toBe('released');
    expect(resource.lease.owned).toBe(false);

    console.log(
      JSON.stringify({
        scenario: 'KMD-010',
        cleanupVerified: true,
        remainingOwnedResources: 0,
        status: 'PASS',
      }),
    );
  });
});
