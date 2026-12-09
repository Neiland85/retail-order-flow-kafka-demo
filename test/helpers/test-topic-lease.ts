import { setTimeout as delay } from 'node:timers/promises';

type TopicAdmin = {
  listTopics(): Promise<string[]>;

  createTopics(options: {
    waitForLeaders: boolean;
    timeout: number;
    topics: {
      topic: string;
      numPartitions: number;
      replicationFactor: number;
    }[];
  }): Promise<boolean>;

  fetchTopicMetadata(options: { topics: string[] }): Promise<{
    topics: {
      name: string;
      partitions: {
        partitionId: number;
        partitionErrorCode: number;
        leader: number;
        replicas: number[];
        isr: number[];
      }[];
    }[];
  }>;

  deleteTopics(options: { topics: string[]; timeout: number }): Promise<void>;
};

type LeaseState = 'new' | 'checking' | 'creating' | 'unowned' | 'uncertain' | 'owned' | 'released';

const TRANSIENT_METADATA_ERRORS = new Set([
  'UNKNOWN_TOPIC_OR_PARTITION',
  'LEADER_NOT_AVAILABLE',
  'NOT_LEADER_FOR_PARTITION',
]);

function isTransientMetadataError(error: unknown): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    'type' in error &&
    typeof error.type === 'string' &&
    TRANSIENT_METADATA_ERRORS.has(error.type)
  );
}

export function createTestTopicLease(
  admin: TopicAdmin,
  topic: string,
  pause: (ms: number) => Promise<void> = delay,
) {
  if (!/^res-00[1-9]-[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(topic)) {
    throw new Error('Unsafe experimental topic name');
  }

  let state: LeaseState = 'new';

  async function poll(probe: () => Promise<boolean>, description: string): Promise<void> {
    const started = performance.now();

    let lastError: unknown;

    for (let check = 0; check < 30 && performance.now() - started < 5000; check += 1) {
      try {
        if (await probe()) {
          return;
        }
      } catch (error) {
        if (!isTransientMetadataError(error)) {
          throw error;
        }

        lastError = error;
      }

      if (check < 29) {
        await pause(100);
      }
    }

    throw new Error(description, { cause: lastError });
  }

  async function provision(): Promise<void> {
    if (state !== 'new') {
      throw new Error('Topic lease already used');
    }

    state = 'checking';

    const existing = await admin.listTopics();

    if (existing.includes(topic)) {
      state = 'unowned';

      throw new Error('Experimental topic already exists');
    }

    state = 'creating';

    let created: boolean;

    try {
      created = await admin.createTopics({
        waitForLeaders: false,
        timeout: 5000,
        topics: [
          {
            topic,
            numPartitions: 1,
            replicationFactor: 1,
          },
        ],
      });
    } catch (error) {
      state = 'uncertain';

      throw new Error(`Uncertain topic creation: ${topic}; reconciliation required`, {
        cause: error,
      });
    }

    if (!created) {
      state = 'unowned';

      throw new Error('Topic creation ownership not confirmed');
    }

    state = 'owned';

    await poll(async () => {
      const topics = await admin.listTopics();

      if (!topics.includes(topic)) {
        return false;
      }

      const metadata = await admin.fetchTopicMetadata({
        topics: [topic],
      });

      const entry = metadata.topics[0];

      if (metadata.topics.length !== 1 || entry?.name !== topic || entry.partitions.length !== 1) {
        return false;
      }

      const partition = entry.partitions[0];

      return (
        partition !== undefined &&
        partition.partitionId === 0 &&
        partition.partitionErrorCode === 0 &&
        partition.leader >= 0 &&
        partition.replicas.length === 1 &&
        partition.replicas[0] === partition.leader &&
        partition.isr.length === 1 &&
        partition.isr[0] === partition.leader
      );
    }, `Topic readiness not established: ${topic}`);
  }

  async function cleanup(): Promise<void> {
    if (state !== 'owned') {
      return;
    }

    await admin.deleteTopics({
      topics: [topic],
      timeout: 5000,
    });

    await poll(
      async () => !(await admin.listTopics()).includes(topic),
      `Topic deletion not verified: ${topic}`,
    );

    state = 'released';
  }

  return {
    provision,
    cleanup,

    get state(): LeaseState {
      return state;
    },

    get owned(): boolean {
      return state === 'owned';
    },
  };
}
