import { describe, expect, it, vi } from 'vitest';

import { createTestTopicLease } from './helpers/test-topic-lease.js';

const topic = 'res-008-12345678-1234-1234-1234-123456789abc';

function fixture() {
  const admin = {
    listTopics: vi
      .fn<() => Promise<string[]>>()
      .mockResolvedValue([topic])
      .mockResolvedValueOnce([]),

    createTopics: vi.fn(async () => true),

    fetchTopicMetadata: vi.fn(async () => ({
      topics: [
        {
          name: topic,
          partitions: [
            {
              partitionId: 0,
              partitionErrorCode: 0,
              leader: 1,
              replicas: [1],
              isr: [1],
            },
          ],
        },
      ],
    })),

    deleteTopics: vi.fn(async () => {}),
  };

  const pause = vi.fn(async () => {});

  const lease = createTestTopicLease(admin, topic, pause);

  return { admin, pause, lease };
}

describe('Explicit Kafka test topic ownership', () => {
  it('KMD-001: separates creation, ownership and readiness', async () => {
    const { admin, lease } = fixture();

    await lease.provision();

    expect(lease.owned).toBe(true);
    expect(lease.state).toBe('owned');

    expect(admin.createTopics).toHaveBeenCalledExactlyOnceWith({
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

    expect(admin.fetchTopicMetadata).toHaveBeenCalledTimes(1);

    admin.listTopics.mockResolvedValueOnce([topic]);
    admin.listTopics.mockResolvedValueOnce([]);

    await lease.cleanup();
    await lease.cleanup();

    expect(lease.state).toBe('released');
    expect(lease.owned).toBe(false);

    expect(admin.deleteTopics).toHaveBeenCalledExactlyOnceWith({
      topics: [topic],
      timeout: 5000,
    });
  });

  it('KMD-002: tolerates explicitly classified metadata transitions', async () => {
    const { admin, lease, pause } = fixture();

    admin.fetchTopicMetadata
      .mockRejectedValueOnce({
        type: 'UNKNOWN_TOPIC_OR_PARTITION',
      })
      .mockRejectedValueOnce({
        type: 'LEADER_NOT_AVAILABLE',
      })
      .mockRejectedValueOnce({
        type: 'NOT_LEADER_FOR_PARTITION',
      });

    await lease.provision();

    expect(lease.owned).toBe(true);
    expect(admin.createTopics).toHaveBeenCalledTimes(1);
    expect(admin.fetchTopicMetadata).toHaveBeenCalledTimes(4);
    expect(pause).toHaveBeenCalledTimes(3);

    admin.listTopics.mockResolvedValue([]);

    await lease.cleanup();

    expect(lease.state).toBe('released');
  });

  it('KMD-003: retains ownership when metadata readiness is exhausted', async () => {
    const { admin, lease } = fixture();

    const failure = Object.assign(new Error('Metadata unavailable'), {
      type: 'UNKNOWN_TOPIC_OR_PARTITION',
    });

    admin.fetchTopicMetadata.mockRejectedValue(failure);

    await expect(lease.provision()).rejects.toMatchObject({
      message: `Topic readiness not established: ${topic}`,
      cause: failure,
    });

    expect(lease.owned).toBe(true);
    expect(admin.createTopics).toHaveBeenCalledTimes(1);

    admin.listTopics.mockResolvedValue([]);

    await lease.cleanup();

    expect(admin.deleteTopics).toHaveBeenCalledTimes(1);
    expect(lease.state).toBe('released');
  });

  it('KMD-004: fails immediately on non-transient metadata errors', async () => {
    const { admin, lease, pause } = fixture();

    const failure = Object.assign(new Error('Authorization failure'), {
      type: 'TOPIC_AUTHORIZATION_FAILED',
    });

    admin.fetchTopicMetadata.mockRejectedValue(failure);

    await expect(lease.provision()).rejects.toBe(failure);

    expect(lease.owned).toBe(true);
    expect(admin.fetchTopicMetadata).toHaveBeenCalledTimes(1);
    expect(pause).not.toHaveBeenCalled();

    admin.listTopics.mockResolvedValue([]);

    await lease.cleanup();

    expect(lease.state).toBe('released');
  });

  it('KMD-005: never adopts or deletes a pre-existing topic', async () => {
    const { admin, lease } = fixture();

    admin.listTopics.mockReset();
    admin.listTopics.mockResolvedValue([topic]);

    await expect(lease.provision()).rejects.toThrow('Experimental topic already exists');

    await lease.cleanup();

    expect(lease.state).toBe('unowned');
    expect(admin.createTopics).not.toHaveBeenCalled();
    expect(admin.deleteTopics).not.toHaveBeenCalled();
  });

  it('KMD-006: rejects an unconfirmed creation response', async () => {
    const { admin, lease } = fixture();

    admin.createTopics.mockResolvedValue(false);

    await expect(lease.provision()).rejects.toThrow('Topic creation ownership not confirmed');

    await lease.cleanup();

    expect(lease.state).toBe('unowned');
    expect(admin.deleteTopics).not.toHaveBeenCalled();
    expect(admin.fetchTopicMetadata).not.toHaveBeenCalled();
  });

  it('KMD-007: preserves ambiguous creation failures without blind deletion', async () => {
    const { admin, lease } = fixture();

    const failure = new Error('Creation response unavailable');

    admin.createTopics.mockRejectedValue(failure);

    await expect(lease.provision()).rejects.toMatchObject({
      cause: failure,
      message: expect.stringContaining('reconciliation required'),
    });

    await lease.cleanup();

    expect(lease.state).toBe('uncertain');
    expect(lease.owned).toBe(false);
    expect(admin.createTopics).toHaveBeenCalledTimes(1);
    expect(admin.deleteTopics).not.toHaveBeenCalled();
  });

  it('KMD-008: retains ownership when deletion cannot be verified', async () => {
    const { admin, lease } = fixture();

    await lease.provision();

    await expect(lease.cleanup()).rejects.toThrow('Topic deletion not verified');

    expect(lease.state).toBe('owned');
    expect(lease.owned).toBe(true);
    expect(admin.deleteTopics).toHaveBeenCalledTimes(1);
  });
});
