import { DeliveryMetrics } from './infrastructure/delivery-metrics.js';
import { PostgresQuarantineRepository } from './infrastructure/postgres-quarantine-repository.js';
import type { RetryOptions } from './infrastructure/storage-retry.js';
import { OrderProcessor } from './application/order-processor.js';
import { createDatabasePool } from './infrastructure/database.js';
import { PostgresOrderRepository } from './infrastructure/postgres-order-repository.js';
import { kafka, topic } from './infrastructure/kafka.js';
import { createOrderMessageHandler } from './infrastructure/kafka-order-handler.js';
import { createConsumerLifecycle } from './infrastructure/consumer-lifecycle.js';
import { withKafkaFailureBoundary } from './infrastructure/kafka-failure-boundary.js';

const databaseUrl = process.env.DATABASE_URL;

if (!databaseUrl) {
  throw new Error('DATABASE_URL is required');
}

const pool = createDatabasePool(databaseUrl);

pool.on('error', (error) => {
  console.error(
    JSON.stringify({
      level: 'error',
      message: 'database_pool_error',
      errorType: error.name,
    }),
  );
});

const groupId = process.env.KAFKA_GROUP_ID ?? 'retail-order-processor';

const consumer = kafka.consumer({
  sessionTimeout: 60000,
  heartbeatInterval: 3000,
  groupId,
  retry: {
    restartOnFailure: async () => false,
  },
});

const storageAttemptTimeoutMs = 8000;

const deliveryMetrics = new DeliveryMetrics();

const storageRetryOptions: RetryOptions = {
  maxAttempts: 3,
  baseDelayMs: 100,
  maxDelayMs: 1000,

  budget: Object.freeze({
    maxElapsedMs: 25000,
    minimumAttemptMs: storageAttemptTimeoutMs,
  }),

  onRetry: ({ attempt, nextAttempt, delayMs }) => {
    deliveryMetrics.recordRetryPlanned();
    console.warn(
      JSON.stringify({
        level: 'warn',
        message: 'storage_retry_planned',
        groupId,
        attempt,
        nextAttempt,
        delayMs,
      }),
    );
  },
};

const repository = new PostgresOrderRepository(pool, storageAttemptTimeoutMs);
const processor = new OrderProcessor(repository);

const quarantineRepository = new PostgresQuarantineRepository(pool, storageAttemptTimeoutMs);

const lifecycle = createConsumerLifecycle({
  checkDatabase: async () => {
    await pool.query('SELECT 1');

    await pool.query(`
      SELECT
        consumer_group,
        topic,
        partition_id,
        message_offset,
        reason,
        quarantined_at
      FROM quarantined_events
      LIMIT 0
    `);

    await pool.query(`
      SELECT matches
      FROM verify_inbox_payload(NULL::text, NULL::jsonb)
    `);

    await pool.query(`
      SELECT matches
      FROM verify_quarantine_payload(
        NULL::text, NULL::text, NULL::integer,
        NULL::bigint, NULL::text, NULL::bytea
      )
    `);

    const privileges = await pool.query<{
      can_insert: boolean;
    }>(`
      SELECT has_table_privilege(
        current_user,
        'quarantined_events',
        'INSERT'
      ) AS can_insert
    `);

    if (privileges.rows[0]?.can_insert !== true) {
      throw new Error('Quarantine insertion permission required');
    }
  },

  connect: () => consumer.connect(),

  subscribe: () => consumer.subscribe({ topic, fromBeginning: true }),

  run: () =>
    consumer.run({
      autoCommit: false,
      eachMessage: withKafkaFailureBoundary(
        createOrderMessageHandler(
          processor,
          consumer,
          undefined,
          storageRetryOptions,
          {
            consumerGroup: groupId,
            repository: quarantineRepository,
          },
          deliveryMetrics,
        ),
      ),
    }),

  disconnect: () => consumer.disconnect(),

  closeDatabase: () => pool.end(),
});

let shutdownReport: Promise<void> | undefined;

function requestShutdown(reason: string, failure?: { error: unknown }): Promise<void> {
  if (failure) {
    process.exitCode = 1;
  }

  const closing = lifecycle.shutdown(reason, failure);

  console.log(
    JSON.stringify({
      level: failure ? 'error' : 'info',
      message: 'consumer_shutdown_requested',
      reason,
      state: lifecycle.snapshot().state,
    }),
  );

  shutdownReport ??= closing
    .then(() => {
      const result = lifecycle.snapshot();

      if (result.exitCode !== 0) {
        process.exitCode = result.exitCode;
      }

      console.log(
        JSON.stringify({
          level: result.exitCode === 0 ? 'info' : 'error',
          message: 'consumer_shutdown_completed',
          state: result.state,
          reason: result.reason,
          exitCode: result.exitCode,
          failureStages: result.failures.map((failure) => failure.stage),
          metrics: { ...processor.metrics },
          deliveryMetrics: deliveryMetrics.snapshot(),
        }),
      );
    })
    .catch(() => {
      process.exitCode = 1;

      console.error(
        JSON.stringify({
          level: 'error',
          message: 'consumer_shutdown_controller_failed',
        }),
      );
    });

  return shutdownReport;
}

consumer.on(consumer.events.CRASH, ({ payload }) => {
  const errorTypes: string[] = [];

  let cause: unknown = payload.error;

  while (cause instanceof Error && errorTypes.length < 8) {
    errorTypes.push(cause.name);
    cause = cause.cause;
  }

  console.error(
    JSON.stringify({
      level: 'error',
      message: 'consumer_crash',
      groupId: payload.groupId,
      restart: payload.restart,
      errorType: payload.error.name,
      errorTypes,
    }),
  );

  void requestShutdown('consumer_crash', {
    error: payload.error,
  });
});

process.on('SIGINT', () => {
  void requestShutdown('SIGINT');
});

process.on('SIGTERM', () => {
  void requestShutdown('SIGTERM');
});

await lifecycle.start();

if (lifecycle.snapshot().state === 'running') {
  console.log(
    JSON.stringify({
      level: 'info',
      message: 'consumer_ready',
      topic,
      groupId,
      state: 'running',
      autoCommit: false,
      automaticRestart: false,
      persistence: 'postgresql',
      quarantine: 'postgresql',
    }),
  );
} else {
  await requestShutdown('startup_stopped');
}
