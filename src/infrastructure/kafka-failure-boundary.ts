import KafkaJS from 'kafkajs';

const { KafkaJSError, KafkaJSNonRetriableError } = KafkaJS;

export function withKafkaFailureBoundary<T>(
  handler: (payload: T) => Promise<void>,
): (payload: T) => Promise<void> {
  return async (payload) => {
    try {
      await handler(payload);
    } catch (error) {
      if (error instanceof KafkaJSError) {
        throw error;
      }

      const cause = error instanceof Error ? error : new Error('Non-Error application rejection');

      const failure = new KafkaJSNonRetriableError('Application message processing failed');

      Object.assign(failure, { cause });

      throw failure;
    }
  };
}
