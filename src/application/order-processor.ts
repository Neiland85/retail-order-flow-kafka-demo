import { OrderCreatedSchema } from '../domain/order-event.js';
import type { OrderRepository, OrderWriteResult } from './order-repository.js';

export type OrderWritePolicy = (
  operation: () => Promise<OrderWriteResult>,
) => Promise<OrderWriteResult>;

export type ProcessingResult =
  | { status: 'processed'; eventId: string; orderId: string }
  | { status: 'duplicate'; eventId: string }
  | { status: 'rejected'; reason: string };

export class OrderProcessor {
  constructor(private readonly repository: OrderRepository) {}

  readonly metrics = {
    received: 0,
    processed: 0,
    rejected: 0,
    duplicates: 0,
    failed: 0,
  };

  async process(
    raw: unknown,
    writePolicy: OrderWritePolicy = (operation) => operation(),
  ): Promise<ProcessingResult> {
    this.metrics.received += 1;

    const parsed = OrderCreatedSchema.safeParse(raw);

    if (!parsed.success) {
      this.metrics.rejected += 1;

      return {
        status: 'rejected',
        reason: parsed.error.issues
          .map((issue) => `${issue.path.join('.')}: ${issue.message}`)
          .join('; '),
      };
    }

    const event = parsed.data;

    try {
      const result = await writePolicy(() => this.repository.save(event));

      if (result === 'duplicate') {
        this.metrics.duplicates += 1;

        return {
          status: 'duplicate',
          eventId: event.eventId,
        };
      }

      this.metrics.processed += 1;

      return {
        status: 'processed',
        eventId: event.eventId,
        orderId: event.data.orderId,
      };
    } catch (error) {
      this.metrics.failed += 1;
      throw error;
    }
  }
}
