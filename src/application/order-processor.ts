import { OrderCreatedSchema, type OrderCreated } from '../domain/order-event.js';

export type ProcessingResult =
  | { status: 'processed'; eventId: string; orderId: string }
  | { status: 'duplicate'; eventId: string }
  | { status: 'rejected'; reason: string };

export class OrderProcessor {
  private readonly processedEventIds = new Set<string>();

  readonly metrics = {
    received: 0,
    processed: 0,
    rejected: 0,
    duplicates: 0,
  };

  process(raw: unknown): ProcessingResult {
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

    const event: OrderCreated = parsed.data;

    if (this.processedEventIds.has(event.eventId)) {
      this.metrics.duplicates += 1;
      return { status: 'duplicate', eventId: event.eventId };
    }

    this.processedEventIds.add(event.eventId);
    this.metrics.processed += 1;

    return {
      status: 'processed',
      eventId: event.eventId,
      orderId: event.data.orderId,
    };
  }
}
