import type { OrderCreated } from '../domain/order-event.js';

export type OrderWriteResult = 'processed' | 'duplicate';

export interface OrderRepository {
  save(event: OrderCreated): Promise<OrderWriteResult>;
}

export class EventIdentityConflictError extends Error {
  constructor(readonly eventId: string) {
    super(`Conflicting payload for event ID: ${eventId}`);
    this.name = 'EventIdentityConflictError';
  }
}
