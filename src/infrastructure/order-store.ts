import type { DatabaseSync } from 'node:sqlite';
import type { OrderCreated } from '../domain/order-event.js';

// The persisted business effect is the accepted order-event row itself.
// A single INSERT records its contents and enforces its idempotency key.
export class OrderStore {
  private readonly insert;
  private readonly lookup;

  constructor(
    db: DatabaseSync,
    private readonly topic: string,
  ) {
    db.exec(`
      PRAGMA busy_timeout = 5000;
      CREATE TABLE IF NOT EXISTS accepted_order_events (
        topic TEXT NOT NULL,
        event_id TEXT NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY (topic, event_id)
      );
    `);
    this.insert = db.prepare(`
      INSERT INTO accepted_order_events (topic, event_id, payload) VALUES (?, ?, ?)
      ON CONFLICT (topic, event_id) DO NOTHING
    `);
    this.lookup = db.prepare(
      'SELECT payload FROM accepted_order_events WHERE topic = ? AND event_id = ?',
    );
  }

  record(event: OrderCreated): 'inserted' | 'duplicate' | 'conflict' {
    // The schema parser constructs fields in schema order before this call.
    const payload = JSON.stringify(event);
    const result = this.insert.run(this.topic, event.eventId, payload);
    if (result.changes === 1) return 'inserted';

    const existing = this.lookup.get(this.topic, event.eventId);
    return existing?.payload === payload ? 'duplicate' : 'conflict';
  }
}
