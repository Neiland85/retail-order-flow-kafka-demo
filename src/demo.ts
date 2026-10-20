import { kafka, topic } from './infrastructure/kafka.js';

const producer = kafka.producer();

const validOrder = {
  eventId: 'evt-demo-001',
  eventType: 'OrderCreated',
  occurredAt: '2026-10-20T12:00:00.000Z',
  data: {
    orderId: 'ord-demo-001',
    customerId: 'customer-synthetic-001',
    currency: 'EUR',
    items: [
      {
        productId: 'sku-demo-001',
        quantity: 2,
        unitPriceCents: 1299,
      },
    ],
    totalCents: 2598,
  },
};

const invalidOrder = {
  eventId: 'evt-demo-invalid',
  eventType: 'OrderCreated',
  occurredAt: '2026-10-20T12:00:01.000Z',
  data: {
    orderId: 'ord-demo-invalid',
    customerId: 'customer-synthetic-002',
    currency: 'EUR',
    items: [],
    // Deliberately invalid: items must contain at least one item.
    totalCents: 0,
  },
};

try {
  await producer.connect();

  for (const event of [validOrder, invalidOrder, validOrder]) {
    await producer.send({
      topic,
      messages: [
        {
          key: event.eventId,
          value: JSON.stringify(event),
        },
      ],
    });

    console.log(
      JSON.stringify({
        level: 'info',
        message: 'event_published',
        topic,
        eventId: event.eventId,
      }),
    );
  }

  console.log('Demo events published.');
} catch (error) {
  console.error('Failed to publish demo events:', error);
  process.exitCode = 1;
} finally {
  await producer.disconnect().catch(() => undefined);
}
