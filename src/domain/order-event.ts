import { z } from 'zod';

const OrderItemSchema = z
  .object({
    productId: z.string().min(1),
    quantity: z.number().int().positive(),
    unitPriceCents: z.number().int().nonnegative(),
  })
  .strict();

export const OrderCreatedSchema = z
  .object({
    eventId: z.string().min(1),
    eventType: z.literal('OrderCreated'),
    occurredAt: z.string().datetime(),
    data: z
      .object({
        orderId: z.string().min(1),
        customerId: z.string().min(1),
        currency: z.literal('EUR'),
        items: z.array(OrderItemSchema).min(1),
        totalCents: z.number().int().nonnegative(),
      })
      .strict(),
  })
  .strict();

export type OrderCreated = z.infer<typeof OrderCreatedSchema>;
