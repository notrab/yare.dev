/**
 * Checkout example: multi-state intent with retries, suspension, and
 * terminal states, running end to end over the Yare wire.
 *
 * The handler mocks Stripe so the first two charge attempts fail with a
 * retriable error; the third succeeds. The frame stream the client sees is:
 *
 *   validating -> charging(1) -> retrying -> charging(2) -> retrying -> charging(3) -> complete
 *
 * Run with `bun run example:checkout`.
 */

import { createClient } from '@yare/client';
import { intent, ref, state } from '@yare/core';
import { handler, serve } from '@yare/server';
import { z } from 'zod';

export const checkoutComplete = intent('checkout.complete')
  .input({
    cart: ref('Cart'),
    payment: ref('PaymentMethod'),
    couponCode: z.string().optional(),
  })
  .states({
    validating: state({
      data: { cart: ref('Cart') },
      next: ['charging', 'failed'],
    }),
    charging: state({
      data: {
        cart: ref('Cart'),
        payment: ref('PaymentMethod'),
        attempt: z.number(),
      },
      next: ['complete', 'failed', 'retrying'],
    }),
    retrying: state({
      // Retrying carries the charging context forward so the next charging
      // transition has everything it needs. The plan's example was missing
      // these fields; see CLAUDE.md.
      data: {
        cart: ref('Cart'),
        payment: ref('PaymentMethod'),
        attempt: z.number(),
        reason: z.string(),
        nextAttemptAt: z.date(),
      },
      next: ['charging', 'failed'],
    }),
    complete: state({
      data: { order: ref('Order'), receipt: ref('Receipt') },
      terminal: true,
    }),
    failed: state({
      data: { reason: z.string(), recoverable: z.boolean() },
      terminal: true,
    }),
  })
  .initial('validating');

// ─── Mock services ──────────────────────────────────────────────────────────

const carts: Record<string, { items: number[] }> = {
  cart_8821: { items: [1, 2, 3] },
  cart_empty: { items: [] },
};

let chargeAttempts = 0;
function tryCharge():
  | { ok: true; receipt: string }
  | { ok: false; error: string; retriable: boolean } {
  chargeAttempts++;
  if (chargeAttempts < 3) {
    return { ok: false, error: 'card_declined_temporary', retriable: true };
  }
  return { ok: true, receipt: `rcpt_${chargeAttempts}` };
}

// ─── Handler ────────────────────────────────────────────────────────────────

const checkoutCompleteHandler = handler(checkoutComplete, {
  validating: ({ input, transition }) => {
    const cart = carts[input.cart as unknown as string];
    if (!cart || cart.items.length === 0) {
      return transition('failed', { reason: 'empty cart', recoverable: false });
    }
    return transition('charging', {
      cart: input.cart,
      payment: input.payment,
      attempt: 1,
    });
  },
  charging: ({ data, transition }) => {
    const result = tryCharge();
    if (result.ok) {
      const order = checkoutComplete.states.complete.data.order.parse(`ord_${result.receipt}`);
      const receipt = checkoutComplete.states.complete.data.receipt.parse(result.receipt);
      return transition('complete', { order, receipt });
    }
    if (result.retriable && data.attempt < 3) {
      return transition('retrying', {
        cart: data.cart,
        payment: data.payment,
        attempt: data.attempt,
        reason: result.error,
        nextAttemptAt: new Date(Date.now() + 50),
      });
    }
    return transition('failed', { reason: result.error, recoverable: false });
  },
  retrying: async ({ data, transition, sleep }) => {
    const delay = Math.max(0, data.nextAttemptAt.getTime() - Date.now());
    await sleep(delay);
    return transition('charging', {
      cart: data.cart,
      payment: data.payment,
      attempt: data.attempt + 1,
    });
  },
});

// ─── Wire it up ─────────────────────────────────────────────────────────────

async function main(): Promise<void> {
  const server = serve({ handlers: [checkoutCompleteHandler], port: 0 });
  console.log(`Yare server listening on ws://${server.hostname}:${server.port}`);

  const client = createClient({ url: `ws://${server.hostname}:${server.port}` });
  await client.ready();

  const input = {
    cart: checkoutComplete.input.cart.parse('cart_8821'),
    payment: checkoutComplete.input.payment.parse('pm_visa_4242'),
  };

  const flow = client.intent(checkoutComplete).start(input);
  console.log(`Started ${checkoutComplete.name} as ${flow.intentId}\n`);

  for await (const frame of flow) {
    const data = JSON.stringify(frame.data);
    console.log(
      `  seq=${String(frame.seq).padStart(2)} state=${frame.state.padEnd(11)} terminal=${frame.terminal ? 'T' : 'F'}  ${data}`,
    );
    if (frame.state === 'retrying') {
      const retryData = frame.data as { nextAttemptAt: Date };
      console.log(
        `        nextAttemptAt round-tripped as Date: ${retryData.nextAttemptAt instanceof Date}`,
      );
    }
  }

  client.close();
  await server.stop();
  console.log('\ndone.');
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
