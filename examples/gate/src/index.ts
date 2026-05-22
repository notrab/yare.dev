/**
 * Gate example: a Temporal-shaped intent that pauses on an external signal.
 *
 * The `expense.approve` intent enters `pending` and calls `waitFor('decision')`.
 * A separate piece of code (here, the client itself; in production, a webhook
 * receiver or admin panel) calls `notify(intentId, 'decision', { approved })`
 * to resolve the wait, and the handler transitions to a terminal state.
 *
 * This proves the model can express "wait for an external event" cleanly,
 * which is what workflow-shaped programs need.
 */

import { createClient } from '@yare/client';
import { intent, ref, state } from '@yare/core';
import { handler, serve } from '@yare/server';
import { z } from 'zod';

const expenseApprove = intent('expense.approve')
  .input({ requester: ref('User'), amountCents: z.number() })
  .states({
    pending: state({
      data: { requester: ref('User'), amountCents: z.number() },
      next: ['approved', 'rejected'],
    }),
    approved: state({
      data: { requester: ref('User'), amountCents: z.number(), approver: z.string() },
      terminal: true,
    }),
    rejected: state({
      data: { requester: ref('User'), amountCents: z.number(), reason: z.string() },
      terminal: true,
    }),
  })
  .initial('pending');

interface Decision {
  approved: boolean;
  approver?: string;
  reason?: string;
}

const expenseApproveHandler = handler(expenseApprove, {
  pending: async ({ input, waitFor, transition }) => {
    const decision = await waitFor<Decision>('decision', { timeoutMs: 5000 });
    if (decision.approved) {
      return transition('approved', {
        requester: input.requester,
        amountCents: input.amountCents,
        approver: decision.approver ?? 'unknown',
      });
    }
    return transition('rejected', {
      requester: input.requester,
      amountCents: input.amountCents,
      reason: decision.reason ?? 'unspecified',
    });
  },
});

async function main(): Promise<void> {
  const server = serve({ handlers: [expenseApproveHandler], port: 0 });
  const url = `ws://${server.hostname}:${server.port}`;
  console.log(`Yare server listening on ${url}\n`);

  const client = createClient({ url });
  await client.ready();

  const requester = expenseApprove.input.requester.parse('usr_jamie');
  const flow = client.intent(expenseApprove).start({ requester, amountCents: 42_00 });
  console.log(`Started ${expenseApprove.name} as ${flow.intentId}\n`);

  // Fire the approval after 200ms, simulating a manager clicking "Approve"
  // in some admin UI somewhere else.
  setTimeout(() => {
    console.log('  (out-of-band approval arrives)');
    client.notify(flow.intentId, 'decision', { approved: true, approver: 'finance-bot' });
  }, 200);

  for await (const frame of flow) {
    console.log(
      `  seq=${frame.seq} state=${frame.state.padEnd(9)} terminal=${frame.terminal ? 'T' : 'F'}  data=${JSON.stringify(frame.data)}`,
    );
  }

  client.close();
  await server.stop();
  console.log('\ndone.');
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
