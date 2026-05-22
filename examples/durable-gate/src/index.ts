/**
 * Durable gate example: a `waitFor`-shaped workflow survives a server
 * crash even when the matching `notify` arrived *before* the crash.
 *
 * The schema has a `preparing` state that runs a `sleep(500)` before
 * transitioning into `awaiting`, where the handler issues
 * `await waitFor('decision')`. The example proceeds as:
 *
 *   1. Server1 opens `./yare-gate.db`, starts the intent.
 *   2. ~100ms in, while the handler is still in `preparing.sleep(...)`,
 *      the client fires `notify('decision', { approved: true })`. No
 *      handler is in `waitFor` yet, so the notify is buffered *and
 *      persisted* to `intent_notifies`.
 *   3. Server1 crashes (server.stop, mid-sleep).
 *   4. Server2 opens the same database. It hydrates the buffered notify
 *      back into memory, then re-enters the handler at `preparing`.
 *   5. The new `preparing.sleep(500)` runs to completion, the handler
 *      transitions to `awaiting`, and the immediate `waitFor('decision')`
 *      finds the pre-restart notify in the buffer and resolves with its
 *      payload.
 *   6. Handler transitions to `approved` (terminal). Client B, attached
 *      via `resume(intentId)`, watches the whole arc.
 *
 * The key bit: only `intentId` and the SQLite file crossed the restart
 * boundary. The approval payload survived.
 */

import { unlinkSync } from 'node:fs';
import { createClient } from '@yare/client';
import { intent, ref, state } from '@yare/core';
import { handler, serve } from '@yare/server';
import { z } from 'zod';

const slowGate = intent('slow.gate')
  .input({ requester: ref('User') })
  .states({
    preparing: state({
      data: { requester: ref('User') },
      next: ['awaiting'],
    }),
    awaiting: state({
      data: { requester: ref('User') },
      next: ['approved', 'rejected'],
    }),
    approved: state({
      data: { requester: ref('User'), approver: z.string() },
      terminal: true,
    }),
    rejected: state({
      data: { requester: ref('User'), reason: z.string() },
      terminal: true,
    }),
  })
  .initial('preparing');

interface Decision {
  approved: boolean;
  approver?: string;
  reason?: string;
}

const slowGateHandler = handler(slowGate, {
  preparing: async ({ input, sleep, transition }) => {
    // Simulate any work the handler does before it's ready to accept a
    // decision. The notify can arrive at any point during this window.
    await sleep(500);
    return transition('awaiting', { requester: input.requester });
  },
  awaiting: async ({ input, waitFor, transition }) => {
    const decision = await waitFor<Decision>('decision');
    if (decision.approved) {
      return transition('approved', {
        requester: input.requester,
        approver: decision.approver ?? 'unknown',
      });
    }
    return transition('rejected', {
      requester: input.requester,
      reason: decision.reason ?? 'unspecified',
    });
  },
});

const DB_PATH = './yare-gate.db';

function cleanup(): void {
  for (const suffix of ['', '-wal', '-shm']) {
    try {
      unlinkSync(`${DB_PATH}${suffix}`);
    } catch {
      /* ignore */
    }
  }
}

async function main(): Promise<void> {
  cleanup();

  // ── Phase A: start, notify early, crash ─────────────────────────────────
  console.log('Phase A: server1 starts, notify arrives during preparing\n');
  const server1 = serve({ handlers: [slowGateHandler], port: 0, db: DB_PATH });
  const url1 = `ws://${server1.hostname}:${server1.port}`;

  const clientA = createClient({ url: url1 });
  await clientA.ready();

  const requester = slowGate.input.requester.parse('usr_jamie');
  const flowA = clientA.intent(slowGate).start({ requester });
  console.log(`A: started ${slowGate.name} as ${flowA.intentId}`);

  // Watch the first preparing frame arrive.
  const iteratorA = flowA[Symbol.asyncIterator]();
  const first = await iteratorA.next();
  if (!first.done) {
    console.log(
      `A: seq=${first.value.seq} state=${first.value.state} data=${JSON.stringify(first.value.data)}`,
    );
  }

  // 100ms in, handler is still inside preparing.sleep(500). Fire the
  // approval. It buffers (no waitFor yet) and gets persisted.
  await new Promise((r) => setTimeout(r, 100));
  console.log('A: notify("decision", { approved: true }) sent while handler is in preparing.sleep');
  clientA.notify(flowA.intentId, 'decision', { approved: true, approver: 'finance-bot' });

  // Give the notify a tick to land on the server.
  await new Promise((r) => setTimeout(r, 50));

  console.log('A: stopping server1 (simulating crash, before sleep finishes)\n');
  clientA.close();
  await server1.stop();
  await new Promise((r) => setTimeout(r, 50));

  // ── Phase B: server2 boots, resumes, consumes the persisted notify ─────
  console.log('Phase B: server2 opens the same database');
  const server2 = serve({ handlers: [slowGateHandler], port: 0, db: DB_PATH });
  const url2 = `ws://${server2.hostname}:${server2.port}`;

  const clientB = createClient({ url: url2 });
  await clientB.ready();

  console.log(`B: resuming ${flowA.intentId}\n`);
  const flowB = clientB.resume(slowGate, flowA.intentId);
  for await (const frame of flowB) {
    console.log(
      `B: seq=${frame.seq} state=${frame.state.padEnd(9)} terminal=${frame.terminal ? 'T' : 'F'}  data=${JSON.stringify(frame.data)}`,
    );
  }

  clientB.close();
  await server2.stop();
  cleanup();

  console.log('\ndone.');
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
