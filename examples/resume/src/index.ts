/**
 * Resume example: starts a long-running intent on client A, disconnects
 * mid-stream, then reattaches with client B via `resume(intentId, sinceSeq)`.
 *
 * Demonstrates:
 *   - Server-side execution keeps running after a socket disconnects.
 *   - The frame log replays everything after `sinceSeq` to the new client.
 *   - The terminal frame still arrives, on whichever socket is attached.
 */

import { createClient } from '@yare/client';
import { intent, ref, state } from '@yare/core';
import { handler, serve } from '@yare/server';
import { z } from 'zod';

const slowCount = intent('slow.count')
  .input({ user: ref('User'), steps: z.number() })
  .states({
    starting: state({
      data: { user: ref('User'), steps: z.number() },
      next: ['counting'],
    }),
    counting: state({
      data: { user: ref('User'), step: z.number(), total: z.number() },
      next: ['counting', 'done'],
    }),
    done: state({
      data: { user: ref('User'), total: z.number() },
      terminal: true,
    }),
  })
  .initial('starting');

const slowCountHandler = handler(slowCount, {
  starting: ({ input, transition }) => {
    return transition('counting', { user: input.user, step: 1, total: input.steps });
  },
  counting: async ({ data, transition, sleep }) => {
    await sleep(150);
    if (data.step >= data.total) {
      return transition('done', { user: data.user, total: data.total });
    }
    return transition('counting', { user: data.user, step: data.step + 1, total: data.total });
  },
});

async function main(): Promise<void> {
  const server = serve({ handlers: [slowCountHandler], port: 0 });
  const url = `ws://${server.hostname}:${server.port}`;
  console.log(`Yare server listening on ${url}\n`);

  // ── Client A: start the intent, drop after 3 frames ──
  const clientA = createClient({ url });
  await clientA.ready();

  const userId = slowCount.input.user.parse('usr_42');
  const flowA = clientA.intent(slowCount).start({ user: userId, steps: 6 });
  console.log(`A: started ${slowCount.name} as ${flowA.intentId}`);

  let lastSeq = -1;
  let count = 0;
  for await (const frame of flowA) {
    console.log(
      `A: seq=${frame.seq} state=${frame.state.padEnd(8)} data=${JSON.stringify(frame.data)}`,
    );
    lastSeq = frame.seq;
    count++;
    if (count === 3) {
      console.log(`A: --- disconnecting after ${count} frames ---\n`);
      break;
    }
  }
  clientA.close();

  // Give the server a moment to keep producing frames while no one's listening.
  await new Promise((r) => setTimeout(r, 300));

  // ── Client B: resume from where A left off ──
  const clientB = createClient({ url });
  await clientB.ready();
  console.log(`B: resuming ${flowA.intentId} since seq=${lastSeq}`);

  const flowB = clientB.resume(slowCount, flowA.intentId, lastSeq);
  for await (const frame of flowB) {
    console.log(
      `B: seq=${frame.seq} state=${frame.state.padEnd(8)} terminal=${frame.terminal ? 'T' : 'F'}  data=${JSON.stringify(frame.data)}`,
    );
  }

  clientB.close();
  await server.stop();
  console.log('\ndone.');
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
