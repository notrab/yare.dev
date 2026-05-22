/**
 * Durable example: an intent survives a server "restart".
 *
 * Phase A:
 *   - Server1 opens `./yare-durable.db`, accepts the `slow.count` intent.
 *   - Client A starts the intent and consumes frames until ~halfway through.
 *   - We call `server1.stop()`. Internally that freezes the persisted log
 *     and aborts the in-memory handler so the rest of its sleep doesn't
 *     try to write more frames to the database.
 *
 * Phase B:
 *   - Server2 opens the SAME database file. On startup it finds an intent
 *     row with `status='running'` and re-enters its handler at the
 *     persisted current state.
 *   - Client B connects and `resume()`s by intentId. It replays history
 *     from the log, then keeps streaming as Server2 produces more frames,
 *     all the way to the terminal frame.
 *
 * The intent's full lifecycle is visible across both phases. The only
 * thing the second server knew was an `intent_id` and a SQLite file.
 */

import { unlinkSync } from 'node:fs';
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
  starting: ({ input, transition }) =>
    transition('counting', { user: input.user, step: 1, total: input.steps }),
  counting: async ({ data, transition, sleep }) => {
    await sleep(150);
    if (data.step >= data.total) {
      return transition('done', { user: data.user, total: data.total });
    }
    return transition('counting', { user: data.user, step: data.step + 1, total: data.total });
  },
});

const DB_PATH = './yare-durable.db';

async function main(): Promise<void> {
  // Start from a clean slate so re-running the example is deterministic.
  try {
    unlinkSync(DB_PATH);
  } catch {
    // not present, fine
  }

  // ── Phase A ──────────────────────────────────────────────────────────────
  console.log('Phase A: starting server1 with', DB_PATH);
  const server1 = serve({ handlers: [slowCountHandler], port: 0, db: DB_PATH });
  const url1 = `ws://${server1.hostname}:${server1.port}`;

  const clientA = createClient({ url: url1 });
  await clientA.ready();

  const user = slowCount.input.user.parse('usr_42');
  const flowA = clientA.intent(slowCount).start({ user, steps: 6 });
  console.log(`A: started ${slowCount.name} as ${flowA.intentId}`);

  let seen = 0;
  for await (const frame of flowA) {
    console.log(
      `A: seq=${frame.seq} state=${frame.state.padEnd(8)} data=${JSON.stringify(frame.data)}`,
    );
    seen++;
    if (seen >= 4) break;
  }

  clientA.close();
  console.log('\nA: stopping server1 (simulating crash)\n');
  await server1.stop();

  // Brief pause so the OS releases its handle on the WAL file.
  await new Promise((r) => setTimeout(r, 50));

  // ── Phase B ──────────────────────────────────────────────────────────────
  console.log('Phase B: starting server2 with the same database');
  const server2 = serve({ handlers: [slowCountHandler], port: 0, db: DB_PATH });
  const url2 = `ws://${server2.hostname}:${server2.port}`;

  const clientB = createClient({ url: url2 });
  await clientB.ready();

  console.log(`B: resuming ${flowA.intentId}`);
  const flowB = clientB.resume(slowCount, flowA.intentId);
  for await (const frame of flowB) {
    console.log(
      `B: seq=${frame.seq} state=${frame.state.padEnd(8)} terminal=${frame.terminal ? 'T' : 'F'}  data=${JSON.stringify(frame.data)}`,
    );
  }

  clientB.close();
  await server2.stop();

  // Tidy up the demo's database file.
  try {
    unlinkSync(DB_PATH);
  } catch {
    /* ignore */
  }
  try {
    unlinkSync(`${DB_PATH}-wal`);
  } catch {
    /* ignore */
  }
  try {
    unlinkSync(`${DB_PATH}-shm`);
  } catch {
    /* ignore */
  }

  console.log('\ndone.');
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
