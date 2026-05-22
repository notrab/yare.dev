/**
 * Reconnect example: `autoReconnect: true` keeps a long-running intent
 * alive across an underlying WebSocket drop. The client opens a new
 * socket and re-issues `resume(intentId, lastSeq)` for every
 * non-terminated flow.
 *
 * We inject a "chaotic" WebSocket subclass whose first instance closes
 * itself after 300ms. The first socket dies mid-stream; the client
 * reconnects and continues consuming frames without the caller noticing.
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
    await sleep(120);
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

  // Inject a WebSocket that drops itself once, simulating a network blip.
  let openCount = 0;
  class ChaoticWebSocket extends globalThis.WebSocket {
    constructor(target: string | URL, protocols?: string | string[]) {
      super(target, protocols);
      const isFirst = openCount++ === 0;
      if (isFirst) {
        this.addEventListener('open', () => {
          setTimeout(() => {
            console.log('\nchaos: closing the first socket\n');
            this.close();
          }, 350);
        });
      }
    }
  }

  const client = createClient({
    url,
    autoReconnect: true,
    reconnectDelayMs: 100,
    WebSocket: ChaoticWebSocket as typeof WebSocket,
  });
  await client.ready();

  const user = slowCount.input.user.parse('usr_42');
  const flow = client.intent(slowCount).start({ user, steps: 8 });
  console.log(`Started ${slowCount.name} as ${flow.intentId}`);

  for await (const frame of flow) {
    console.log(
      `  seq=${frame.seq} state=${frame.state.padEnd(8)} terminal=${frame.terminal ? 'T' : 'F'}  data=${JSON.stringify(frame.data)}`,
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
