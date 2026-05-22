/**
 * Cancel example: `flow.cancel()` aborts the handler's in-flight `sleep`
 * via the `AbortSignal` plumbed through the handler context.
 *
 * The handler asks for a 5-second sleep. The client cancels after 200ms.
 * Without AbortSignal we'd wait the full 5s; with it, the sleep rejects
 * immediately, the engine emits an error frame, and the flow throws.
 */

import { createClient } from '@yare/client';
import { intent, ref, state } from '@yare/core';
import { handler, serve } from '@yare/server';

const longTask = intent('long.task')
  .input({ user: ref('User') })
  .states({
    working: state({
      data: { user: ref('User') },
      next: ['done'],
    }),
    done: state({
      data: { user: ref('User') },
      terminal: true,
    }),
  })
  .initial('working');

const longTaskHandler = handler(longTask, {
  working: async ({ data, signal, sleep, transition }) => {
    const start = Date.now();
    console.log(`  handler: sleeping for 5_000ms (signal.aborted=${signal.aborted})`);
    try {
      await sleep(5_000);
    } catch (err) {
      console.log(
        `  handler: sleep rejected after ${Date.now() - start}ms: ${(err as Error).message}`,
      );
      throw err;
    }
    console.log(`  handler: completed sleep in ${Date.now() - start}ms`);
    return transition('done', { user: data.user });
  },
});

async function main(): Promise<void> {
  const server = serve({ handlers: [longTaskHandler], port: 0 });
  const url = `ws://${server.hostname}:${server.port}`;
  console.log(`Yare server listening on ${url}\n`);

  const client = createClient({ url });
  await client.ready();

  const user = longTask.input.user.parse('usr_42');
  const flow = client.intent(longTask).start({ user });
  console.log(`Started ${longTask.name} as ${flow.intentId}`);

  const cancelAfterMs = 200;
  setTimeout(() => {
    console.log(`\nclient: cancelling after ${cancelAfterMs}ms\n`);
    flow.cancel();
  }, cancelAfterMs);

  const start = Date.now();
  try {
    for await (const frame of flow) {
      console.log(
        `  frame: seq=${frame.seq} state=${frame.state} data=${JSON.stringify(frame.data)}`,
      );
    }
    console.log(`\nflow ended cleanly after ${Date.now() - start}ms.`);
  } catch (err) {
    console.log(`\nflow threw after ${Date.now() - start}ms: ${(err as Error).message}`);
  }

  // `flow.cancel()` marks the flow terminated locally and sends the cancel
  // message, but the message has to actually traverse the socket and be
  // processed by the engine. Give it a moment before tearing down, so we
  // can observe that the handler's sleep was actually aborted.
  await new Promise((r) => setTimeout(r, 200));

  client.close();
  await server.stop();
  console.log('done.');
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
