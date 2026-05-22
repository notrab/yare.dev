/**
 * Basic example: one terminal-state intent, end to end.
 *
 * Spins up a Yare server on a random port, connects a client, fires the
 * `user.ping` intent, streams the single terminal frame back, then shuts
 * down. Demonstrates the round trip through every package in the stack.
 */

import { createClient } from '@yare/client';
import { intent, ref, state } from '@yare/core';
import { handler, serve } from '@yare/server';

const userPing = intent('user.ping')
  .input({ user: ref('User') })
  .states({
    pong: state({
      data: { user: ref('User') },
      terminal: true,
    }),
  })
  .initial('pong');

const userPingHandler = handler(userPing, {
  // Initial state is terminal, so no handler bodies needed.
});

async function main(): Promise<void> {
  const server = serve({ handlers: [userPingHandler], port: 0 });
  console.log(`Yare server listening on ws://${server.hostname}:${server.port}`);

  const client = createClient({ url: `ws://${server.hostname}:${server.port}` });
  await client.ready();

  const userId = userPing.input.user.parse('usr_42');
  const flow = client.intent(userPing).start({ user: userId });
  console.log(`Started ${userPing.name} as ${flow.intentId}`);

  for await (const frame of flow) {
    console.log(
      `  seq=${frame.seq} state=${frame.state} terminal=${frame.terminal} data=${JSON.stringify(frame.data)}`,
    );
  }

  client.close();
  await server.stop();
  console.log('done.');
}

main().catch((err: unknown) => {
  console.error(err);
  process.exit(1);
});
