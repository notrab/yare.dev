/**
 * @yare/client
 *
 * Framework-agnostic Yare client.
 *
 *   const client = createClient({ url: 'ws://localhost:3000' });
 *   await client.ready();
 *
 *   // Start a new intent:
 *   const flow = client.intent(checkoutComplete).start({ cart, payment });
 *
 *   // Reattach to an existing intent (after disconnect or in another tab):
 *   const flow = client.resume(checkoutComplete, intentId, lastSeq);
 *
 *   // Signal a waitFor() on the server:
 *   client.notify(intentId, 'approved', { approver: 'manager' });
 *
 * `Flow<S>` is an `AsyncIterable<FrameOf<S>>` with `cancel()` and `intentId`.
 *
 * Auto-reconnect:
 *   Pass `autoReconnect: true` to keep flows alive across socket drops. The
 *   client tracks each flow's last-seen `seq`, opens a new WebSocket on
 *   close, and re-issues a `resume(intentId, lastSeq)` for every flow that
 *   hasn't terminated.
 */

import { decode, encode } from '@yare/core';
import type { FrameOf, InputOf, IntentSchema } from '@yare/core';

// ─── Wire protocol (must mirror @yare/server) ───────────────────────────────

type StartMessage = { type: 'start'; intentId: string; schema: string; input: unknown };
type CancelMessage = { type: 'cancel'; intentId: string };
type ResumeMessage = { type: 'resume'; intentId: string; sinceSeq?: number };
type NotifyMessage = { type: 'notify'; intentId: string; eventName: string; payload?: unknown };
type ClientMessage = StartMessage | CancelMessage | ResumeMessage | NotifyMessage;

type FrameMessage = {
  type: 'frame';
  intentId: string;
  state: string;
  data: unknown;
  seq: number;
  terminal: boolean;
};
type ErrorMessage = { type: 'error'; intentId: string; message: string };
type ServerMessage = FrameMessage | ErrorMessage;

// ─── Flow ───────────────────────────────────────────────────────────────────

export interface Flow<S extends IntentSchema> extends AsyncIterable<FrameOf<S>> {
  readonly intentId: string;
  /** Highest `seq` this flow has received. -1 before any frame. */
  readonly lastSeq: number;
  cancel(): void;
}

class FlowImpl<S extends IntentSchema> implements Flow<S> {
  readonly intentId: string;
  lastSeq = -1;
  private buffer: FrameOf<S>[] = [];
  private error: Error | null = null;
  private waiter: (() => void) | null = null;
  private terminated = false;
  private readonly _cancel: () => void;

  constructor(intentId: string, cancel: () => void) {
    this.intentId = intentId;
    this._cancel = cancel;
  }

  push(frame: FrameOf<S>): void {
    if (this.terminated) return;
    if (frame.seq <= this.lastSeq) return; // dedupe replayed frames after reconnect
    this.lastSeq = frame.seq;
    this.buffer.push(frame);
    this.notify();
    if (frame.terminal) this.complete();
  }

  fail(message: string): void {
    if (this.terminated) return;
    this.error = new Error(message);
    this.complete();
  }

  cancel(): void {
    if (this.terminated) return;
    this._cancel();
    this.complete();
  }

  private complete(): void {
    this.terminated = true;
    this.notify();
  }

  private notify(): void {
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w();
    }
  }

  async *[Symbol.asyncIterator](): AsyncIterator<FrameOf<S>> {
    while (true) {
      while (this.buffer.length > 0) {
        const frame = this.buffer.shift();
        if (frame !== undefined) yield frame;
      }
      if (this.error) throw this.error;
      if (this.terminated) return;
      await new Promise<void>((resolve) => {
        this.waiter = resolve;
      });
    }
  }
}

// ─── Client ─────────────────────────────────────────────────────────────────

export type ClientState = 'connecting' | 'open' | 'reconnecting' | 'closed';

export interface Client {
  readonly state: ClientState;
  ready(): Promise<void>;
  intent<S extends IntentSchema>(schema: S): IntentInvoker<S>;
  /** Reattach to an existing intent. `sinceSeq` is the last frame the
   *  caller has already seen (defaults to -1, meaning replay everything). */
  resume<S extends IntentSchema>(schema: S, intentId: string, sinceSeq?: number): Flow<S>;
  /** Resolve a `waitFor(eventName)` on the server for `intentId`. */
  notify(intentId: string, eventName: string, payload?: unknown): void;
  close(): void;
}

export interface IntentInvoker<S extends IntentSchema> {
  start(input: InputOf<S>): Flow<S>;
}

export interface ClientOptions {
  url: string;
  WebSocket?: typeof WebSocket;
  generateIntentId?: () => string;
  /**
   * On unintentional socket close, open a new connection and re-issue
   * `resume(intentId, lastSeq)` for every flow that hasn't terminated.
   * Defaults to false (the flow throws on disconnect).
   */
  autoReconnect?: boolean;
  /** Delay between reconnect attempts when `autoReconnect: true`. Default 500ms. */
  reconnectDelayMs?: number;
}

function defaultIntentId(): string {
  const c = globalThis.crypto;
  if (c && typeof c.randomUUID === 'function') return c.randomUUID();
  return `in_${Math.random().toString(36).slice(2)}`;
}

class ClientImpl implements Client {
  state: ClientState = 'connecting';
  private ws!: WebSocket;
  private readonly flows = new Map<string, FlowImpl<IntentSchema>>();
  private outbox: string[] = [];
  private readyPromise!: Promise<void>;
  private readyResolve!: () => void;
  private readyReject!: (err: Error) => void;
  private readyDone = false;
  private intentionalClose = false;
  private readonly generateIntentId: () => string;
  private readonly WSCtor: typeof WebSocket;
  private readonly url: string;
  private readonly autoReconnect: boolean;
  private readonly reconnectDelayMs: number;

  constructor(options: ClientOptions) {
    this.generateIntentId = options.generateIntentId ?? defaultIntentId;
    const WS = options.WebSocket ?? globalThis.WebSocket;
    if (!WS) throw new Error('Yare client: no WebSocket constructor available.');
    this.WSCtor = WS;
    this.url = options.url;
    this.autoReconnect = options.autoReconnect ?? false;
    this.reconnectDelayMs = options.reconnectDelayMs ?? 500;

    this.resetReadyPromise();
    this.openSocket(false);
  }

  private resetReadyPromise(): void {
    this.readyDone = false;
    this.readyPromise = new Promise<void>((resolve, reject) => {
      this.readyResolve = () => {
        if (this.readyDone) return;
        this.readyDone = true;
        resolve();
      };
      this.readyReject = (err) => {
        if (this.readyDone) return;
        this.readyDone = true;
        reject(err);
      };
    });
  }

  private openSocket(isReconnect: boolean): void {
    this.ws = new this.WSCtor(this.url);

    this.ws.addEventListener('open', () => {
      this.state = 'open';

      // Re-issue resume for any active flows when reconnecting.
      if (isReconnect) {
        for (const [intentId, flow] of this.flows) {
          this.sendDirect({ type: 'resume', intentId, sinceSeq: flow.lastSeq });
        }
      }

      // Flush queued messages.
      const pending = this.outbox;
      this.outbox = [];
      for (const msg of pending) this.ws.send(msg);

      this.readyResolve();
    });

    this.ws.addEventListener('error', () => {
      if (this.state === 'connecting') {
        this.state = 'closed';
        this.readyReject(new Error('Yare client: connection failed.'));
      }
    });

    this.ws.addEventListener('message', (ev: MessageEvent) => {
      let msg: ServerMessage;
      try {
        const raw =
          typeof ev.data === 'string'
            ? ev.data
            : ev.data instanceof ArrayBuffer
              ? new TextDecoder().decode(ev.data)
              : String(ev.data);
        msg = decode<ServerMessage>(raw);
      } catch {
        return;
      }
      const flow = this.flows.get(msg.intentId);
      if (!flow) return;
      if (msg.type === 'frame') {
        flow.push({
          intentId: msg.intentId,
          state: msg.state,
          data: msg.data,
          seq: msg.seq,
          terminal: msg.terminal,
        } as FrameOf<IntentSchema>);
        if (msg.terminal) this.flows.delete(msg.intentId);
      } else {
        flow.fail(msg.message);
        this.flows.delete(msg.intentId);
      }
    });

    this.ws.addEventListener('close', () => {
      if (this.intentionalClose) {
        this.state = 'closed';
        for (const flow of this.flows.values()) flow.fail('Yare client: connection closed.');
        this.flows.clear();
        return;
      }

      if (this.autoReconnect && this.flows.size > 0) {
        this.state = 'reconnecting';
        this.resetReadyPromise();
        setTimeout(() => {
          // Bail if close() was called while we were waiting to reconnect.
          if (this.intentionalClose) return;
          this.openSocket(true);
        }, this.reconnectDelayMs);
        return;
      }

      // No reconnect → terminate flows.
      this.state = 'closed';
      for (const flow of this.flows.values()) flow.fail('Yare client: connection closed.');
      this.flows.clear();
    });
  }

  ready(): Promise<void> {
    return this.readyPromise;
  }

  intent<S extends IntentSchema>(schema: S): IntentInvoker<S> {
    return {
      start: (input: InputOf<S>): Flow<S> => {
        const intentId = this.generateIntentId();
        const flow = new FlowImpl<S>(intentId, () => {
          this.send({ type: 'cancel', intentId });
        });
        this.flows.set(intentId, flow as unknown as FlowImpl<IntentSchema>);
        this.send({ type: 'start', intentId, schema: schema.name, input });
        return flow;
      },
    };
  }

  resume<S extends IntentSchema>(schema: S, intentId: string, sinceSeq?: number): Flow<S> {
    void schema;
    const flow = new FlowImpl<S>(intentId, () => {
      this.send({ type: 'cancel', intentId });
    });
    if (sinceSeq !== undefined && sinceSeq >= 0) flow.lastSeq = sinceSeq;
    this.flows.set(intentId, flow as unknown as FlowImpl<IntentSchema>);
    this.send({ type: 'resume', intentId, sinceSeq });
    return flow;
  }

  notify(intentId: string, eventName: string, payload?: unknown): void {
    this.send({ type: 'notify', intentId, eventName, payload });
  }

  close(): void {
    this.intentionalClose = true;
    this.ws.close();
  }

  private send(msg: ClientMessage): void {
    const serialized = encode(msg);
    if (this.state === 'open') {
      this.ws.send(serialized);
    } else {
      this.outbox.push(serialized);
    }
  }

  private sendDirect(msg: ClientMessage): void {
    // Used during the reconnect-open handler to send before flushing the
    // outbox. The socket is open, so we bypass the queue check.
    this.ws.send(encode(msg));
  }
}

export function createClient(options: ClientOptions): Client {
  return new ClientImpl(options);
}
