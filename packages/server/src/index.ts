/**
 * @yare/server
 *
 * Handler runtime + WebSocket transport for Yare intents.
 *
 *   const checkoutHandler = handler(checkoutSchema, {
 *     validating: async ({ input, transition }) => transition('charging', { ... }),
 *     charging:   async ({ data, transition })  => ...,
 *     retrying:   async ({ data, transition, sleep }) => ...,
 *   });
 *
 *   const server = serve({ handlers: [checkoutHandler], port: 0 });
 *   // …or persist everything to SQLite so intents survive process restart:
 *   const server = serve({ handlers: [checkoutHandler], port: 0, db: './yare.db' });
 *
 * Execution model:
 *   - On `start`, the engine emits the initial state's frame (data picked
 *     from input by field-name match), then runs that state's handler.
 *   - Handler returns `transition(state, data)`. Engine emits a frame for
 *     the new state, then runs its handler. Repeats until terminal.
 *
 * Per-intent frame log:
 *   - Every emitted frame (and any error) is appended to a `FrameLog` keyed
 *     by intentId. Sockets subscribe to the log; on socket close they
 *     unsubscribe but the execution keeps running.
 *   - `resume(intentId, sinceSeq?)` reattaches a new socket: the server
 *     replays frames after `sinceSeq` and forwards anything emitted next.
 *
 * Durability (opt-in via `db`):
 *   - Frame log + per-intent state (current state + data) are written to
 *     SQLite at every emit/transition.
 *   - On server startup, intents with `status='running'` are re-entered at
 *     their persisted current state. Handlers restart from the *beginning*
 *     of that state, so sleep/waitFor restart. Transitions are the atomic
 *     checkpoint; handler bodies should therefore be idempotent within a
 *     state, or use deterministic IDs to dedupe side effects.
 *
 * Handler context provides:
 *   - input, data: typed from the schema
 *   - transition(state, data): advance the machine
 *   - signal: an AbortSignal that fires when the intent is cancelled
 *   - sleep(ms): abortable in-process delay
 *   - waitFor(eventName, opts?): abortable; resolves when `notify(...)`
 *     fires that name (in-process or via the wire)
 *
 * Durable waits / notifies:
 *   - Pending `waitFor` registrations themselves are not persisted. On
 *     restart the handler re-enters its state and re-issues the call, so
 *     the registration recreates itself.
 *   - Notifies that arrive *before* a matching `waitFor` ARE persisted (to
 *     `intent_notifies`) and replayed into the in-memory buffer at startup.
 *     So an out-of-band approval that arrives during a server crash isn't
 *     lost: the new server picks it up and the resumed handler's `waitFor`
 *     consumes it.
 *
 * Scaffold limitations (see CLAUDE.md):
 *   - No backpressure or batching on the wire.
 *   - Notifies that have *already been consumed* by a waitFor whose
 *     transition didn't commit (handler crashed between unblock and
 *     emit) are gone. That's the "needs another notify on restart" case;
 *     fixing it requires checkpointing within a handler step.
 */

import { Database } from 'bun:sqlite';
import { decode, encode } from '@yare/core';
import type {
  InputOf,
  IntentSchema,
  Shape,
  StateConfig,
  StateDataOf,
  StateNamesOf,
} from '@yare/core';

// Cap on `notify(...)` calls buffered per intent waiting for a future
// `waitFor(...)` registration. Bounds the leak for long-lived intents.
const MAX_BUFFERED_NOTIFIES_PER_INTENT = 256;

// ─── Handler-side types ─────────────────────────────────────────────────────

type NextStatesOf<
  S extends IntentSchema,
  K extends StateNamesOf<S>,
> = S['states'][K] extends StateConfig<Shape, infer N extends string, boolean> ? N : never;

export interface Transition<TTo extends string = string, TData = unknown> {
  readonly __yareTransition: true;
  readonly to: TTo;
  readonly data: TData;
}

export type TransitionFn<S extends IntentSchema, K extends StateNamesOf<S>> = <
  TTo extends NextStatesOf<S, K> & StateNamesOf<S>,
>(
  to: TTo,
  data: StateDataOf<S, TTo>,
) => Transition<TTo, StateDataOf<S, TTo>>;

export type WaitForFn = <T = unknown>(
  eventName: string,
  opts?: { timeoutMs?: number },
) => Promise<T>;

export interface HandlerContext<S extends IntentSchema, K extends StateNamesOf<S>> {
  readonly intentId: string;
  readonly input: InputOf<S>;
  readonly data: StateDataOf<S, K>;
  /** Aborts when the intent is cancelled. Pass to `fetch()`, `Bun.spawn()`, etc. */
  readonly signal: AbortSignal;
  readonly transition: TransitionFn<S, K>;
  readonly sleep: (ms: number) => Promise<void>;
  readonly waitFor: WaitForFn;
}

export type HandlerFn<S extends IntentSchema, K extends StateNamesOf<S>> = (
  ctx: HandlerContext<S, K>,
) => Transition<NextStatesOf<S, K>, unknown> | Promise<Transition<NextStatesOf<S, K>, unknown>>;

export type HandlerMap<S extends IntentSchema> = {
  [K in StateNamesOf<S>]?: HandlerFn<S, K>;
};

export interface IntentHandler {
  readonly schema: IntentSchema;
  readonly handlers: Readonly<Record<string, ((ctx: never) => unknown) | undefined>>;
  readonly __yareHandler: true;
}

export function handler<S extends IntentSchema>(schema: S, handlers: HandlerMap<S>): IntentHandler {
  for (const [stateName, cfg] of Object.entries(schema.states as Record<string, StateConfig>)) {
    if (cfg.terminal) continue;
    if (!(handlers as Record<string, unknown>)[stateName]) {
      throw new Error(
        `Yare handler(${schema.name}): non-terminal state "${stateName}" has no handler.`,
      );
    }
  }
  return {
    schema,
    handlers: handlers as Readonly<Record<string, ((ctx: never) => unknown) | undefined>>,
    __yareHandler: true,
  };
}

// ─── Wire protocol (must mirror @yare/client) ───────────────────────────────

type StartMessage = { readonly type: 'start'; intentId: string; schema: string; input: unknown };
type CancelMessage = { readonly type: 'cancel'; intentId: string };
type ResumeMessage = { readonly type: 'resume'; intentId: string; sinceSeq?: number };
type NotifyMessage = {
  readonly type: 'notify';
  intentId: string;
  eventName: string;
  payload?: unknown;
};
type ClientMessage = StartMessage | CancelMessage | ResumeMessage | NotifyMessage;

type FrameMessage = {
  readonly type: 'frame';
  intentId: string;
  state: string;
  data: unknown;
  seq: number;
  terminal: boolean;
};
type ErrorMessage = {
  readonly type: 'error';
  intentId: string;
  message: string;
  /** Sequence slot for log ordering, set when emitted by the engine. */
  seq?: number;
};
type ServerMessage = FrameMessage | ErrorMessage;

type Subscriber = (msg: ServerMessage) => void;

// ─── Durable storage ────────────────────────────────────────────────────────

interface PersistedIntent {
  readonly intentId: string;
  readonly schemaName: string;
  readonly input: Record<string, unknown>;
  readonly currentState: string;
  readonly currentData: Record<string, unknown>;
  readonly lastSeq: number;
}

interface PersistedNotify {
  readonly id: number;
  readonly intentId: string;
  readonly eventName: string;
  readonly payload: unknown;
}

interface Storage {
  saveStart(
    intentId: string,
    schemaName: string,
    input: unknown,
    initialState: string,
    initialData: unknown,
  ): void;
  saveFrame(msg: FrameMessage): void;
  saveError(msg: ErrorMessage & { seq: number }): void;
  loadHistory(intentId: string): ServerMessage[];
  loadRunning(): PersistedIntent[];
  saveNotify(intentId: string, eventName: string, payload: unknown): number;
  deleteNotify(id: number): void;
  loadNotifies(): PersistedNotify[];
  clearNotifies(intentId: string): void;
  close(): void;
}

function makeSqliteStorage(path: string): Storage {
  const db = new Database(path);
  db.run('PRAGMA journal_mode = WAL;');
  db.run(`
    CREATE TABLE IF NOT EXISTS intent_state (
      intent_id    TEXT PRIMARY KEY,
      schema_name  TEXT NOT NULL,
      input        TEXT NOT NULL,
      current_state TEXT NOT NULL,
      current_data TEXT NOT NULL,
      last_seq     INTEGER NOT NULL DEFAULT -1,
      status       TEXT NOT NULL DEFAULT 'running'
    );
  `);
  db.run(`
    CREATE TABLE IF NOT EXISTS intent_log (
      intent_id TEXT NOT NULL,
      seq       INTEGER NOT NULL,
      payload   TEXT NOT NULL,
      PRIMARY KEY (intent_id, seq)
    );
  `);
  db.run(`
    CREATE TABLE IF NOT EXISTS intent_notifies (
      id         INTEGER PRIMARY KEY AUTOINCREMENT,
      intent_id  TEXT NOT NULL,
      event_name TEXT NOT NULL,
      payload    TEXT NOT NULL,
      arrived_at INTEGER NOT NULL
    );
  `);
  db.run('CREATE INDEX IF NOT EXISTS intent_notifies_by_intent ON intent_notifies(intent_id);');

  return {
    saveStart(intentId, schemaName, input, initialState, initialData) {
      db.run(
        `INSERT OR REPLACE INTO intent_state
           (intent_id, schema_name, input, current_state, current_data, last_seq, status)
         VALUES (?, ?, ?, ?, ?, -1, 'running')`,
        [intentId, schemaName, encode(input), initialState, encode(initialData)],
      );
    },
    saveFrame(msg) {
      const status = msg.terminal ? 'finished' : 'running';
      db.run('INSERT OR REPLACE INTO intent_log (intent_id, seq, payload) VALUES (?, ?, ?)', [
        msg.intentId,
        msg.seq,
        encode(msg),
      ]);
      db.run(
        `UPDATE intent_state
           SET current_state = ?, current_data = ?, last_seq = ?, status = ?
         WHERE intent_id = ?`,
        [msg.state, encode(msg.data), msg.seq, status, msg.intentId],
      );
    },
    saveError(msg) {
      db.run('INSERT OR REPLACE INTO intent_log (intent_id, seq, payload) VALUES (?, ?, ?)', [
        msg.intentId,
        msg.seq,
        encode(msg),
      ]);
      db.run(`UPDATE intent_state SET status = 'errored', last_seq = ? WHERE intent_id = ?`, [
        msg.seq,
        msg.intentId,
      ]);
    },
    loadHistory(intentId) {
      const rows = db
        .query('SELECT payload FROM intent_log WHERE intent_id = ? ORDER BY seq ASC')
        .all(intentId) as { payload: string }[];
      return rows.map((r) => decode<ServerMessage>(r.payload));
    },
    loadRunning() {
      const rows = db.query(`SELECT * FROM intent_state WHERE status = 'running'`).all() as Array<{
        intent_id: string;
        schema_name: string;
        input: string;
        current_state: string;
        current_data: string;
        last_seq: number;
      }>;
      return rows.map((r) => ({
        intentId: r.intent_id,
        schemaName: r.schema_name,
        input: decode<Record<string, unknown>>(r.input),
        currentState: r.current_state,
        currentData: decode<Record<string, unknown>>(r.current_data),
        lastSeq: r.last_seq,
      }));
    },
    saveNotify(intentId, eventName, payload) {
      const result = db.run(
        'INSERT INTO intent_notifies (intent_id, event_name, payload, arrived_at) VALUES (?, ?, ?, ?)',
        [intentId, eventName, encode(payload), Date.now()],
      );
      return Number(result.lastInsertRowid);
    },
    deleteNotify(id) {
      db.run('DELETE FROM intent_notifies WHERE id = ?', [id]);
    },
    loadNotifies() {
      const rows = db
        .query('SELECT id, intent_id, event_name, payload FROM intent_notifies ORDER BY id ASC')
        .all() as Array<{ id: number; intent_id: string; event_name: string; payload: string }>;
      return rows.map((r) => ({
        id: r.id,
        intentId: r.intent_id,
        eventName: r.event_name,
        payload: decode<unknown>(r.payload),
      }));
    },
    clearNotifies(intentId) {
      db.run('DELETE FROM intent_notifies WHERE intent_id = ?', [intentId]);
    },
    close() {
      db.close();
    },
  };
}

// ─── Frame log: per-intent fan-out ──────────────────────────────────────────

interface FrameLog {
  readonly intentId: string;
  history: ServerMessage[];
  subscribers: Set<Subscriber>;
  finished: boolean;
  /** When true, `appendToLog` is a no-op. Used by `server.stop()` to keep
   * orphaned in-memory handlers (whose `sleep` is mid-flight) from writing
   * more frames to the persisted log after shutdown. */
  stopped: boolean;
  /** Optional callback to persist each emitted message. */
  persist?: (msg: ServerMessage) => void;
}

function appendToLog(log: FrameLog, msg: ServerMessage): void {
  if (log.stopped) return;
  log.history.push(msg);
  if ((msg.type === 'frame' && msg.terminal) || msg.type === 'error') {
    log.finished = true;
  }
  log.persist?.(msg);
  for (const sub of log.subscribers) sub(msg);
}

function replayLog(log: FrameLog, sub: Subscriber, sinceSeq: number): void {
  for (const msg of log.history) {
    if (msg.type === 'frame' && msg.seq <= sinceSeq) continue;
    if (msg.type === 'error' && msg.seq !== undefined && msg.seq <= sinceSeq) continue;
    sub(msg);
  }
}

// ─── Pending waits: for waitFor / notify ────────────────────────────────────

interface PendingWait {
  readonly intentId: string;
  readonly eventName: string;
  resolve(payload: unknown): void;
  reject(err: Error): void;
  timer?: ReturnType<typeof setTimeout>;
  abortListener?: () => void;
}

interface BufferedNotify {
  /** Row id in `intent_notifies` when persisted; null in in-memory mode. */
  readonly persistedId: number | null;
  readonly eventName: string;
  readonly payload: unknown;
}

// ─── Execution engine ───────────────────────────────────────────────────────

interface ExecutionRecord {
  readonly intentId: string;
  readonly controller: AbortController;
}

function makeTransition<TTo extends string, TData>(to: TTo, data: TData): Transition<TTo, TData> {
  return { __yareTransition: true, to, data };
}

function isTransition(value: unknown): value is Transition {
  return (
    typeof value === 'object' &&
    value !== null &&
    '__yareTransition' in value &&
    (value as Transition).__yareTransition === true
  );
}

function pickInitialData(
  initialShape: Shape,
  input: Record<string, unknown>,
): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(initialShape)) {
    if (key in input) out[key] = input[key];
  }
  return out;
}

class CancelledError extends Error {
  constructor() {
    super('Yare: intent cancelled.');
    this.name = 'CancelledError';
  }
}

function makeSleep(signal: AbortSignal): (ms: number) => Promise<void> {
  return (ms: number) =>
    new Promise<void>((resolve, reject) => {
      if (signal.aborted) {
        reject(new CancelledError());
        return;
      }
      const onAbort = () => {
        clearTimeout(timer);
        reject(new CancelledError());
      };
      const timer = setTimeout(() => {
        signal.removeEventListener('abort', onAbort);
        resolve();
      }, ms);
      signal.addEventListener('abort', onAbort, { once: true });
    });
}

interface RuntimeServices {
  readonly registerWait: (wait: PendingWait) => void;
  readonly removeWait: (wait: PendingWait) => void;
  readonly consumeBuffered: (intentId: string, eventName: string) => BufferedNotify | undefined;
  readonly clearWaits: (intentId: string) => void;
}

interface RunIntentStart {
  /** 'new': emit initial frame then run handler. 'resumed': skip the
   * initial frame (already in the log) and run the handler for `state`. */
  readonly kind: 'new' | 'resumed';
  readonly state: string;
  readonly data: Record<string, unknown>;
  readonly seq: number;
}

async function runIntent(
  intent: IntentHandler,
  intentId: string,
  exec: ExecutionRecord,
  input: Record<string, unknown>,
  log: FrameLog,
  svc: RuntimeServices,
  startFrom: RunIntentStart,
): Promise<void> {
  const { schema, handlers } = intent;
  const states = schema.states as Record<string, StateConfig>;
  const signal = exec.controller.signal;

  const sleep = makeSleep(signal);

  const waitFor: WaitForFn = <T = unknown>(
    eventName: string,
    opts?: { timeoutMs?: number },
  ): Promise<T> => {
    if (signal.aborted) return Promise.reject(new CancelledError());

    const buffered = svc.consumeBuffered(intentId, eventName);
    if (buffered) return Promise.resolve(buffered.payload as T);

    return new Promise<T>((resolve, reject) => {
      const wait: PendingWait = {
        intentId,
        eventName,
        resolve: (payload) => {
          cleanup();
          resolve(payload as T);
        },
        reject: (err) => {
          cleanup();
          reject(err);
        },
      };

      const onAbort = () => {
        svc.removeWait(wait);
        wait.reject(new CancelledError());
      };
      wait.abortListener = onAbort;
      signal.addEventListener('abort', onAbort, { once: true });

      if (opts?.timeoutMs && opts.timeoutMs > 0) {
        wait.timer = setTimeout(() => {
          svc.removeWait(wait);
          wait.reject(
            new Error(`Yare waitFor("${eventName}") timed out after ${opts.timeoutMs}ms.`),
          );
        }, opts.timeoutMs);
      }

      const cleanup = () => {
        signal.removeEventListener('abort', onAbort);
        if (wait.timer) clearTimeout(wait.timer);
      };

      svc.registerWait(wait);
    });
  };

  let seq = startFrom.seq;
  let currentState = startFrom.state;
  let currentData: Record<string, unknown> = startFrom.data;
  let firstIteration = true;

  try {
    while (!signal.aborted) {
      const cfg = states[currentState];

      // Fresh starts emit the initial frame; resumed runs skip it (it's
      // already in the log/db). Both paths emit frames for every subsequent
      // state.
      const shouldEmit = !(firstIteration && startFrom.kind === 'resumed');
      if (shouldEmit) {
        appendToLog(log, {
          type: 'frame',
          intentId,
          state: currentState,
          data: currentData,
          seq: seq++,
          terminal: cfg.terminal === true,
        });
        if (cfg.terminal) return;
      } else if (cfg.terminal) {
        // Shouldn't reach this: resumed terminal states would have
        // status='finished' and wouldn't be re-entered. Guard anyway.
        return;
      }
      firstIteration = false;

      const hFn = (handlers as Record<string, ((ctx: unknown) => unknown) | undefined>)[
        currentState
      ];
      if (!hFn) {
        appendToLog(log, {
          type: 'error',
          intentId,
          message: `No handler for state "${currentState}".`,
          seq: seq++,
        });
        return;
      }

      let result: unknown;
      try {
        result = await hFn({
          intentId,
          input,
          data: currentData,
          signal,
          transition: makeTransition,
          sleep,
          waitFor,
        });
      } catch (err) {
        if (err instanceof CancelledError || signal.aborted) {
          appendToLog(log, {
            type: 'error',
            intentId,
            message: 'Yare: intent cancelled.',
            seq: seq++,
          });
          return;
        }
        appendToLog(log, {
          type: 'error',
          intentId,
          message: err instanceof Error ? err.message : String(err),
          seq: seq++,
        });
        return;
      }

      if (signal.aborted) return;

      if (!isTransition(result)) {
        appendToLog(log, {
          type: 'error',
          intentId,
          message: `Handler for "${currentState}" did not return a transition.`,
          seq: seq++,
        });
        return;
      }

      const allowedNext = cfg.next ?? [];
      if (!allowedNext.includes(result.to)) {
        appendToLog(log, {
          type: 'error',
          intentId,
          message: `Handler for "${currentState}" returned invalid transition to "${result.to}". Allowed: ${allowedNext.join(', ') || '(none)'}.`,
          seq: seq++,
        });
        return;
      }

      currentState = result.to;
      currentData = (result.data ?? {}) as Record<string, unknown>;
    }
  } finally {
    svc.clearWaits(intentId);
  }
}

// ─── Transport ──────────────────────────────────────────────────────────────

export interface ServeOptions {
  readonly handlers: readonly IntentHandler[];
  readonly port?: number;
  readonly hostname?: string;
  /**
   * Optional SQLite file path. When set, the frame log and per-intent
   * state are persisted on every emit; on startup, intents with
   * `status='running'` are re-entered at their persisted current state.
   * Use `':memory:'` for an ephemeral in-process database.
   */
  readonly db?: string;
}

export interface YareServer {
  readonly port: number;
  readonly hostname: string;
  notify(intentId: string, eventName: string, payload?: unknown): boolean;
  cancel(intentId: string): boolean;
  stop(closeActive?: boolean): Promise<void>;
}

interface SocketData {
  subscriptions: Map<string, Subscriber>;
}

export function serve(options: ServeOptions): YareServer {
  const handlerMap = new Map<string, IntentHandler>();
  for (const h of options.handlers) {
    if (handlerMap.has(h.schema.name)) {
      throw new Error(`Yare serve(): duplicate handler for intent "${h.schema.name}".`);
    }
    handlerMap.set(h.schema.name, h);
  }

  const storage: Storage | null = options.db ? makeSqliteStorage(options.db) : null;

  const executions = new Map<string, ExecutionRecord>();
  const logs = new Map<string, FrameLog>();
  const pendingWaits = new Map<string, PendingWait[]>();
  const bufferedNotifies = new Map<string, BufferedNotify[]>();

  function makeFrameLog(intentId: string, seedHistory: ServerMessage[] = []): FrameLog {
    const log: FrameLog = {
      intentId,
      history: [...seedHistory],
      subscribers: new Set(),
      finished: seedHistory.some((m) => (m.type === 'frame' && m.terminal) || m.type === 'error'),
      stopped: false,
    };
    if (storage) {
      log.persist = (msg) => {
        if (msg.type === 'frame') storage.saveFrame(msg);
        else if (msg.seq !== undefined) storage.saveError(msg as ErrorMessage & { seq: number });
      };
    }
    return log;
  }

  function notify(intentId: string, eventName: string, payload?: unknown): boolean {
    const list = pendingWaits.get(intentId);
    if (list) {
      const idx = list.findIndex((w) => w.eventName === eventName);
      if (idx >= 0) {
        const wait = list[idx];
        if (!wait) return false;
        list.splice(idx, 1);
        wait.resolve(payload);
        return true;
      }
    }
    const buf = bufferedNotifies.get(intentId) ?? [];
    if (buf.length >= MAX_BUFFERED_NOTIFIES_PER_INTENT) {
      const evicted = buf.shift();
      if (evicted?.persistedId != null) storage?.deleteNotify(evicted.persistedId);
    }
    const persistedId = storage ? storage.saveNotify(intentId, eventName, payload) : null;
    buf.push({ persistedId, eventName, payload });
    bufferedNotifies.set(intentId, buf);
    return false;
  }

  function cancel(intentId: string): boolean {
    const exec = executions.get(intentId);
    if (!exec) return false;
    exec.controller.abort();
    return true;
  }

  const svc: RuntimeServices = {
    registerWait(wait) {
      const list = pendingWaits.get(wait.intentId) ?? [];
      list.push(wait);
      pendingWaits.set(wait.intentId, list);
    },
    removeWait(wait) {
      const list = pendingWaits.get(wait.intentId);
      if (!list) return;
      const idx = list.indexOf(wait);
      if (idx >= 0) list.splice(idx, 1);
    },
    consumeBuffered(intentId, eventName) {
      const buf = bufferedNotifies.get(intentId);
      if (!buf) return undefined;
      const idx = buf.findIndex((n) => n.eventName === eventName);
      if (idx < 0) return undefined;
      const n = buf[idx];
      buf.splice(idx, 1);
      if (buf.length === 0) bufferedNotifies.delete(intentId);
      if (n?.persistedId != null) storage?.deleteNotify(n.persistedId);
      return n;
    },
    clearWaits(intentId) {
      const list = pendingWaits.get(intentId);
      if (list) {
        for (const wait of list) {
          if (wait.timer) clearTimeout(wait.timer);
        }
        pendingWaits.delete(intentId);
      }
      bufferedNotifies.delete(intentId);
      storage?.clearNotifies(intentId);
    },
  };

  // ── Hydrate buffered notifies from the database first, so that any
  //    resumed handler's `waitFor` immediately consumes the pre-restart
  //    notify rather than re-waiting indefinitely.
  if (storage) {
    for (const n of storage.loadNotifies()) {
      const buf = bufferedNotifies.get(n.intentId) ?? [];
      buf.push({ persistedId: n.id, eventName: n.eventName, payload: n.payload });
      bufferedNotifies.set(n.intentId, buf);
    }
  }

  // ── Resume any intents persisted in `running` state. We do this before
  //    accepting connections so a `resume` message arriving immediately
  //    after server start finds a populated log.
  if (storage) {
    for (const row of storage.loadRunning()) {
      const intent = handlerMap.get(row.schemaName);
      if (!intent) {
        // No handler registered for this schema in the current process.
        // Skip; the log stays on disk for later.
        continue;
      }
      const history = storage.loadHistory(row.intentId);
      const log = makeFrameLog(row.intentId, history);
      logs.set(row.intentId, log);

      const exec: ExecutionRecord = {
        intentId: row.intentId,
        controller: new AbortController(),
      };
      executions.set(row.intentId, exec);

      runIntent(intent, row.intentId, exec, row.input, log, svc, {
        kind: 'resumed',
        state: row.currentState,
        data: row.currentData,
        seq: row.lastSeq + 1,
      }).catch((err: unknown) => {
        appendToLog(log, {
          type: 'error',
          intentId: row.intentId,
          message: err instanceof Error ? err.message : String(err),
          seq: log.history.length,
        });
      });
    }
  }

  const server = Bun.serve<SocketData>({
    port: options.port ?? 0,
    hostname: options.hostname,
    fetch(req, srv) {
      const upgraded = srv.upgrade(req, {
        data: { subscriptions: new Map<string, Subscriber>() },
      });
      if (upgraded) return undefined;
      return new Response('Yare server (WebSocket required)', { status: 426 });
    },
    websocket: {
      message(ws, raw) {
        let msg: ClientMessage;
        try {
          msg = decode<ClientMessage>(typeof raw === 'string' ? raw : raw.toString());
        } catch {
          return;
        }

        if (msg.type === 'start') {
          if (logs.has(msg.intentId)) {
            ws.send(
              encode({
                type: 'error',
                intentId: msg.intentId,
                message: `Intent "${msg.intentId}" already exists. Use resume to reattach.`,
              } satisfies ErrorMessage),
            );
            return;
          }
          const intent = handlerMap.get(msg.schema);
          if (!intent) {
            ws.send(
              encode({
                type: 'error',
                intentId: msg.intentId,
                message: `No handler registered for intent "${msg.schema}".`,
              } satisfies ErrorMessage),
            );
            return;
          }

          const exec: ExecutionRecord = {
            intentId: msg.intentId,
            controller: new AbortController(),
          };
          executions.set(msg.intentId, exec);
          const input = (msg.input ?? {}) as Record<string, unknown>;
          const initialState = intent.schema.initial as string;
          const initialData = pickInitialData(
            (intent.schema.states as Record<string, StateConfig>)[initialState].data,
            input,
          );
          const log = makeFrameLog(msg.intentId);
          logs.set(msg.intentId, log);

          if (storage) {
            storage.saveStart(msg.intentId, msg.schema, input, initialState, initialData);
          }

          const sub: Subscriber = (m) => ws.send(encode(m));
          log.subscribers.add(sub);
          ws.data.subscriptions.set(msg.intentId, sub);

          runIntent(intent, msg.intentId, exec, input, log, svc, {
            kind: 'new',
            state: initialState,
            data: initialData,
            seq: 0,
          }).catch((err: unknown) => {
            appendToLog(log, {
              type: 'error',
              intentId: msg.intentId,
              message: err instanceof Error ? err.message : String(err),
              seq: log.history.length,
            });
          });
        } else if (msg.type === 'resume') {
          const log = logs.get(msg.intentId);
          if (!log) {
            ws.send(
              encode({
                type: 'error',
                intentId: msg.intentId,
                message: `No intent "${msg.intentId}" to resume.`,
              } satisfies ErrorMessage),
            );
            return;
          }
          const sub: Subscriber = (m) => ws.send(encode(m));
          log.subscribers.add(sub);
          ws.data.subscriptions.set(msg.intentId, sub);
          replayLog(log, sub, msg.sinceSeq ?? -1);
        } else if (msg.type === 'cancel') {
          cancel(msg.intentId);
        } else if (msg.type === 'notify') {
          notify(msg.intentId, msg.eventName, msg.payload);
        }
      },
      close(ws) {
        for (const [intentId, sub] of ws.data.subscriptions) {
          const log = logs.get(intentId);
          if (log) log.subscribers.delete(sub);
        }
        // Executions intentionally keep running on socket close so a later
        // resume() can reattach. Use the explicit `cancel` wire message or
        // server.cancel() to stop an intent.
      },
    },
  });

  return {
    port: server.port ?? 0,
    hostname: server.hostname ?? 'localhost',
    notify,
    cancel,
    async stop(closeActive = true) {
      // Freeze the persisted log: any in-flight handler whose sleep/waitFor
      // resolves *after* stop() is called should not write more frames to
      // the database (a future server instance is the authoritative writer).
      for (const log of logs.values()) log.stopped = true;
      // Abort in-flight handlers so their sleeps reject promptly. Because
      // every log is `stopped`, the engine's resulting "cancelled" error
      // frame is dropped; the persisted `status='running'` row is left
      // alone so a future server can resume from it.
      for (const exec of executions.values()) exec.controller.abort();
      server.stop(closeActive);
      storage?.close();
    },
  };
}
