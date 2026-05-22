/**
 * @yare/react
 *
 * React bindings for Yare. Wrap your app in <YareProvider client={...}>,
 * then call useIntent(schema) inside a component:
 *
 *   const checkout = useIntent(checkoutComplete);
 *   return (
 *     <button onClick={() => checkout.start({ cart, payment })}>
 *       {checkout.match({
 *         idle: () => 'Place order',
 *         validating: () => 'Checking cart…',
 *         charging:  ({ attempt }) => `Charging (${attempt})`,
 *         retrying:  ({ reason }) => `Retrying: ${reason}`,
 *         complete:  ({ order }) => `Order ${order} placed`,
 *         failed:    ({ reason }) => `Failed: ${reason}`,
 *       })}
 *     </button>
 *   );
 *
 * The `match` matchers object is exhaustive over the schema's states plus
 * `idle`. TypeScript refuses to compile if any branch is missing.
 *
 * Uses React.createElement instead of JSX so the package builds without
 * adding a `jsx` setting to the shared tsconfig.
 */

import {
  createContext,
  createElement,
  useCallback,
  useContext,
  useEffect,
  useRef,
  useState,
} from 'react';
import type { ReactElement, ReactNode } from 'react';

import type { Client, Flow } from '@yare/client';
import type { InputOf, IntentSchema, StateDataOf, StateNamesOf } from '@yare/core';

// ─── Context ────────────────────────────────────────────────────────────────

const YareClientContext = createContext<Client | null>(null);

export interface YareProviderProps {
  client: Client;
  children: ReactNode;
}

export function YareProvider(props: YareProviderProps): ReactElement {
  return createElement(YareClientContext.Provider, { value: props.client }, props.children);
}

export function useYareClient(): Client {
  const client = useContext(YareClientContext);
  if (!client) {
    throw new Error('Yare: useIntent() called outside <YareProvider>.');
  }
  return client;
}

// ─── useIntent ──────────────────────────────────────────────────────────────

type StateOrIdle<S extends IntentSchema> = 'idle' | StateNamesOf<S>;

export type Matchers<S extends IntentSchema, R> = {
  idle: () => R;
} & {
  [K in StateNamesOf<S>]: (data: StateDataOf<S, K>) => R;
};

export interface UseIntentResult<S extends IntentSchema> {
  readonly state: StateOrIdle<S>;
  readonly data: StateDataOf<S, StateNamesOf<S>> | null;
  readonly error: Error | null;
  readonly intentId: string | null;
  start(input: InputOf<S>): void;
  cancel(): void;
  match<R>(matchers: Matchers<S, R>): R;
}

export function useIntent<S extends IntentSchema>(schema: S): UseIntentResult<S> {
  const client = useYareClient();

  const [state, setState] = useState<StateOrIdle<S>>('idle');
  const [data, setData] = useState<StateDataOf<S, StateNamesOf<S>> | null>(null);
  const [error, setError] = useState<Error | null>(null);
  const [intentId, setIntentId] = useState<string | null>(null);

  const flowRef = useRef<Flow<S> | null>(null);
  const aliveRef = useRef(true);

  useEffect(() => {
    aliveRef.current = true;
    return () => {
      aliveRef.current = false;
      flowRef.current?.cancel();
    };
  }, []);

  const start = useCallback(
    (input: InputOf<S>): void => {
      flowRef.current?.cancel();
      setError(null);
      const flow = client.intent(schema).start(input);
      flowRef.current = flow;
      setIntentId(flow.intentId);

      void (async () => {
        try {
          for await (const frame of flow) {
            if (!aliveRef.current) return;
            setState(frame.state as StateOrIdle<S>);
            setData(frame.data as StateDataOf<S, StateNamesOf<S>>);
          }
        } catch (err) {
          if (!aliveRef.current) return;
          setError(err instanceof Error ? err : new Error(String(err)));
        }
      })();
    },
    [client, schema],
  );

  const cancel = useCallback((): void => {
    flowRef.current?.cancel();
    flowRef.current = null;
    setState('idle');
    setData(null);
    setIntentId(null);
  }, []);

  const match = useCallback(
    <R>(matchers: Matchers<S, R>): R => {
      if (state === 'idle') return matchers.idle();
      const fn = (matchers as Record<string, (d: unknown) => R>)[state];
      return fn(data);
    },
    [state, data],
  );

  return { state, data, error, intentId, start, cancel, match };
}
