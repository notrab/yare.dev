/**
 * @yare/core
 *
 * The schema DSL for Yare intents.
 *
 *   ref(name)                                            typed reference to an external entity
 *   state({ data, next?, terminal? })                    one state of the machine
 *   intent(name).input(...).states(...).initial(...)     assemble a complete schema
 *   Frame / FrameOf<Schema>                              wire envelope
 *
 * The DSL captures state names and data shapes precisely in the type system,
 * so downstream packages (@yare/server handlers, @yare/react `match`) can be
 * exhaustively typed against the schema.
 *
 * Runtime validation rejects undeclared transitions and orphan states at
 * schema-construction time, so a misconfigured machine fails loudly at
 * module load, not at runtime.
 */

import SuperJSON from 'superjson';
import { z } from 'zod';

// ─────────────────────────────────────────────────────────────────────────────
// Refs: a typed reference to an external entity.
//
// At runtime a ref is just a string ID. The entity type parameter ('Cart',
// 'Order', etc.) is brand-only metadata, so `ref('Cart')` and `ref('Order')`
// are distinguishable to TypeScript even though both parse strings.
// ─────────────────────────────────────────────────────────────────────────────

const REF_DESCRIPTION_PREFIX = 'yare:ref:';

export function ref<T extends string>(typeName: T) {
  return z.string().describe(`${REF_DESCRIPTION_PREFIX}${typeName}`).brand<T>();
}

export type Ref<T extends string> = ReturnType<typeof ref<T>>;

/** If `schema` came from `ref()`, return the entity type name; otherwise null. */
export function getRefTypeName(schema: z.ZodType): string | null {
  const desc = schema.description;
  if (typeof desc === 'string' && desc.startsWith(REF_DESCRIPTION_PREFIX)) {
    return desc.slice(REF_DESCRIPTION_PREFIX.length);
  }
  return null;
}

// ─────────────────────────────────────────────────────────────────────────────
// Shapes: a record of zod schemas describing object keys. Used for both
// `input` and `state.data`. Stored unwrapped so refs are still introspectable;
// consumers can wrap in `z.object(shape)` when full validation is needed.
// ─────────────────────────────────────────────────────────────────────────────

export type Shape = Record<string, z.ZodType>;

export type InferShape<S extends Shape> = z.infer<z.ZodObject<S>>;

// ─────────────────────────────────────────────────────────────────────────────
// States
// ─────────────────────────────────────────────────────────────────────────────

export interface StateConfig<
  TData extends Shape = Shape,
  TNext extends string = string,
  TTerminal extends boolean = boolean,
> {
  readonly data: TData;
  readonly next?: readonly TNext[];
  readonly terminal?: TTerminal;
}

/**
 * Declare one state. The `const` type parameters preserve `next` as a
 * literal-typed tuple so the state machine's transitions stay precisely
 * typed without the caller needing to write `as const`.
 */
export function state<
  TData extends Shape,
  const TNext extends string = never,
  const TTerminal extends boolean = false,
>(config: StateConfig<TData, TNext, TTerminal>): StateConfig<TData, TNext, TTerminal> {
  return config;
}

// ─────────────────────────────────────────────────────────────────────────────
// Intent schema
// ─────────────────────────────────────────────────────────────────────────────

export interface IntentSchema<
  TName extends string = string,
  TInput extends Shape = Shape,
  TStates extends Record<string, StateConfig> = Record<string, StateConfig>,
  TInitial extends keyof TStates & string = string,
> {
  readonly name: TName;
  readonly input: TInput;
  readonly states: TStates;
  readonly initial: TInitial;
  readonly __yareIntent: true;
}

interface IntentBuilder<TName extends string> {
  input<TInput extends Shape>(shape: TInput): IntentBuilderWithInput<TName, TInput>;
}

/**
 * `ValidateStateNext<TStates>` re-shapes each state's required type so that
 * non-terminal states' `next` must be a subset of `keyof TStates`. Terminal
 * states are passed through unchanged (their `next` is irrelevant).
 *
 * Using it as the parameter type of `.states()` makes typos in `next` a
 * compile-time error, not just a runtime one. The tuple wrap on the subset
 * check prevents naked-conditional distribution, and the *valid-keys union*
 * (not an intersection that collapses to `never`) appears in the constraint,
 * so the diagnostic reads:
 *
 *   Type '"chrgign"' is not assignable to type '"validating" | "charging" | ...'
 *
 * rather than the opaque "not assignable to 'never'" that an intersection
 * would produce.
 */
type ValidateStateNext<TStates extends Record<string, StateConfig>> = {
  [K in keyof TStates]: TStates[K] extends StateConfig<infer TData, infer TNext, infer TTerminal>
    ? TTerminal extends true
      ? TStates[K]
      : [TNext] extends [Extract<keyof TStates, string>]
        ? TStates[K]
        : StateConfig<TData, Extract<keyof TStates, string>, TTerminal>
    : never;
};

interface IntentBuilderWithInput<TName extends string, TInput extends Shape> {
  states<const TStates extends Record<string, StateConfig>>(
    states: TStates & ValidateStateNext<TStates>,
  ): IntentBuilderWithStates<TName, TInput, TStates>;
}

interface IntentBuilderWithStates<
  TName extends string,
  TInput extends Shape,
  TStates extends Record<string, StateConfig>,
> {
  initial<TInitial extends keyof TStates & string>(
    name: TInitial,
  ): IntentSchema<TName, TInput, TStates, TInitial>;
}

/**
 * Start building an intent schema.
 *
 *   const checkoutComplete = intent('checkout.complete')
 *     .input({ cart: ref('Cart') })
 *     .states({
 *       validating: state({ data: { cart: ref('Cart') }, next: ['done'] }),
 *       done: state({ data: { receipt: ref('Receipt') }, terminal: true }),
 *     })
 *     .initial('validating');
 */
export function intent<TName extends string>(name: TName): IntentBuilder<TName> {
  if (typeof name !== 'string' || name.length === 0) {
    throw new Error('Yare intent(): name must be a non-empty string.');
  }
  return {
    input(shape) {
      return {
        states(stateMap) {
          validateStates(name, stateMap);
          return {
            initial(initialName) {
              if (!(initialName in stateMap)) {
                throw new Error(
                  `Yare intent "${name}": initial state "${String(initialName)}" is not a declared state.`,
                );
              }
              return Object.freeze({
                name,
                input: shape,
                states: stateMap,
                initial: initialName,
                __yareIntent: true as const,
              });
            },
          };
        },
      };
    },
  };
}

function validateStates(intentName: string, stateMap: Record<string, StateConfig>): void {
  const declared = new Set(Object.keys(stateMap));
  if (declared.size === 0) {
    throw new Error(`Yare intent "${intentName}": at least one state must be declared.`);
  }
  for (const [stateName, cfg] of Object.entries(stateMap)) {
    if (cfg.terminal) {
      if (cfg.next && cfg.next.length > 0) {
        throw new Error(
          `Yare intent "${intentName}": state "${stateName}" is terminal but declares transitions to ${cfg.next.join(', ')}.`,
        );
      }
      continue;
    }
    if (!cfg.next || cfg.next.length === 0) {
      throw new Error(
        `Yare intent "${intentName}": state "${stateName}" is not terminal but declares no transitions. Add \`terminal: true\` or list \`next\` targets.`,
      );
    }
    for (const target of cfg.next) {
      if (!declared.has(target)) {
        throw new Error(
          `Yare intent "${intentName}": state "${stateName}" declares transition to "${target}", which is not a declared state.`,
        );
      }
    }
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Frame (wire envelope)
//
// `seq` is monotonic per intent. On reconnect the client sends
// { intentId, lastSeq }; the server replays anything missed.
// ─────────────────────────────────────────────────────────────────────────────

export interface Frame<TState extends string = string, TData = unknown> {
  readonly intentId: string;
  readonly state: TState;
  readonly data: TData;
  readonly seq: number;
  readonly terminal: boolean;
}

// ─────────────────────────────────────────────────────────────────────────────
// Schema-derived type helpers
// ─────────────────────────────────────────────────────────────────────────────

export type InputOf<S extends IntentSchema> = InferShape<S['input']>;

export type StateNamesOf<S extends IntentSchema> = keyof S['states'] & string;

export type StateDataOf<
  S extends IntentSchema,
  K extends StateNamesOf<S>,
> = S['states'][K] extends StateConfig<infer D extends Shape, string, boolean>
  ? InferShape<D>
  : never;

/**
 * Discriminated-union Frame type for a schema. Each member of the union has
 * a literal `state` field and the matching `data` type for that state.
 */
export type FrameOf<S extends IntentSchema> = {
  [K in StateNamesOf<S>]: Frame<K, StateDataOf<S, K>>;
}[StateNamesOf<S>];

export type IsTerminalState<
  S extends IntentSchema,
  K extends StateNamesOf<S>,
> = S['states'][K] extends StateConfig<Shape, string, infer T extends boolean> ? T : false;

/**
 * Type guard: narrows an unknown value to `IntentSchema` if it carries the
 * Yare intent marker. Useful for transport code that receives schema-shaped
 * values across module boundaries.
 */
export function isIntentSchema(value: unknown): value is IntentSchema {
  return (
    typeof value === 'object' &&
    value !== null &&
    '__yareIntent' in value &&
    (value as { __yareIntent: unknown }).__yareIntent === true
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Wire codec
//
// Both @yare/server and @yare/client use these two functions to serialize
// frame envelopes. SuperJSON preserves Date, Map, Set, BigInt, undefined,
// and a handful of other types that plain JSON drops or coerces, so a
// `nextAttemptAt: Date` in a frame stays a Date on the client.
//
// Output is still a JSON-shaped string (SuperJSON wraps `{ json, meta }`),
// so the WebSocket transport doesn't need any binary support.
// ─────────────────────────────────────────────────────────────────────────────

export function encode(value: unknown): string {
  return SuperJSON.stringify(value);
}

export function decode<T = unknown>(text: string): T {
  return SuperJSON.parse<T>(text);
}
