import {
  computed,
  DestroyRef,
  effect,
  inject,
  Injector,
  type Signal,
  signal,
  untracked,
} from '@angular/core';
import type {
  ColumnSchema,
  FinalQuery,
  QueryResult,
  SchemaStructure,
  TableNames,
} from '@spooky-sync/query-builder';
import type {
  PreloadOptions as CorePreloadOptions,
  Sp00kyQueryResultPromise,
} from '@spooky-sync/core';
import { engineDb, inContext, read, toError } from './internal';
import type { InjectOptions, MaybeSignal } from './types';

// ---------------------------------------------------------------------------
// Pure part: structural sharing between emissions.
// NOTE: keep in sync with packages/client-react/src/query.ts and
// packages/client-svelte/src/query.svelte.ts (`share`, `sameValue`).
// ---------------------------------------------------------------------------

const isPlainObject = (v: unknown): v is Record<string, unknown> => {
  if (v === null || typeof v !== 'object') return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
};

/**
 * Value equality for the leaves `share` does not descend into. The decoder
 * hands out a fresh RecordId / Date / Uuid / Duration for every record-link
 * and datetime column on every emission, so by identity every such field
 * "changed" every time. Two instances of the same class that print alike are
 * the same value. A class whose `toString` is the default `[object X]`
 * (ArrayBuffer, Map, ...) cannot be compared that way and counts as changed.
 */
export function sameValue(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a == null || b == null || typeof a !== 'object' || typeof b !== 'object') return false;
  if (a instanceof Date && b instanceof Date) return a.getTime() === b.getTime();
  const ctor = (a as object).constructor;
  if (!ctor || ctor !== (b as object).constructor || ctor === Object || ctor === Array)
    return false;
  const text = String(a);
  return !text.startsWith('[object ') && text === String(b);
}

const keyOf = (v: unknown): string | undefined => {
  if (!isPlainObject(v)) return undefined;
  const id = v.id;
  return id === undefined || id === null ? undefined : String(id);
};

/**
 * Structural sharing between two emissions: returns `prev` itself where
 * `next` is deep-equal to it, and a new value that reuses every unchanged
 * subtree otherwise. Array items with an `id` are matched by id, so a row keeps
 * its object identity across reorders, inserts and deletes.
 *
 * That is what makes one signal per query fine-grained enough: a deep-equal
 * emission is the same value, so the signal (compared with `Object.is`) does
 * not notify at all, and an `@for (...; track row.id)` hands an unchanged row
 * the same object, so its `computed`s and `OnPush` children stay put.
 *
 * Never mutates either argument: the engine may hand the same row objects to
 * several subscribers.
 */
export function share<T>(prev: unknown, next: T): T {
  if (prev === next) return next;
  if (Array.isArray(prev) && Array.isArray(next)) {
    const byKey = new Map<string, unknown>();
    for (const item of prev) {
      const k = keyOf(item);
      if (k !== undefined) byKey.set(k, item);
    }
    let same = prev.length === next.length;
    const out = next.map((item, i) => {
      const k = keyOf(item);
      const base = k !== undefined ? byKey.get(k) : prev[i];
      const v = base === undefined ? item : share(base, item);
      if (v !== prev[i]) same = false;
      return v;
    });
    return (same ? prev : out) as T;
  }
  if (isPlainObject(prev) && isPlainObject(next)) {
    const keys = Object.keys(next);
    let same = keys.length === Object.keys(prev).length;
    const out: Record<string, unknown> = {};
    for (const k of keys) {
      const v = k in prev ? share(prev[k], next[k]) : next[k];
      if (v !== prev[k] || !(k in prev)) same = false;
      out[k] = v;
    }
    return (same ? prev : out) as T;
  }
  return (sameValue(prev, next) ? prev : next) as T;
}

// ---------------------------------------------------------------------------
// injectQuery
// ---------------------------------------------------------------------------

type AnyFinalQuery = FinalQuery<any, any, any, any, any, Sp00kyQueryResultPromise>;

type BuiltQuery<
  S extends SchemaStructure,
  TableName extends TableNames<S>,
  T extends { columns: Record<string, ColumnSchema> },
  RelatedFields extends Record<string, any>,
  IsOne extends boolean,
> = FinalQuery<S, TableName, T, RelatedFields, IsOne, Sp00kyQueryResultPromise>;

export interface QueryOptions extends InjectOptions {
  /** Only register while true (default `true`). `false` keeps the last data. */
  enabled?: MaybeSignal<boolean>;
  /**
   * Tear down the query (remote `_00_query` view + local WASM view) when the
   * injection context is destroyed and no other subscriber remains, instead of
   * keeping it resident for cheap re-subscription. Use for viewport-windowed
   * lists that mount and unmount a query per scroll window. Trade-off:
   * scrolling back to a torn-down window re-registers it.
   */
  deregisterOnCleanup?: boolean;
  /**
   * Override the client's `deregisterGraceMs` (default 15_000 ms) for this
   * injection when `deregisterOnCleanup` is true. Pass `0` for immediate eviction.
   */
  deregisterGraceMs?: number;
}

/** A live query. Every field is a read-only signal: `posts.data()`, `posts.isLoading()`. */
export interface QueryState<TData> {
  /**
   * The result. `[]` / `null` before the first emission, then each live
   * emission with structural sharing: unchanged rows keep their object
   * identity, and a deep-equal emission does not notify. On a client that is
   * not ready yet (`provideSp00ky(config, { eager: true })`) it holds, until
   * the first emission, the rows the query showed the last time the app was
   * open, when the local store kept them.
   */
  readonly data: Signal<TData>;
  /** Registration or sync error (e.g. SSP 503 during bootstrap). Never thrown. */
  readonly error: Signal<Error | undefined>;
  /**
   * True only on a COLD first load: nothing painted for this identity, the
   * server has not answered, and registration has not failed. A paint from the
   * local cache ends it, and so does the server answering with zero rows.
   */
  readonly isLoading: Signal<boolean>;
  /** A fetch cycle is in flight (registration, a sync round). */
  readonly isFetching: Signal<boolean>;
  /**
   * `data` holds the rendered rows of a known membership for this identity:
   * the server's answer, or the membership an earlier session left on this
   * device. From here `data` is an answer, not a cache guess.
   */
  readonly isAuthoritative: Signal<boolean>;
  /** `data` holds something: rows for a list, a row for `.one()`. */
  readonly hasData: Signal<boolean>;
  /** Authoritative AND no data: the server said "no rows". Render empty states on this. */
  readonly isEmpty: Signal<boolean>;
  /**
   * Authoritative AND idle. The gate for trusting a short window as the end of
   * a list, and for "create it if it is missing". Not monotonic: a later sync
   * round re-enters `isFetching`.
   */
  readonly isSettled: Signal<boolean>;
}

/**
 * What `data` holds: a list is never null (`[]` until the first emission), a
 * `.one()` row is `null` until it exists.
 */
export type QueryData<
  S extends SchemaStructure,
  TableName extends TableNames<S>,
  RelatedFields extends Record<string, any>,
  IsOne extends boolean,
> = IsOne extends true
  ? QueryResult<S, TableName, RelatedFields, true> | null
  : QueryResult<S, TableName, RelatedFields, false>;

const EMPTY_LIST: readonly never[] = Object.freeze([]);

/**
 * Live query. Pass a function that builds the query, so it follows the signals
 * it reads (`() => this.db.query('post').where({ author: this.userId() }).build()`);
 * return `null` / `undefined` to skip. The query is re-registered only when
 * its identity hash (surql + vars) changes, not on every rebuild.
 *
 * Call it in an injection context (a field initializer or constructor), or pass
 * `{ injector }`. The registration ends with that context.
 *
 * ```ts
 * @Component({
 *   template: `@for (post of posts.data(); track post.id) { <p>{{ post.title }}</p> }`,
 * })
 * export class PostList {
 *   private readonly db = injectDb<typeof schema>();
 *   readonly posts = injectQuery(() =>
 *     this.db.query('post').orderBy('created_at', 'desc').limit(20).build()
 *   );
 * }
 * ```
 */
export function injectQuery<
  S extends SchemaStructure,
  TableName extends TableNames<S>,
  T extends { columns: Record<string, ColumnSchema> },
  RelatedFields extends Record<string, any>,
  IsOne extends boolean,
  TData = QueryData<S, TableName, RelatedFields, IsOne>,
>(
  query: MaybeSignal<BuiltQuery<S, TableName, T, RelatedFields, IsOne> | null | undefined>,
  options?: QueryOptions
): QueryState<TData>;
export function injectQuery(
  query: MaybeSignal<AnyFinalQuery | null | undefined>,
  options?: QueryOptions
): QueryState<unknown> {
  return inContext(injectQuery, options?.injector, () => {
    const db = engineDb('injectQuery');
    const sp00ky = db.getSp00ky();
    const injector = inject(Injector);

    // Rows stay plain objects: they reach `db.update(...)`, workers and
    // third-party code as the engine produced them.
    const data = signal<unknown>(null);
    const error = signal<Error | undefined>(undefined);
    // Server membership known and painted for the current identity (core authority).
    const isAuthoritative = signal(false);
    // An emission WITH data was applied for the current identity, or one took
    // over from `painted` rows. With `isAuthoritative` this ends the cold load:
    // a cached paint ends it without the server, a server answer ends it
    // without rows.
    const hasPainted = signal(false);
    const isFetching = signal(false);
    // The current identity has emitted: from here `data` is its own.
    const hasEmitted = signal(false);
    // Registered hash of the attached query, for opt-in deregistration.
    let activeHash: string | undefined;

    // The built query (a new object whenever what the function reads changes)…
    const resolved = computed(() =>
      read(options?.enabled ?? true) ? (read(query) ?? null) : null
    );
    // …and its identity. A string, so the attach effect below only re-runs
    // when the query really changed, not on every rebuild of the same one.
    const identity = computed(() => {
      const q = resolved();
      return q ? String(q.hash) : null;
    });
    const isOne = computed(() => resolved()?.isOne);

    // With an eager `provideSp00ky` the client may not be ready yet, and the
    // query cannot answer for a while: these are the rows it showed the last
    // time the app was open, to show until it emits. Derived from the identity
    // like `isOne`, so the very first read has them and the query function
    // runs no earlier than a read. Once the client is ready there is nothing
    // to peek: the query's first emission carries the same rows.
    const painted = computed(() => {
      try {
        if (hasEmitted() || identity() === null) return undefined;
        const q = untracked(resolved);
        if (!q || sp00ky.isLocalReady()) return undefined;
        const rows = db.peekQuery(q);
        return rows && rows.length > 0 ? (q.isOne ? rows[0] : rows) : undefined;
      } catch {
        // Painting early is a bonus: a peek that fails paints nothing. Neither
        // does a query function that cannot run yet (it reads a required input
        // before it is set), so `isLoading()` stays readable that early.
        return undefined;
      }
    });
    // What is on screen: the painted rows until the identity emits, then `data`.
    const shown = computed(() => {
      const rows = painted();
      return rows === undefined ? data() : share(data(), rows);
    });

    const attach = effect(
      (onCleanup) => {
        const id = identity();
        // A new identity starts clean: authority, the paint latch and a
        // previous identity's error reset. `data` stays until the new identity
        // emits, so growing a `.limit()` does not flash an empty list.
        isAuthoritative.set(false);
        hasPainted.set(false);
        hasEmitted.set(false);
        isFetching.set(false);
        error.set(undefined);
        // Painted rows are kept as `data` too, so they stay on screen like any
        // previous data when the identity changes again before this one emits.
        const seed = untracked(painted);
        if (seed !== undefined) data.set(share(untracked(data), seed));
        if (id === null) return;
        const q = untracked(resolved);
        if (!q) return;

        let disposed = false;
        const cleanups: (() => void)[] = [];
        onCleanup(() => {
          disposed = true;
          for (const c of cleanups) c();
        });
        // `sp00ky.subscribe` resolves its unsubscribe asynchronously; the
        // status and authority subscriptions return one directly. If teardown
        // already happened while the promise was in flight, unsubscribe at once.
        const addCleanup = (c: (() => void) | Promise<() => void>) => {
          if (typeof c === 'function') {
            if (disposed) c();
            else cleanups.push(c);
            return;
          }
          void c.then(
            (fn) => {
              if (disposed) fn();
              else cleanups.push(fn);
            },
            () => {}
          );
        };

        // Registration can fail, canonically the SSP answering 503 NOT_READY
        // while it bootstraps. That surfaces as `error`; the sync scheduler
        // retries the registration underneath, so a transient failure still
        // recovers.
        q.run().then(
          ({ hash }: { hash: string }) => {
            if (disposed) return;
            activeHash = hash;
            addCleanup(
              sp00ky.subscribeQueryStatus(
                hash,
                (status) => {
                  if (!disposed) isFetching.set(status === 'fetching');
                },
                { immediate: true }
              )
            );
            addCleanup(
              sp00ky.subscribe(
                hash,
                (rows: Record<string, unknown>[]) => {
                  if (disposed) return;
                  const t0 = performance.now();
                  // Every emission is applied as is: the core only emits what
                  // it decided the query holds. One WITH data ends the cold load.
                  const next = q.isOne ? (rows[0] ?? null) : rows;
                  // The first emission takes over from the painted rows. It is
                  // shared with them, so an answer equal to them changes
                  // nothing on screen, and the latch they held stays.
                  const wasPainted = untracked(painted) !== undefined;
                  data.set(share(untracked(shown), next));
                  hasEmitted.set(true);
                  if (
                    wasPainted ||
                    (q.isOne ? next !== null && next !== undefined : rows.length > 0)
                  ) {
                    hasPainted.set(true);
                  }
                  sp00ky.reportFrontendTiming(hash, performance.now() - t0);
                },
                { immediate: true }
              )
            );
            // Subscribed after the rows, so the immediate deliveries keep the
            // core's order: authority flips only after the rows it covers. This
            // is the channel that ends a cold load whose honest answer is zero
            // rows. A flip back to false is a bucket switch (another
            // principal): what is painted is the previous one's, so the paint
            // latch goes with it. Only a flip BACK does that: the "not answered
            // yet" a fresh subscription delivers at once takes nothing from
            // rows that are already on screen.
            addCleanup(
              sp00ky.subscribeQueryAuthority(
                hash,
                (known) => {
                  if (disposed) return;
                  if (!known && untracked(isAuthoritative)) hasPainted.set(false);
                  isAuthoritative.set(known);
                },
                { immediate: true }
              )
            );
          },
          (err: unknown) => {
            if (!disposed) error.set(toError(err));
          }
        );
      },
      { injector, debugName: 'injectQuery' }
    );

    if (options?.deregisterOnCleanup) {
      // Tear the subscriptions down first, so deregisterQuery's refcount guard
      // sees the true remaining-subscriber count.
      inject(DestroyRef).onDestroy(() => {
        attach.destroy();
        if (!activeHash) return;
        const graceMs = options?.deregisterGraceMs;
        if (graceMs !== undefined) sp00ky.deregisterQuery(activeHash, { graceMs });
        else sp00ky.deregisterQuery(activeHash);
      });
    }

    const current = computed(() => {
      const v = shown();
      const one = isOne();
      if (one === false && !Array.isArray(v)) return EMPTY_LIST;
      if (one === true && Array.isArray(v)) return null;
      return v;
    });
    const hasData = computed(() => {
      const v = current();
      return Array.isArray(v) ? v.length > 0 : v !== null && v !== undefined;
    });

    return {
      data: current,
      error: error.asReadonly(),
      isLoading: computed(
        () =>
          !isAuthoritative() && !hasPainted() && painted() === undefined && error() === undefined
      ),
      isFetching: isFetching.asReadonly(),
      isAuthoritative: isAuthoritative.asReadonly(),
      hasData,
      isEmpty: computed(() => isAuthoritative() && !hasData()),
      isSettled: computed(() => isAuthoritative() && !isFetching()),
    };
  });
}

export interface PreloadOptions extends CorePreloadOptions, InjectOptions {
  /** Only preload while true (default `true`). */
  enabled?: MaybeSignal<boolean>;
}

/**
 * Fire-and-forget prewarm: registers the query via `db.preload` (a live query
 * nobody subscribes to, evicted a ttl after registration unless a view mounts
 * it first) whenever its identity changes. Nothing to clean up.
 *
 * Typical use: in a list row, preload the detail query the user is likely to
 * open next, so navigation paints from cache instead of the network.
 */
export function injectPreload(
  query: MaybeSignal<AnyFinalQuery | null | undefined>,
  options?: PreloadOptions
): void {
  inContext(injectPreload, options?.injector, () => {
    const sp00ky = engineDb('injectPreload').getSp00ky();
    const resolved = computed(() =>
      read(options?.enabled ?? true) ? (read(query) ?? null) : null
    );
    const identity = computed(() => {
      const q = resolved();
      return q ? String(q.hash) : null;
    });
    effect(
      () => {
        if (identity() === null) return;
        const q = untracked(resolved);
        if (!q) return;
        void sp00ky.preload(q, { signal: options?.signal }).catch(() => {});
      },
      { debugName: 'injectPreload' }
    );
  });
}
