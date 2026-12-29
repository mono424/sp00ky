import type { PhaseStat, QueryHash, QueryState, QueryStatus, QueryTimings, RecordVersionArray } from '../types';
import type { ClientState, QueryEntry } from './client-state';
import { deriveStatus, hasServerMembership, isAuthoritative, isForegroundFetching } from './lifecycle';
import { FETCH_CHUNK } from '../kernel/constants';

/** Pure reads over `ClientState`. Sagas use them through `state.read`. */

export const queryByHash = (s: ClientState, hash: QueryHash): QueryEntry | undefined => s.queries.get(hash);

/**
 * The queries registered under these `_00_query` ids, each with the id that
 * matched. What the server names is not the hash a query is filed under: one
 * mounted before a sign-in keeps its hash when the new salt moves it to
 * another id (`rebindQueries`). Matched by hash, every LIVE notification for
 * it was dropped and it ran on the poll until a reload. The same query mounted
 * again since then shares that id, so one id can name several.
 */
export const queriesOfRemoteIds = (s: ClientState, remoteIds: readonly string[]): Map<QueryHash, string> => {
  const out = new Map<QueryHash, string>();
  for (const [hash, entry] of s.queries) {
    const id = String(entry.def.id.id);
    if (remoteIds.includes(id)) out.set(hash, id);
  }
  return out;
};

export const activeHashes = (s: ClientState): QueryHash[] => [...s.queries.keys()];

export const hashesForTable = (s: ClientState, table: string): QueryHash[] =>
  [...s.queries].filter(([, e]) => e.def.tableName === table).map(([h]) => h);

/**
 * The status subscribers see. `fetching` while a fetch cycle is in flight,
 * and also while a live query is not yet `settled`: the server's membership
 * is in but its rows are still downloading or not yet shown. Registration
 * ends its cycle as soon as membership is applied and the body fetch starts
 * its own a moment later, so the fetch count alone read `idle` in between,
 * and a binding that settles on "membership known and idle" told the app a
 * row did not exist while it was on its way (a by-id screen showed "not
 * found" for a moment, or for as long as the bodies took).
 */
export const queryStatus = (s: ClientState, hash: QueryHash): QueryStatus | undefined => {
  const e = s.queries.get(hash);
  if (!e) return undefined;
  if (deriveStatus(e.lifecycle) === 'fetching') return 'fetching';
  return e.lifecycle.phase === 'live' && !settled(s, hash) ? 'fetching' : 'idle';
};

export interface Overlay {
  /** Ids with an unsynced or just-acked create/update (own, or a channel peer's create). */
  readonly writes: ReadonlySet<string>;
  /** Ids with an unsynced or just-acked delete (own, or a channel peer's). */
  readonly deletes: ReadonlySet<string>;
}

/** The optimistic overlay, derived from the outbox (pending AND acked items). */
export function overlay(s: ClientState): Overlay {
  const writes = new Set<string>();
  const deletes = new Set<string>();
  for (const item of s.outbox) {
    if (item.type === 'delete') deletes.add(item.recordId);
    else writes.add(item.recordId);
  }
  // Channel peers' writes show exactly like our own until confirmed or undone.
  for (const [id, write] of s.peerWrites) {
    if (write.kind === 'delete') deletes.add(id);
    else writes.add(id);
  }
  return { writes, deletes };
}

const vouchedCache = new WeakMap<ClientState['views'], ReadonlySet<string>>();

/**
 * Every id some durable `_00_view` row vouches for. Memoized on the index,
 * which only changes when a view row does.
 */
export function vouched(s: ClientState): ReadonlySet<string> {
  const hit = vouchedCache.get(s.views);
  if (hit) return hit;
  const out = new Set<string>();
  for (const ids of s.views.values()) for (const id of ids) out.add(id);
  vouchedCache.set(s.views, out);
  return out;
}

/**
 * Bodies the GC must keep: `_00_` bookkeeping, anything a durable view
 * vouches for, anything a query in memory names (members or children), and
 * anything a write is still in flight for.
 */
export function retained(s: ClientState): (id: string) => boolean {
  const held = new Set<string>();
  for (const e of s.queries.values()) {
    for (const [id] of e.remoteArray) held.add(id);
    for (const [id] of e.subqueryRemoteArray) held.add(id);
  }
  for (const item of s.outbox) held.add(item.recordId);
  for (const write of s.pendingWrites.values()) held.add(write.recordId);
  const known = vouched(s);
  return (id) => id.startsWith('_00_') || known.has(id) || held.has(id);
}

/**
 * Ids something live still needs: a mounted query's membership or subquery
 * children, or a local write not yet settled. Unlike `retained`, durable view
 * rows of queries nobody runs right now do not count: a row the server just
 * took out of a live query must stop showing even if an old view named it.
 */
export function activelyHeld(s: ClientState): ReadonlySet<string> {
  const held = new Set<string>();
  for (const e of s.queries.values()) {
    for (const [id] of e.remoteArray) held.add(id);
    for (const [id] of e.subqueryRemoteArray) held.add(id);
  }
  for (const item of s.outbox) held.add(item.recordId);
  for (const write of s.pendingWrites.values()) held.add(write.recordId);
  return held;
}

/** Ids of `before` that `after` no longer names. */
export function departedIds(before: RecordVersionArray, after: RecordVersionArray): string[] {
  if (before.length === 0) return [];
  const kept = new Set(after.map(([id]) => id));
  return before.filter(([id]) => !kept.has(id)).map(([id]) => id);
}

export const pendingDeleteIds = (s: ClientState): ReadonlySet<string> =>
  new Set(s.outbox.filter((i) => i.type === 'delete').map((i) => i.recordId));

export const hasAckedWrites = (s: ClientState): boolean => s.outbox.some((i) => i.status === 'acked');

export const pendingMutationCount = (s: ClientState): number =>
  s.outbox.filter((i) => i.status === 'pending').length;

/** A write of `recordId` still to reach the server: a pending outbox item or a debounced patch. */
export const hasPendingWrite = (s: ClientState, recordId: string): boolean =>
  s.outbox.some((i) => i.status === 'pending' && i.recordId === recordId) ||
  [...s.pendingWrites.values()].some((w) => w.recordId === recordId);

/**
 * Subscribed queries with traffic the user is waiting on. Unsubscribed queries
 * (background `preload` / hover warm-ups) and background re-verification or
 * refresh cycles of queries that already show rows are left out; if the user
 * navigates into a view whose preload is still in flight, subscribing flips
 * `subscribers > 0` and immediately counts it.
 */
export const fetchingQueryCount = (s: ClientState): number =>
  [...s.queries.values()].filter((e) => e.subscribers > 0 && isForegroundFetching(e.lifecycle)).length;

/** More versions than a row can be ahead of its membership by lag, guesses or merged writes. */
const RENUMBERED = 1000;

/**
 * Whether the held body of `id` is missing or older than version `v` of its
 * membership.
 *
 * Also when the held number is far above everything the server names the row
 * with. The number is then from another count: the SSP makes versions up for a
 * row whose own did not advance (its floor is the highest version of any row),
 * and a rebuilt SSP reads them back from the ledger, a million lower. Compared
 * as they are, the held body would win for good and no change of the row would
 * ever show again.
 */
function isStale(s: ClientState, id: string, v: number): boolean {
  const held = s.versions.get(id) ?? -1;
  if (held < v) return true;
  if (held <= v + RENUMBERED) return false;
  // Another query may still name it in the held count: then that one stands.
  for (const e of s.queries.values()) {
    const names = ([other, version]: readonly [string, number]) => other === id && held <= version + RENUMBERED;
    if (e.remoteArray.some(names) || e.subqueryRemoteArray.some(names)) return false;
  }
  return true;
}

/**
 * Whether a body the server read at version `v` lacks an own write it has
 * acknowledged since, while the row held here has it. Such a body was on its
 * way when the acknowledgement came; it would show the value before the write
 * until membership names the write. Never for a row {@link planFetch} would
 * then ask for again.
 */
export function isOvertaken(s: ClientState, id: string, v: number): boolean {
  const held = s.versions.get(id);
  if (held === undefined || held <= v || held > v + RENUMBERED) return false;
  return s.outbox.some((i) => i.recordId === id && i.status === 'acked' && i.ackedAs !== undefined && i.ackedAs > v && i.ackedAs <= held);
}

/** Whether the membership of some query names `id` at a version above `v`. */
export function isNamedAbove(s: ClientState, id: string, v: number): boolean {
  const above = ([other, version]: readonly [string, number]) => other === id && version > v;
  for (const e of s.queries.values()) if (e.remoteArray.some(above) || e.subqueryRemoteArray.some(above)) return true;
  return false;
}

/** Membership entries whose body is missing or older locally. */
export function needed(s: ClientState, hash: QueryHash): RecordVersionArray {
  const e = s.queries.get(hash);
  if (!e || !hasServerMembership(e.lifecycle)) return [];
  const deletes = pendingDeleteIds(s);
  return e.remoteArray.filter(([id, v]) => !deletes.has(id) && isStale(s, id, v));
}

/** Subquery child bodies missing or stale locally (never part of `settled`). */
export function neededChildren(s: ClientState, hash: QueryHash): RecordVersionArray {
  const e = s.queries.get(hash);
  if (!e || e.subqueryRemoteArray.length === 0) return [];
  return e.subqueryRemoteArray.filter(([id, v]) => isStale(s, id, v));
}

export interface FetchPlan {
  /** Queries whose primary membership needs bodies (they flip to `fetching`). */
  readonly hashes: QueryHash[];
  readonly chunks: string[][];
  /** Highest requested version per id, across every query naming it. */
  readonly versions: ReadonlyMap<string, number>;
}

/**
 * Cross-query, deduped, chunked list of ids to pull from the server.
 *
 * When any subscribed, not-yet-answered (foreground cold) query needs bodies,
 * plan ONLY those foreground queries first: `fetchRows` loops until the whole
 * plan is empty, so visible screens paint in one round trip instead of waiting
 * behind large background/preloaded downloads in the same `fx.all(...)` wave.
 */
export function planFetch(s: ClientState, chunkSize = FETCH_CHUNK): FetchPlan {
  const foreground: QueryHash[] = [];
  const rest: QueryHash[] = [];
  for (const [hash, e] of s.queries) {
    if (e.subscribers > 0 && !e.lifecycle.answered) foreground.push(hash);
    else rest.push(hash);
  }
  const collect = (order: QueryHash[]): FetchPlan => {
    const versions = new Map<string, number>();
    const hashes: QueryHash[] = [];
    const add = (pairs: RecordVersionArray) => {
      for (const [id, v] of pairs) versions.set(id, Math.max(v, versions.get(id) ?? -1));
    };
    for (const hash of order) {
      const missing = needed(s, hash);
      if (missing.length > 0) hashes.push(hash);
      add(missing);
      add(neededChildren(s, hash));
    }
    const all = [...versions.keys()];
    const chunks: string[][] = [];
    for (let i = 0; i < all.length; i += chunkSize) chunks.push(all.slice(i, i + chunkSize));
    return { hashes, chunks, versions };
  };
  if (foreground.length > 0) {
    const fg = collect(foreground);
    if (fg.chunks.length > 0) return fg;
  }
  return collect(rest);
}

/**
 * "This query's rows are authoritative and complete": server membership
 * accepted, every body present at its version, nothing waiting to be
 * re-rendered, subscribers told at least once.
 */
export function settled(s: ClientState, hash: QueryHash): boolean {
  const e = s.queries.get(hash);
  if (!e || e.lifecycle.phase !== 'live') return false;
  return needed(s, hash).length === 0 && !s.dirty.has(hash) && e.lifecycle.notified;
}

export const settleFailed = (s: ClientState, hash: QueryHash): boolean => {
  const e = s.queries.get(hash);
  return !e || e.lifecycle.remote === 'failed';
};

export const desiredRegistrations = (s: ClientState): QueryHash[] =>
  [...s.queries].filter(([, e]) => e.lifecycle.remote === 'unregistered').map(([h]) => h);

export const evictable = (s: ClientState, now: number): QueryHash[] =>
  [...s.queries]
    .filter(
      ([, e]) => e.subscribers === 0 && e.lastSubscriberLeftAt !== null && now - e.lastSubscriberLeftAt >= e.def.ttlMs
    )
    .map(([h]) => h);

export const shortestTtlMs = (s: ClientState): number | null => {
  let min: number | null = null;
  for (const e of s.queries.values()) min = min === null ? e.def.ttlMs : Math.min(min, e.def.ttlMs);
  return min;
};

/** Legacy `QueryState` shape for DevTools and the public type surface. */
export function toQueryState(e: QueryEntry): QueryState {
  const l = e.lifecycle;
  return {
    config: {
      id: e.def.id,
      surql: e.def.surql,
      plan: e.def.plan,
      params: { ...e.def.params },
      localArray: [...e.localArray],
      remoteArray: [...e.remoteArray],
      subqueryRemoteArray: e.subqueryRemoteArray.length ? [...e.subqueryRemoteArray] : undefined,
      membershipKnown: isAuthoritative(l),
      membershipKey: e.def.viewKey,
      ttl: e.def.ttl,
      lastActiveAt: new Date(e.lastHeartbeatAt ?? e.def.createdAt),
      tableName: e.def.tableName,
    },
    records: [...e.records] as Record<string, any>[],
    serverMembership: hasServerMembership(l),
    viewLost: l.phase === 'view-lost',
    serverState: e.serverState,
    syncNotified: l.notified,
    answered: l.answered,
    ttlTimer: null,
    ttlDurationMs: e.def.ttlMs,
    lastHeartbeatAt: e.lastHeartbeatAt ?? undefined,
    updateCount: e.telemetry.updateCount,
    lastUpdatedAt: e.telemetry.lastUpdatedAt,
    materializationSamples: [...e.telemetry.materializationSamples],
    lastIngestLatencyMs: e.telemetry.lastIngestLatencyMs,
    errorCount: e.telemetry.errorCount,
    status: deriveStatus(l),
    phaseSamples: Object.fromEntries(Object.entries(e.telemetry.phaseSamples).map(([k, v]) => [k, [...v]])),
    phaseLast: { ...e.telemetry.phaseLast },
    registrationTimings: e.telemetry.registrationTimings,
  };
}

function phaseStatOf(samples: ReadonlyArray<number>, lastMs: number | null): PhaseStat {
  if (samples.length === 0) return { lastMs, p50: null, p90: null, p99: null, count: 0 };
  const sorted = [...samples].sort((a, b) => a - b);
  const pick = (q: number) => sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]!;
  return { lastMs, p50: pick(0.5), p90: pick(0.9), p99: pick(0.99), count: samples.length };
}

/** Per-query processing-time breakdown for DevTools and the MCP. */
export function phaseTimings(e: QueryEntry): QueryTimings {
  const t = e.telemetry;
  const stat = (phase: string) => phaseStatOf(t.phaseSamples[phase] ?? [], t.phaseLast[phase] ?? null);
  return {
    ssp: phaseStatOf(t.materializationSamples, t.lastIngestLatencyMs),
    sspStoreApply: stat('sspStoreApply'),
    sspCircuitStep: stat('sspCircuitStep'),
    sspTransform: stat('sspTransform'),
    localFetch: stat('localFetch'),
    remoteFetch: stat('remoteFetch'),
    frontend: stat('frontend'),
    registration: t.registrationTimings,
    updateCount: t.updateCount,
    errorCount: t.errorCount,
  };
}
