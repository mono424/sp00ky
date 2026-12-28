import type { QueryPlan } from '@spooky-sync/query-builder';
import { RecordId } from 'surrealdb';
import type { QueryHash, QueryPriority, QueryTimeToLive } from '../types';
import type { Saga } from '../kernel/saga';
import type { RegisterResult, StatementResult } from '../kernel/effects';
import { fx } from '../kernel/effects';
import {
  AUTH_READY_MAX_ATTEMPTS,
  AUTH_READY_RETRY_MS,
  MATERIALIZING_REREAD_LADDER_MS,
  REGISTER_MAX_RETRIES,
  backoffMs,
} from '../kernel/constants';
import type { ClientState, QueryEntry } from '../state/client-state';
import { emptyTelemetry } from '../state/client-state';
import { seedLifecycle } from '../state/lifecycle';
import * as R from '../state/reducers';
import { desiredRegistrations, overlay, vouched } from '../state/selectors';
import type { Overlay } from '../state/selectors';
import { parseDuration } from '../utils/index';
import type { SagaEnv } from './env';
import { listRefTable, receivesMembership } from './env';
import { queryHashInput, viewKeyInput } from './hash';
import { FAILED, isResolvedBefore, parseViewRow, snapshotFromSingle } from './membership';
import { applyMembership, applySubqueryChildren, armMembershipRead, markMembershipDirty } from './membership.saga';
import { paintEffect, paintKeyOf, renderRead } from './materialize';
import * as sql from './sql';

const NONE: ReadonlySet<string> = new Set();

export interface RegisterInput {
  tableName: string;
  surql: string;
  params: Record<string, unknown>;
  ttl: QueryTimeToLive;
  plan?: QueryPlan;
  /** True when initiated by `db.preload` (background warm-up, `low` priority). */
  preload?: boolean;
}

/**
 * Register a query locally: compute its keys, read the durable `_00_view`
 * row, build the SSP local view and publish the entry. Returns as soon as the
 * entry exists (the first paint comes from `materialize`); the remote
 * registration is dispatched, never awaited.
 *
 * Where the local store kept what this query's render read in an earlier page
 * load (the row store's paint cache), the entry is born holding those rows,
 * so the first subscriber renders them at once and never an empty list. They
 * are rows to paint from, not a result: the entry is neither notified nor
 * answered by them, and `materialize` runs as for any new query and replaces
 * them when its read says otherwise.
 */
/**
 * The rows `materialize` is about to read for a new entry, as the store
 * remembers them from the last page load: the same render set, the same
 * read, the same rule for what may show. `null` when the store keeps none.
 */
function* paintedRows(entry: QueryEntry): Saga<Record<string, unknown>[] | null> {
  const plan = entry.def.plan;
  if (!plan) return null;
  const [ov, known] = (yield fx.state.read((s) => [overlay(s), entry.lifecycle.phase === 'cold' ? vouched(s) : NONE])) as [
    Overlay,
    ReadonlySet<string>,
  ];
  const read = renderRead(entry, ov, known);
  try {
    const rows = (yield paintEffect(plan, entry.def.params, read.ids, paintKeyOf(entry.def, read.ids))) as
      | Record<string, unknown>[]
      | null
      | undefined;
    return Array.isArray(rows) && rows.length > 0 ? read.shows(rows) : null;
  } catch {
    // Painting early is a bonus: the render that follows does not depend on it.
    return null;
  }
}

export function* registerLocal(env: SagaEnv, input: RegisterInput): Saga<QueryHash> {
  const sessionId = (yield fx.state.read((s) => s.sessionId)) as string | null;
  const hash = (yield fx.hash(queryHashInput(input, sessionId))) as string;
  // Cancel any deferred deregisterQuery eviction before it can fire between
  // `query.run()` and `subscribe()`.
  yield fx.timer.clear(`evict:${hash}`);
  const status = (yield fx.state.read((s) => (s.queries.has(hash) ? 'active' : s.registering.has(hash) ? 'pending' : 'new'))) as
    | 'active'
    | 'pending'
    | 'new';
  if (status === 'active') {
    if (!input.preload) yield fx.state.update(R.promoteToForeground(hash));
    return hash;
  }
  if (status === 'pending') {
    yield fx.state.wait((s) => !s.registering.has(hash));
    if (!input.preload) yield fx.state.update(R.promoteToForeground(hash));
    return hash;
  }
  yield fx.state.update(R.beginRegistering(hash));
  try {
    const viewKey = (yield fx.hash(viewKeyInput(input))) as string;
    let viewRow: unknown = null;
    try {
      viewRow = yield fx.local.getById(sql.VIEW_TABLE, sql.viewRecordId(viewKey));
    } catch {
      viewRow = null;
    }
    const view = parseViewRow(viewRow);
    const now = (yield fx.now()) as number;
    const reg = (yield fx.ssp.register({
      queryHash: hash,
      surql: input.surql,
      params: input.params,
      ttl: input.ttl,
      tableName: input.tableName,
    })) as RegisterResult;
    const entry: QueryEntry = {
      def: {
        id: new RecordId('_00_query', hash),
        hash,
        viewKey,
        surql: input.surql,
        params: input.params,
        plan: input.plan,
        ttl: input.ttl,
        ttlMs: parseDuration(input.ttl),
        tableName: input.tableName,
        createdAt: now,
      },
      lifecycle: seedLifecycle(isResolvedBefore(view)),
      remoteArray: view?.ids ?? [],
      localArray: reg.localArray,
      subqueryRemoteArray: [],
      records: [],
      serverState: null,
      subscribers: 0,
      preloaded: input.preload === true,
      lastSubscriberLeftAt: now,
      lastHeartbeatAt: null,
      lastPolledAt: null,
      registerAttempts: 0,
      viewLostCount: 0,
      viewLostRetryAt: null,
      telemetry: { ...emptyTelemetry(), registrationTimings: reg.timings },
    };
    const painted = yield* paintedRows(entry);
    yield fx.state.update(R.putQuery(painted ? { ...entry, records: painted } : entry));
    yield fx.dispatch({ type: 'EnsureRegistered' });
    return hash;
  } finally {
    yield fx.state.update(R.endRegistering(hash));
  }
}

/**
 * Make the remote match the desired set: start a registration for every
 * query that has none. Idempotent. With `requireAuth` (after a reconnect or
 * while degraded) it first waits for `$auth.id` to be visible on the socket:
 * a register issued before that stamps the view with an empty identity.
 */
export function* ensureRegistered(env: SagaEnv, opts: { requireAuth?: boolean; attempt?: number } = {}): Saga<void> {
  const [hashes, userId, rekeying] = (yield fx.state.read((s) => [desiredRegistrations(s), s.userId, s.rekeying])) as [
    QueryHash[],
    string | null,
    boolean,
  ];
  if (hashes.length === 0 || rekeying) return;
  if (opts.requireAuth && userId !== null) {
    if (!(yield* identityVisible(env))) {
      const attempt = (opts.attempt ?? 0) + 1;
      if (attempt >= AUTH_READY_MAX_ATTEMPTS) {
        yield fx.emit({ type: 'log', level: 'warn', message: 'auth identity never became visible; not registering', data: { attempt } });
        return;
      }
      yield fx.timer.set('ensure-registered', AUTH_READY_RETRY_MS, { type: 'EnsureRegistered', requireAuth: true, attempt });
      return;
    }
  }
  for (const hash of hashes) yield fx.dispatch({ type: 'RegisterRemote', hash });
}

/** Whether the socket already runs statements as the signed-in user. */
export function* identityVisible(env: SagaEnv): Saga<boolean> {
  try {
    const res = (yield fx.remote.query('RETURN $auth.id', undefined, env.remoteTimeoutMs, 'high')) as StatementResult[];
    return res[0]?.status === 'OK' && res[0].result != null;
  } catch {
    return false;
  }
}

const stmt = (results: StatementResult[], i: number): StatementResult | undefined => results[i];

/**
 * The SSP answers a registration whose shape is not on the query allowlist
 * with HTTP 403 `{"error":"not_allowlisted"}`. It reaches the client as the
 * `fn::query::register` statement error carrying SurrealDB's http error text
 * (status reason and/or body), and no retry can change the answer.
 */
export const isNotAllowlisted = (error: unknown): boolean =>
  /not_allowlisted|\b403\b|forbidden/i.test(String((error as { message?: unknown })?.message ?? error));

/**
 * The entry no longer names the remote id this registration sent: a salt
 * rotation (`rebindQueries`) re-keyed it while the request was out, and
 * seeded a fresh lifecycle for the new id.
 */
const movedOff = (current: QueryEntry, sent: QueryEntry): boolean => String(current.def.id) !== String(sent.def.id);

/**
 * Release the id a superseded registration sent and register the new one.
 * The re-key's own `RegisterRemote` for this hash joined the run still in
 * flight (the lane dedupes per hash), so it is armed again on a timer, which
 * fires once this run has left the lane.
 */
function* handOff(hash: QueryHash, sent: QueryEntry): Saga<void> {
  yield fx.dispatch({ type: 'ReleaseSuperseded', ids: [sent.def.id] });
  yield fx.timer.set(`register:${hash}`, 0, { type: 'RegisterRemote', hash });
}

/**
 * One remote registration: `fn::query::register` plus the edge/meta/children
 * read in ONE request, then membership application. Concurrent with every
 * other registration; retried on its own backoff; stops when the entry is
 * gone.
 *
 * An answer that lands after the query moved to a new id applies nothing:
 * the membership and the `registered` flag belong to the id it sent, which
 * this page no longer uses, so it releases that id and leaves the new one to
 * the registration the re-key dispatched. Marking the new id registered from
 * the old id's answer meant the new id was never registered, and nothing
 * ever named the old one again.
 */
export function* registerRemote(env: SagaEnv, hash: QueryHash, retry = false): Saga<void> {
  const state = (yield fx.state.read((s) => s)) as ClientState;
  const entry = state.queries.get(hash);
  if (!entry) return;
  const { remote } = entry.lifecycle;
  if (remote === 'registered' || remote === 'failed' || (remote === 'registering' && !retry)) return;
  // A query that already shows rows (cached or live) only re-verifies them
  // here: the cycle holds `fetching` but is not traffic the user waits on.
  // Only pure `db.preload` registrations run at `low` priority; a foreground
  // view's first registration runs before `subscribe()` attaches and must get
  // `high` (cold) or `normal` (warm).
  const background = entry.lifecycle.phase !== 'cold';
  const isPreloadOnly = entry.preloaded && entry.subscribers === 0;
  const priority: QueryPriority = isPreloadOnly ? 'low' : background ? 'normal' : 'high';
  let superseded = false;
  yield fx.state.update(
    R.compose(R.applyLifecycle(hash, { type: 'remote-registering' }), R.applyLifecycle(hash, { type: 'fetch-begin', background }))
  );
  try {
    const table = listRefTable(env, state);
    const results = (yield fx.remote.query(
      sql.registerSelect(table),
      sql.registerVars({
        id: entry.def.id,
        surql: entry.def.surql,
        params: { ...entry.def.params },
        ttl: entry.def.ttl,
        ...(state.ownerSecret ? { owner: state.ownerSecret } : {}),
      }),
      env.remoteTimeoutMs,
      priority
    )) as StatementResult[];
    const answered = (yield fx.state.read((s) => s.queries.get(hash))) as QueryEntry | undefined;
    if (!answered) return;
    superseded = movedOff(answered, entry);
    if (superseded) {
      yield* handOff(hash, entry);
      return;
    }
    const register = stmt(results, 0);
    if (!register || register.status === 'ERR') throw new Error(register?.status === 'ERR' ? register.error : 'register returned nothing');
    const answer = (r: StatementResult | undefined): unknown => (r?.status === 'OK' ? r.result : FAILED);
    const snap = snapshotFromSingle(
      answer(stmt(results, 1)) as never,
      answer(stmt(results, 2)) as never,
      answer(stmt(results, 3)) as never
    );
    if (!snap) {
      // Registered, but the read-back did not answer. That says nothing about
      // the row, so read membership again rather than guess: a guess of
      // "gone" re-registered the query, and under load the next read-back
      // failed the same way.
      yield fx.state.update(R.compose(R.applyLifecycle(hash, { type: 'remote-registered' }), R.resetRegisterAttempts(hash)));
      yield fx.emit({ type: 'log', level: 'debug', message: 'registration read-back did not answer; re-reading membership', data: { hash } });
      yield* markMembershipDirty([hash]);
      yield fx.dispatch({ type: 'SyncOutcome', ok: false, error: 'registration read-back failed' });
      return;
    }
    const outcome = yield* applyMembership(hash, snap.primary, snap.meta);
    // Registered, and the row is gone again (a scheduler restart wipes them,
    // a late release of the same id deletes it). A cold query holds nothing
    // to miss, so this read as "ignored", the query counted as registered,
    // and it stayed on its loader until the heartbeat, half a TTL away.
    if (outcome === 'ignored' && !snap.meta.present) throw new Error('registered, but the view row is missing');
    if (outcome === 'ignored' && snap.meta.present && snap.meta.state === 'materializing') {
      yield fx.state.update(R.compose(R.markMembershipDirty([hash]), R.setMembershipReread(hash, 1)));
      // Never later than a read already due: resetting `'membership'` on every
      // registration of a cold-boot burst pushed the first query's read out
      // until after the last registration finished.
      yield* armMembershipRead(MATERIALIZING_REREAD_LADDER_MS[0]);
    }
    yield* applySubqueryChildren(hash, snap.subquery);
    yield fx.state.update(R.compose(R.applyLifecycle(hash, { type: 'remote-registered' }), R.resetRegisterAttempts(hash)));
    // A brand-new account's (or TTL-reclaimed) `_00_list_ref_user_<id>` table
    // only exists once the SSP has filed its first view, so the LIVE
    // subscription opened at boot/sign-in failed with "table does not exist"
    // and left `liveUuid` null for the whole session. Re-arm LIVE now that the
    // table exists (a no-op when LIVE is already up).
    const needsLive = (yield fx.state.read(
      (s) => s.tabRole !== 'follower' && receivesMembership(env, s) && s.sync.liveUuid === null
    )) as boolean;
    if (needsLive) yield fx.dispatch({ type: 'LiveStart' });
    // The poll starts at boot before any view exists, and every tick with
    // nothing to read counts as idle: by the time the first views register it
    // has coasted toward its cap, and a view whose edges LIVE missed waited it
    // out. Snap it back to base, as a LIVE event does. Only when it had backed
    // off: a `set` replaces the pending timer, so re-arming on every
    // registration of a burst would push the poll out instead.
    const streak = (yield fx.state.read((s) => s.sync.pollIdleStreak)) as number;
    if (streak > 0) {
      yield fx.state.update(R.patchSync({ pollIdleStreak: 0 }));
      yield fx.timer.set('poll', env.pollBaseMs, { type: 'PollTick' });
    }
    yield fx.dispatch({ type: 'SyncOutcome', ok: true });
  } catch (error) {
    const current = (yield fx.state.read((s) => s.queries.get(hash))) as QueryEntry | undefined;
    if (!current) return;
    // A request that timed out may still land: release its id all the same.
    superseded = movedOff(current, entry);
    if (superseded) {
      yield* handOff(hash, entry);
      return;
    }
    if (isNotAllowlisted(error)) {
      yield fx.state.update(R.applyLifecycle(hash, { type: 'remote-failed' }));
      yield fx.emit({
        type: 'log',
        level: 'error',
        message: 'query refused: not allowlisted',
        data: {
          hash,
          table: entry.def.tableName,
          surql: entry.def.surql,
          params: Object.keys(entry.def.params),
          hint: 'Add or regenerate the query allowlist: spky generate, then spky deploy (or restart spky dev).',
        },
      });
      yield fx.dispatch({ type: 'SyncOutcome', ok: false, error });
      return;
    }
    const attempts = current.registerAttempts + 1;
    yield fx.state.update(R.bumpRegisterAttempts(hash));
    yield fx.emit({ type: 'log', level: 'warn', message: 'remote registration failed', data: { hash, attempts, error } });
    yield fx.dispatch({ type: 'SyncOutcome', ok: false, error });
    if (attempts >= REGISTER_MAX_RETRIES) {
      yield fx.state.update(R.applyLifecycle(hash, { type: 'remote-failed' }));
    } else {
      yield fx.timer.set(`register:${hash}`, backoffMs(attempts), { type: 'RegisterRemote', hash, retry: true });
    }
  } finally {
    // A re-key seeded a fresh lifecycle: this cycle's begin is not in it.
    const stillThere = (yield fx.state.read((s) => s.queries.has(hash))) as boolean;
    if (stillThere && !superseded) yield fx.state.update(R.applyLifecycle(hash, { type: 'fetch-end', background }));
  }
}

/**
 * Hand back remote ids this page registered and no longer uses: a query
 * moved to a new salt (sign-up, sign-in, sign-out, impersonation) while its
 * old id was registered or on its way. Nothing names the old id again, not
 * the heartbeat, not the pagehide beacon, so it used to hold a live view
 * until its TTL ran out, and the SSP fanned every change to a row it held out
 * to it. Best-effort: a row the caller may no longer touch (another
 * principal's) or a failed request is left to the TTL sweep, as before.
 */
export function* releaseSuperseded(env: SagaEnv, ids: ReadonlyArray<QueryEntry['def']['id']>): Saga<void> {
  if (ids.length === 0) return;
  const sessionIds = (yield fx.service('remote.sessionIds')) as readonly string[];
  const batch = sql.releaseBatch(ids, sessionIds);
  try {
    yield fx.remote.query(batch.sql, batch.vars, env.remoteTimeoutMs, 'low');
  } catch (error) {
    yield fx.emit({ type: 'log', level: 'debug', message: 'superseded view release failed; the TTL sweep reclaims it', data: { ids: ids.map(String), error } });
  }
}
