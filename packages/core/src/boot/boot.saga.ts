import type { Saga } from '../kernel/saga';
import type { Settled } from '../kernel/effects';
import { fx } from '../kernel/effects';
import type { ClientState } from '../state/client-state';
import * as R from '../state/reducers';
import { ANON_USER_ID } from '../modules/ref-tables';
import type { SagaEnv } from '../query/env';
import * as sql from '../query/sql';
import { loadOutbox } from '../mutation/push.saga';
import { loadViews } from '../query/lifecycle.saga';
import { GC_BOOT_DELAY_MS } from '../kernel/constants';

export interface BootOptions {
  /** A shared-tabs coordinator is available: ask it for a role instead of opening the store alone. */
  sharedTabs: boolean;
}

/**
 * Local boot. Everything awaited here is network-free: the store opens,
 * the schema provisions, the SSP starts, the session is restored from the
 * cached token, the outbox is mirrored. The network half (`startRemote`) is
 * dispatched as soon as the session is restored, so the socket handshake runs
 * in the background alongside the rest of the local work; `localReady` flips
 * at the end.
 */
export function* boot(env: SagaEnv, opts: BootOptions): Saga<void> {
  // The socket handshake needs none of the local work below (store, SSP,
  // tabs): start it now so its round trips overlap with them.
  yield fx.service('remote.preconnect');
  const bucket = ((yield fx.service('hint.read')) as string | null) ?? ANON_USER_ID;
  let shared = false;
  let sspError: unknown = null;
  // Overlap WASM initialization (`ssp.init`) with opening the local store /
  // shared-tabs election: neither depends on the other.
  if (opts.sharedTabs) {
    const [tabsRes, sspRes] = (yield fx.all([fx.service('tabs.start', bucket), fx.service('ssp.init')])) as [Settled, Settled];
    if (tabsRes.ok) {
      yield fx.state.update(R.setTabRole(tabsRes.value as ClientState['tabRole']));
      shared = true;
    } else {
      yield fx.emit({ type: 'log', level: 'warn', message: 'shared tabs unavailable; booting solo', data: { error: tabsRes.error } });
    }
    if (!sspRes.ok) sspError = sspRes.error;
  } else {
    const [localRes, sspRes] = (yield fx.all([fx.service('local.connect', bucket), fx.service('ssp.init')])) as [Settled, Settled];
    if (!localRes.ok) throw localRes.error;
    if (!sspRes.ok) sspError = sspRes.error;
  }
  if (sspError) throw sspError;
  if (!shared && opts.sharedTabs) yield fx.service('local.connect', bucket);
  yield fx.state.update(R.setIdentity({ bucketId: bucket }));
  if ((yield fx.service('local.usesSurqlSchema')) as boolean) yield fx.service('migrator.provision');
  yield fx.service('ssp.setPermissions');

  const restoredUserId = (yield fx.service('auth.restoreSession')) as string | null;
  const authId = (yield fx.service('auth.sessionAuthId')) as string | null;
  // A reload keeps the salt its tab had, so registrations land on warm views,
  // and the owner secret those views answer to.
  const left = (yield fx.service('salt.take', authId)) as { salt: string; owner: string | null } | null;
  const salt = (left?.salt ?? (yield fx.id('salt'))) as string;
  const ownerSecret = (left?.owner ?? (yield fx.id('owner'))) as string;
  yield fx.state.update(R.setIdentity({ sessionId: salt, userId: restoredUserId, saltUserId: authId, ownerSecret }));
  yield fx.service('crdt.setSessionId', salt);
  if (restoredUserId) yield fx.service('ssp.setSessionAuth', authId, (yield fx.service('auth.access')) as string | null);

  // Kick off the remote socket handshake now (background, non-blocking) so it
  // overlaps with local view/outbox loading and circuit priming.
  yield fx.dispatch({ type: 'StartRemote' });
  yield* migrateWindowToView();
  yield* loadViews();
  yield fx.dispatch({ type: 'WarmBlobs' });

  // Before the prime: it tells the circuit which rows hold a pending local
  // write, so their locally bumped versions do not pass for the server's.
  yield* loadOutbox(env);
  yield fx.dispatch({ type: 'PrimeCircuit' });
  yield fx.service('window.attach');
  yield fx.service('features.init');
  yield fx.service('releases.init');
  yield fx.dispatch({ type: 'LifecycleTick' });
  yield fx.timer.set('gc', GC_BOOT_DELAY_MS, { type: 'GcTick' });
  yield fx.state.update(R.setIdentity({ localReady: true }));
}

/** One-time copy of the legacy `_00_window` rows into `_00_view`. */
export function* migrateWindowToView(): Saga<void> {
  try {
    const countRes = (yield fx.local.query(sql.countViewRows())) as unknown[];
    const countRow = Array.isArray(countRes?.[0]) ? (countRes[0] as Array<{ count?: number }>)[0] : undefined;
    if ((countRow?.count ?? 0) > 0) return;
    const legacy = (yield fx.local.query(sql.readLegacyViewRows())) as unknown[];
    const rows = Array.isArray(legacy?.[0]) ? (legacy[0] as Array<Record<string, unknown>>) : [];
    for (const row of rows) {
      const key = typeof row.id === 'string' ? row.id.slice(row.id.indexOf(':') + 1) : String((row.id as { id?: unknown })?.id ?? '');
      if (!key || !Array.isArray(row.ids)) continue;
      yield fx.local.upsert(sql.VIEW_TABLE, sql.viewRecordId(key), { ids: row.ids, confirmed: row.confirmed === true, updatedAt: row.updatedAt ?? 0 }, 'replace');
    }
  } catch (error) {
    yield fx.emit({ type: 'log', level: 'debug', message: 'window -> view migration skipped', data: { error } });
  }
}

/**
 * The network half of boot: connect, verify the restored session, then let
 * membership, LIVE, the poll and the outbox start. Every step is best-effort.
 */
export function* startRemote(): Saga<void> {
  let connected = false;
  try {
    yield fx.service('remote.connect');
    connected = true;
  } catch (error) {
    yield fx.emit({ type: 'log', level: 'warn', message: 'remote connect failed; running from the local store', data: { error } });
  }
  yield fx.service('supervisor.start');
  if (connected) {
    // `remote.connect()` already selected the namespace/database and
    // authenticated with the restored token. Start LIVE, registrations, the
    // poll and the outbox immediately instead of blocking them behind
    // `auth.init()`'s full user-row fetch.
    yield fx.dispatch({ type: 'LiveStart' });
    yield fx.dispatch({ type: 'EnsureRegistered' });
    yield fx.dispatch({ type: 'PollTick' });
    yield fx.dispatch({ type: 'Drain' });
    try {
      yield fx.service('auth.init');
    } catch (error) {
      yield fx.emit({ type: 'log', level: 'warn', message: 'auth verification failed; keeping the restored session', data: { error } });
    }
    return;
  }
  try {
    yield fx.service('auth.init');
  } catch (error) {
    yield fx.emit({ type: 'log', level: 'warn', message: 'auth verification failed; keeping the restored session', data: { error } });
  }
  yield fx.dispatch({ type: 'LiveStart' });
  yield fx.dispatch({ type: 'EnsureRegistered' });
  yield fx.dispatch({ type: 'PollTick' });
  yield fx.dispatch({ type: 'Drain' });
}

/** Fill the circuit from the local store; `primed` flips even on failure so fetches never hang. */
export function* primeCircuit(): Saga<void> {
  const pending = (yield fx.state.read((s) => s.outbox.map((i) => i.recordId))) as string[];
  try {
    yield fx.service('ssp.prime', pending);
  } catch (error) {
    yield fx.emit({ type: 'log', level: 'warn', message: 'circuit prime failed; starting empty', data: { error } });
  } finally {
    yield fx.state.update(R.setIdentity({ primed: true }));
  }
}

export function* versionsPrimed(entries: Array<readonly [string, number]>): Saga<void> {
  yield fx.state.update(R.setVersions(entries));
}

/**
 * The page is going away for good: leave the salt for a reload of this tab,
 * then hand this tab's views back to the server. The release is deferred
 * server-side (`fn::query::leave`), so a reload that re-registers within the
 * grace finds its views still warm.
 */
export function* pageHide(): Saga<void> {
  const [salt, saltUserId, ownerSecret, ids] = (yield fx.state.read((s) => [
    s.sessionId,
    s.saltUserId,
    s.ownerSecret,
    [...s.queries.values()].filter((e) => e.lifecycle.remote === 'registered').map((e) => e.def.id),
  ])) as [string | null, string | null, string | null, unknown[]];
  if (salt) yield fx.service('salt.leave', salt, saltUserId, ownerSecret);
  if (ids.length > 0) yield fx.service('remote.releaseViews', ids);
}

export function* warmBlobs(): Saga<void> {
  const bucket = ((yield fx.state.read((s) => s.bucketId)) as string | null) ?? ANON_USER_ID;
  try {
    yield fx.service('blobs.start', bucket);
  } catch (error) {
    yield fx.emit({ type: 'log', level: 'warn', message: 'blob cache failed to start', data: { error } });
  }
}
