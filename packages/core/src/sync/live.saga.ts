import type { EdgeDelta, InlineRow, QueryHash } from '../types';
import type { Saga } from '../kernel/saga';
import { fx } from '../kernel/effects';
import type { ClientState } from '../state/client-state';
import * as R from '../state/reducers';
import { queriesOfRemoteIds } from '../state/selectors';
import type { SagaEnv } from '../query/env';
import { listRefTable } from '../query/env';
import { applyEdgeDeltas, markMembershipDirty } from '../query/membership.saga';
import { landChunk } from '../query/fetch.saga';

/**
 * LIVE on the session's `_00_list_ref` table. A row joining a live view is
 * committed straight from its edge; any other event marks its query's
 * membership dirty and the batched re-read decides. Followers get the dirt
 * relayed by the leader.
 *
 * When the subscription was opened with the body joined on
 * (`liveInlineBodies`) the event ALSO carries the changed row. That is an
 * optimisation on top, never a source of truth: the row is landed exactly as a
 * fetched body would be, so a notification the server drops costs nothing but
 * the round trip it would have saved.
 */
export function* liveStart(env: SagaEnv): Saga<void> {
  const state = (yield fx.state.read((s) => s)) as ClientState;
  if (state.tabRole === 'follower') return;
  // Not before boot has restored the session: the table depends on who is
  // signed in. Boot opens the socket early, so a subscription asked for
  // before the restore (a tab resuming leadership on reload) would land on
  // the anonymous `_00_list_ref`, to be killed and redone a moment later.
  // Boot's `startRemote` subscribes once the session is known.
  if (state.sessionId === null) return;
  const table = listRefTable(env, state);
  if (state.sync.liveUuid && state.sync.liveTable === table) return;
  if (state.sync.liveUuid && state.sync.health.connection === 'connected') {
    try {
      yield fx.remote.kill(state.sync.liveUuid);
    } catch (error) {
      yield fx.emit({ type: 'log', level: 'debug', message: 'kill of the previous live query failed', data: { error } });
    }
  }
  yield fx.state.update(R.patchSync({ liveUuid: null, liveTable: null }));
  try {
    const uuid = (yield fx.remote.live(table)) as string;
    yield fx.state.update(R.patchSync({ liveUuid: uuid, liveTable: table }));
  } catch (error) {
    yield fx.emit({ type: 'log', level: 'warn', message: 'live subscription failed; the poll covers membership', data: { table, error } });
  }
}

/** The socket dropped: the server-side live query is gone with it. */
export function* liveInvalidate(): Saga<void> {
  yield fx.state.update(R.patchSync({ liveUuid: null, liveTable: null }));
}

/**
 * One or more edges of these views changed on the server (`remoteIds`, see
 * `queriesOfRemoteIds`). A row joining a live view (`deltas`) is committed at
 * once; anything else marks the query dirty for the batched re-read.
 */
export function* liveChange(env: SagaEnv, remoteIds: string[], rows?: InlineRow[], deltas?: EdgeDelta[]): Saga<void> {
  const [known, role, streak] = (yield fx.state.read((s) => [queriesOfRemoteIds(s, remoteIds), s.tabRole, s.sync.pollIdleStreak])) as [
    Map<QueryHash, string>,
    ClientState['tabRole'],
    number,
  ];
  if (known.size === 0) return;
  // Zeroing the streak only decides the delay the NEXT tick picks: `pollTick`
  // arms its timer at the end of a tick, so a page that had coasted up to the
  // 5s cap still waited out that armed timer. When the poll is the thing that
  // catches a change (a notification the server dropped, a row LIVE never
  // carried) that made the worst case 5s even though LIVE had just proved the
  // page was active. Re-arm at the base cadence too, so the safety net is back
  // under us immediately.
  //
  // Only when the poll had actually backed off. A `set` on the same key
  // replaces the pending timer, so re-arming on every event while LIVE is
  // delivering faster than `pollBaseMs` would push the poll out forever and
  // starve the full-membership reconciliation it exists to provide. A streak
  // of 0 means the cadence is already base and there is nothing to correct.
  if (streak > 0) {
    yield fx.state.update(R.patchSync({ pollIdleStreak: 0 }));
    yield fx.timer.set('poll', env.pollBaseMs, { type: 'PollTick' });
  }
  // Before marking membership dirty: recording the version here is what makes
  // the re-read's `planFetch` find nothing left to pull for this row.
  if (rows && rows.length > 0) yield* landInlineRows(env, rows);
  // The edge says what a re-read would: commit it, and spare the round trip
  // that used to sit between every remote edit and its render.
  const joined = [...known].flatMap(([hash, id]) => (deltas ?? []).filter((d) => d.hash === id).map((d) => ({ ...d, hash })));
  const settled = joined.length > 0 ? yield* applyEdgeDeltas(joined) : new Set<QueryHash>();
  const dirty = [...known.keys()].filter((h) => !settled.has(h));
  if (dirty.length > 0) yield* markMembershipDirty(dirty);
  // As the ids they were found by: the other tab files its queries its own way.
  if (role === 'leader') yield fx.emit({ type: 'tabs:broadcast', message: { type: 'membership-dirty', hashes: [...new Set(known.values())] } });
}

/**
 * Land bodies that rode in on the notification. Rows already held at this
 * version or newer are dropped: one edit bumps the edge in every view holding
 * the row, so the same body arrives once per view.
 */
function* landInlineRows(env: SagaEnv, rows: InlineRow[]): Saga<void> {
  const state = (yield fx.state.read((s) => s)) as ClientState;
  const fresh = new Map<string, InlineRow>();
  for (const row of rows) {
    if ((state.versions.get(row.id) ?? -1) >= row.version) continue;
    const held = fresh.get(row.id);
    if (!held || held.version < row.version) fresh.set(row.id, row);
  }
  if (fresh.size === 0) return;
  const picked = [...fresh.values()];
  const epoch = (yield fx.local.epoch()) as number;
  const landed = yield* landChunk(
    env,
    picked.map((r) => r.id),
    picked.map((r) => r.record),
    new Map(picked.map((r) => [r.id, r.version] as const)),
    state,
    epoch
  );
  if (!landed) {
    yield fx.emit({ type: 'log', level: 'debug', message: 'inline live body not landed; the fetch path will pull it', data: { ids: picked.map((r) => r.id) } });
  }
}
