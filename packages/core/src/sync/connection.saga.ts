import type { ConnectionState } from '../types';
import type { Saga } from '../kernel/saga';
import { fx } from '../kernel/effects';
import { RECONNECT_REFETCH_COOLDOWN_MS, SHORT_OUTAGE_MS } from '../kernel/constants';
import type { ClientState } from '../state/client-state';
import * as R from '../state/reducers';
import { activeHashes, desiredRegistrations, pendingMutationCount } from '../state/selectors';
import type { SagaEnv } from '../query/env';
import { markMembershipDirty } from '../query/membership.saga';
import { identityVisible } from '../query/register.saga';
import { liveInvalidate, liveStart } from './live.saga';
import { nextHealth, selfHealDelayMs } from './policy';

/**
 * Transport state changes. A drop invalidates the live query and arms a
 * resubscribe. The next `connected` restarts LIVE and drains the outbox;
 * outside the burst cooldown it also drops every remote registration so
 * `ensureRegistered` rebuilds them behind the `$auth.id` gate. A signed-in
 * client back within `SHORT_OUTAGE_MS` only catches up (`catchUp`).
 */
export function* connectionChanged(env: SagaEnv, connection: ConnectionState): Saga<void> {
  const state = (yield fx.state.read((s) => s)) as ClientState;
  yield fx.state.update(R.setConnection(connection));
  if (connection === 'disconnected' || connection === 'reconnecting') {
    const at = state.sync.droppedAt ?? ((yield fx.now()) as number);
    yield fx.state.update(R.patchSync({ needsResubscribe: true, droppedAt: at }));
    yield* liveInvalidate();
    return;
  }
  if (connection !== 'connected' || !state.sync.needsResubscribe) return;
  const now = (yield fx.now()) as number;
  const { lastReconnectRefetchAt: last, droppedAt } = state.sync;
  // An anonymous view answers only to the sessions registered on it, and this
  // is a new one: it registers again, as before.
  if (state.userId !== null && droppedAt !== null && now - droppedAt < SHORT_OUTAGE_MS) {
    const visible = yield* identityVisible(env);
    // Dropped again while asking: the next `connected` does this instead.
    if ((yield fx.state.read((s) => s.sync.health.connection)) !== 'connected') return;
    if (visible) {
      yield* catchUp(env);
      return;
    }
  }
  yield fx.state.update(R.patchSync({ droppedAt: null }));
  if (last !== null && now - last < RECONNECT_REFETCH_COOLDOWN_MS) {
    // The cooldown only spares the server a re-registration storm. The views
    // the last refetch registered are still on the server, but LIVE died with
    // the socket and nothing else restarts it: skipping it here left the
    // client on the membership poll until a reconnect outside the window.
    //
    // A registration that gave up while the client was away is the
    // exception: it is on no server, and nothing else re-drives it while
    // other sync rounds succeed (self-heal runs only while degraded), so its
    // query stayed empty until a reconnect outside the window. It starts over
    // here.
    const failed = (yield fx.state.read((s) =>
      [...s.queries.values()].filter((e) => e.lifecycle.remote === 'failed').map((e) => e.def.hash)
    )) as string[];
    yield fx.state.update(
      R.compose(
        R.patchSync({ needsResubscribe: false }),
        ...failed.flatMap((hash) => [R.applyLifecycle(hash, { type: 'remote-dropped' }), R.resetRegisterAttempts(hash)])
      )
    );
    if (failed.length > 0) yield fx.dispatch({ type: 'EnsureRegistered', requireAuth: true, attempt: 0 });
  } else {
    yield fx.state.update(
      R.compose(
        R.patchSync({ needsResubscribe: false, lastReconnectRefetchAt: now }),
        ...[...state.queries.values()]
          .filter((e) => e.lifecycle.remote !== 'unregistered')
          .map((e) => R.applyLifecycle(e.def.hash, { type: 'remote-dropped' }))
      )
    );
    yield fx.dispatch({ type: 'EnsureRegistered', requireAuth: true });
  }
  yield fx.dispatch({ type: 'LiveStart' });
  yield fx.dispatch({ type: 'Drain' });
}

/**
 * The socket is back before any view expired. They are all still registered
 * and the SSP kept publishing into them, so one batched membership read says
 * what was missed, where registering all of them again took seconds on a small
 * database. LIVE comes first: a change between the two is then in the read or
 * on LIVE, never in neither. A view that did go away reads as lost and
 * registers again on its own.
 */
function* catchUp(env: SagaEnv): Saga<void> {
  const failed = (yield fx.state.read((s) =>
    [...s.queries.values()].filter((e) => e.lifecycle.remote === 'failed').map((e) => e.def.hash)
  )) as string[];
  yield fx.state.update(
    R.compose(
      R.patchSync({ needsResubscribe: false, droppedAt: null, pollIdleStreak: 0 }),
      ...failed.flatMap((hash) => [R.applyLifecycle(hash, { type: 'remote-dropped' }), R.resetRegisterAttempts(hash)])
    )
  );
  yield* liveStart(env);
  const hashes = (yield fx.state.read(activeHashes)) as string[];
  if (hashes.length > 0) yield* markMembershipDirty(hashes);
  yield fx.dispatch({ type: 'EnsureRegistered', requireAuth: true, attempt: 0 });
  yield fx.dispatch({ type: 'Drain' });
}

/** Fold one sync round's outcome into health; start / stop self-heal. */
export function* syncOutcome(env: SagaEnv, ok: boolean, error?: unknown): Saga<void> {
  const sync = (yield fx.state.read((s) => s.sync)) as ClientState['sync'];
  const next = nextHealth({ health: sync.health, consecutiveFailures: sync.consecutiveFailures, hasSyncedOnce: sync.hasSyncedOnce }, ok, error, env.degradeAfter);
  yield fx.state.update(
    R.compose(R.setHealth(next.health), R.patchSync({ consecutiveFailures: next.consecutiveFailures, hasSyncedOnce: next.hasSyncedOnce }))
  );
  if (next.degradedNow) {
    yield fx.state.update(R.patchSync({ selfHealAttempts: 0 }));
    yield fx.timer.set('heal', selfHealDelayMs(0), { type: 'SelfHealTick' });
  }
  if (next.recoveredNow) yield fx.timer.clear('heal');
}

/**
 * While degraded: re-drive whatever can prove the server is back, on a
 * growing backoff. Retry the outbox first, then the registrations (failed
 * ones included, behind the identity gate), else a bare probe.
 */
export function* selfHealTick(env: SagaEnv): Saga<void> {
  const state = (yield fx.state.read((s) => s)) as ClientState;
  if (state.sync.health.status !== 'degraded') return;
  const attempt = state.sync.selfHealAttempts + 1;
  yield fx.state.update(R.patchSync({ selfHealAttempts: attempt }));
  const failed = [...state.queries.values()].filter((e) => e.lifecycle.remote === 'failed').map((e) => e.def.hash);
  if (pendingMutationCount(state) > 0) {
    yield fx.dispatch({ type: 'Drain' });
  } else if (desiredRegistrations(state).length > 0 || failed.length > 0) {
    if (failed.length > 0) yield fx.state.update(R.compose(...failed.map((h) => R.applyLifecycle(h, { type: 'remote-dropped' }))));
    yield fx.dispatch({ type: 'EnsureRegistered', requireAuth: true });
  } else {
    try {
      yield fx.remote.query('RETURN true', undefined, env.remoteTimeoutMs);
      yield fx.dispatch({ type: 'SyncOutcome', ok: true });
    } catch (error) {
      yield fx.dispatch({ type: 'SyncOutcome', ok: false, error });
    }
  }
  yield fx.timer.set('heal', selfHealDelayMs(attempt), { type: 'SelfHealTick' });
}
