import { describe, expect, it } from 'vitest';
import { runPure } from '../testing/run-pure';
import { buildEntry, buildOutboxItem, buildState } from '../testing/build';
import * as R from '../state/reducers';
import { defaultEnv } from '../query/env';
import { connectionChanged, selfHealTick, syncOutcome } from './connection.saga';

const env = defaultEnv({ tables: [] } as any);

describe('connectionChanged', () => {
  it('a drop arms resubscribe and invalidates LIVE; the initial connect does nothing else', async () => {
    const s = R.patchSync({ liveUuid: 'u', liveTable: 't' })(buildState());
    const dropped = await runPure(connectionChanged(env, 'reconnecting'), { state: s });
    expect(dropped.state.sync).toMatchObject({ needsResubscribe: true, liveUuid: null, health: { connection: 'reconnecting' } });
    const first = await runPure(connectionChanged(env, 'connected'), { state: buildState() });
    expect(first.dispatched).toEqual([]);
    const connecting = await runPure(connectionChanged(env, 'connecting'), { state: dropped.state });
    expect(connecting.dispatched).toEqual([]);
  });
  it('reconnect after a drop drops every registration and re-drives, once per cooldown window', async () => {
    const s = R.patchSync({ needsResubscribe: true })(
      buildState([
        buildEntry({ def: { hash: 'a' }, lifecycle: { remote: 'registered' } }),
        buildEntry({ def: { hash: 'b' }, lifecycle: { remote: 'failed' } }),
        buildEntry({ def: { hash: 'c' } }),
      ])
    );
    const out = await runPure(connectionChanged(env, 'connected'), { state: s, now: 1000 });
    expect([...out.state.queries.values()].map((e) => e.lifecycle.remote)).toEqual(['unregistered', 'unregistered', 'unregistered']);
    expect(out.state.sync).toMatchObject({ needsResubscribe: false, lastReconnectRefetchAt: 1000 });
    expect(out.dispatched).toEqual([{ type: 'EnsureRegistered', requireAuth: true }, { type: 'LiveStart' }, { type: 'Drain' }]);
    const burst = await runPure(connectionChanged(env, 'connected'), { state: R.patchSync({ needsResubscribe: true })(out.state), now: 5000 });
    expect(burst.dispatched).toEqual([{ type: 'LiveStart' }, { type: 'Drain' }]);
    expect(burst.state.sync).toMatchObject({ needsResubscribe: false, lastReconnectRefetchAt: 1000 });
    const later = await runPure(connectionChanged(env, 'connected'), { state: R.patchSync({ needsResubscribe: true })(out.state), now: 20_000 });
    expect(later.dispatched).toHaveLength(3);
  });
  it('a reconnect inside the cooldown restarts the LIVE the drop killed, keeping the registrations', async () => {
    const live = R.patchSync({ liveUuid: 'u', liveTable: 't', lastReconnectRefetchAt: 1000 })(
      buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { remote: 'registered' } })])
    );
    const dropped = await runPure(connectionChanged(env, 'disconnected'), { state: live });
    expect(dropped.state.sync.liveUuid).toBeNull();
    const back = await runPure(connectionChanged(env, 'connected'), { state: dropped.state, now: 3000 });
    expect(back.dispatched).toContainEqual({ type: 'LiveStart' });
    expect(back.dispatched).not.toContainEqual(expect.objectContaining({ type: 'EnsureRegistered' }));
    expect(back.state.queries.get('a')!.lifecycle.remote).toBe('registered');
  });
  it('a reconnect inside the cooldown restarts registrations that gave up while away', async () => {
    // "a" is on the server; "b" ran out of retries while the client was away,
    // so it is on none.
    const away = R.patchSync({ lastReconnectRefetchAt: 1000 })(
      buildState([
        buildEntry({ def: { hash: 'a' }, lifecycle: { remote: 'registered' } }),
        buildEntry({ def: { hash: 'b' }, lifecycle: { remote: 'failed' }, registerAttempts: 1 }),
      ])
    );
    const dropped = await runPure(connectionChanged(env, 'disconnected'), { state: away });
    const back = await runPure(connectionChanged(env, 'connected'), { state: dropped.state, now: 3000 });
    expect(back.state.queries.get('a')!.lifecycle.remote).toBe('registered');
    expect(back.state.queries.get('b')!.lifecycle.remote).toBe('unregistered');
    expect(back.state.queries.get('b')!.registerAttempts).toBe(0);
    expect(back.state.sync).toMatchObject({ needsResubscribe: false, lastReconnectRefetchAt: 1000 });
    expect(back.dispatched).toEqual([{ type: 'EnsureRegistered', requireAuth: true, attempt: 0 }, { type: 'LiveStart' }, { type: 'Drain' }]);
  });
});

describe('a signed-in client back after a short outage', () => {
  const signedIn = (droppedAt: number) =>
    R.compose(R.setConnection('reconnecting'), R.patchSync({ needsResubscribe: true, droppedAt, pollIdleStreak: 4 }))({
      ...buildState([
        buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'live', remote: 'registered' } }),
        buildEntry({ def: { hash: 'b' }, lifecycle: { remote: 'failed' }, registerAttempts: 3 }),
      ]),
      userId: 'user:me',
      sessionId: 'salt',
    });
  const answers = (auth: unknown) => ({
    'remote.query': (e: any) => [{ status: 'OK', result: e.sql.includes('$auth.id') ? auth : null }],
    'remote.live': () => 'live-1',
  });

  it('keeps its registrations, restarts LIVE, then reads every membership once', async () => {
    const out = await runPure(connectionChanged(env, 'connected'), { state: signedIn(1000), now: 3000, handlers: answers('user:me') as any });
    expect(out.state.queries.get('a')!.lifecycle.remote).toBe('registered');
    expect(out.state.queries.get('b')!.lifecycle.remote).toBe('unregistered');
    expect(out.state.queries.get('b')!.registerAttempts).toBe(0);
    expect(out.state.sync).toMatchObject({ needsResubscribe: false, droppedAt: null, pollIdleStreak: 0, lastReconnectRefetchAt: null });
    expect([...out.state.membershipDirty].sort()).toEqual(['a', 'b']);
    expect(out.timers.has('membership')).toBe(true);
    expect(out.dispatched).toEqual([{ type: 'EnsureRegistered', requireAuth: true, attempt: 0 }, { type: 'Drain' }]);
  });
  it('registers everything again when it was away for longer, or its identity is not visible yet', async () => {
    const long = await runPure(connectionChanged(env, 'connected'), { state: signedIn(1000), now: 61_000, handlers: answers('user:me') as any });
    const hidden = await runPure(connectionChanged(env, 'connected'), { state: signedIn(1000), now: 3000, handlers: answers(null) as any });
    for (const out of [long, hidden]) {
      expect(out.state.queries.get('a')!.lifecycle.remote).toBe('unregistered');
      expect(out.state.sync).toMatchObject({ needsResubscribe: false, droppedAt: null });
      expect(out.dispatched).toEqual([{ type: 'EnsureRegistered', requireAuth: true }, { type: 'LiveStart' }, { type: 'Drain' }]);
    }
  });
  it('counts the outage from the first drop, and leaves a second one during the check to its own reconnect', async () => {
    const twice = await runPure(connectionChanged(env, 'disconnected'), { state: signedIn(1000), now: 9000 });
    expect(twice.state.sync.droppedAt).toBe(1000);
    const again = await runPure(connectionChanged(env, 'connected'), {
      state: signedIn(1000),
      now: 3000,
      handlers: {
        'remote.query': (_e, ctx) => {
          ctx.state = R.setConnection('reconnecting')(ctx.state);
          return [{ status: 'OK', result: 'user:me' }];
        },
      },
    });
    expect(again.dispatched).toEqual([]);
    expect(again.state.sync).toMatchObject({ needsResubscribe: true, droppedAt: 1000 });
  });
});

describe('syncOutcome', () => {
  it('degrades after the threshold (arming self-heal), recovers on success (disarming it)', async () => {
    let state = buildState();
    for (let i = 0; i < 2; i++) state = (await runPure(syncOutcome(env, false, new Error('socket')), { state })).state;
    expect(state.sync.health.status).toBe('healthy');
    const third = await runPure(syncOutcome(env, false, new Error('socket')), { state });
    expect(third.state.sync.health.status).toBe('degraded');
    // The saga emits nothing: the runtime notifies `health:changed` off the
    // health object's identity, which `setHealth` only replaces on a real move.
    expect(third.emitted).toEqual([]);
    expect(third.timers.get('heal')).toEqual({ ms: 2000, event: { type: 'SelfHealTick' } });
    expect(third.state.sync.selfHealAttempts).toBe(0);
    const back = await runPure(syncOutcome(env, true), { state: third.state });
    expect(back.state.sync.health.status).toBe('healthy');
    expect(back.state.sync.health).not.toBe(third.state.sync.health);
    expect(back.log.some((e) => e.kind === 'timer.clear' && (e as any).key === 'heal')).toBe(true);
    const quiet = await runPure(syncOutcome(env, true), { state: back.state });
    expect(quiet.state.sync.health).toBe(back.state.sync.health);
  });
});

describe('selfHealTick', () => {
  const degraded = (s: ReturnType<typeof buildState>) =>
    R.compose(R.setHealth({ ...s.sync.health, status: 'degraded' }), R.patchSync({ selfHealAttempts: 1 }))(s);
  it('does nothing when healthy; drains first, then re-registers (failed included), else probes; always re-arms', async () => {
    expect((await runPure(selfHealTick(env), { state: buildState() })).timers.size).toBe(0);
    const withOutbox = await runPure(selfHealTick(env), { state: degraded(buildState([], R.outboxReplace([buildOutboxItem()]))) });
    expect(withOutbox.dispatched).toEqual([{ type: 'Drain' }]);
    expect(withOutbox.timers.get('heal')).toEqual({ ms: 8000, event: { type: 'SelfHealTick' } });
    const withFailed = await runPure(selfHealTick(env), { state: degraded(buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { remote: 'failed' } })])) });
    expect(withFailed.state.queries.get('a')!.lifecycle.remote).toBe('unregistered');
    expect(withFailed.dispatched).toEqual([{ type: 'EnsureRegistered', requireAuth: true }]);
    const withDesired = await runPure(selfHealTick(env), { state: degraded(buildState([buildEntry({ def: { hash: 'a' } })])) });
    expect(withDesired.dispatched).toEqual([{ type: 'EnsureRegistered', requireAuth: true }]);
    const probe = await runPure(selfHealTick(env), { state: degraded(buildState()), handlers: { 'remote.query': () => [{ status: 'OK', result: true }] } });
    expect(probe.dispatched).toEqual([{ type: 'SyncOutcome', ok: true }]);
    const probeFail = await runPure(selfHealTick(env), {
      state: degraded(buildState()),
      handlers: {
        'remote.query': () => {
          throw new Error('offline');
        },
      },
    });
    expect(probeFail.dispatched).toEqual([{ type: 'SyncOutcome', ok: false, error: new Error('offline') }]);
  });
});
