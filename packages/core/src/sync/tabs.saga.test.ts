import { describe, expect, it } from 'vitest';
import { runPure } from '../testing/run-pure';
import { buildEntry, buildOutboxItem, buildState } from '../testing/build';
import * as R from '../state/reducers';
import { defaultEnv } from '../query/env';
import { setRole, tabMessage } from './tabs.saga';

const env = defaultEnv({ tables: [] } as any);

describe('setRole', () => {
  it('leader: loads the outbox and starts live/poll/registrations; follower: stops its timers; same role is a no-op', async () => {
    const identified = R.setIdentity({ sessionId: 'salt-1' })(buildState());
    const leader = await runPure(setRole(env, 'leader'), { state: identified, handlers: { 'local.query': () => [] } });
    expect(leader.state.tabRole).toBe('leader');
    expect(leader.dispatched).toEqual([{ type: 'AdoptPendingWrites' }, { type: 'LiveStart' }, { type: 'PollTick' }, { type: 'EnsureRegistered' }]);
    // Elected while boot is still restoring the session: boot's startRemote starts the network.
    const early = await runPure(setRole(env, 'leader'), { state: buildState(), handlers: { 'local.query': () => [] } });
    expect(early.state.tabRole).toBe('leader');
    expect(early.dispatched).toEqual([{ type: 'AdoptPendingWrites' }]);
    const follower = await runPure(setRole(env, 'follower'), { state: R.patchSync({ liveUuid: 'u' })(buildState()) });
    expect(follower.state.tabRole).toBe('follower');
    expect(follower.state.sync.liveUuid).toBeNull();
    expect(follower.log.filter((e) => e.kind === 'timer.clear').map((e) => (e as any).key)).toEqual(['poll', 'outbox']);
    const same = await runPure(setRole(env, 'solo'), { state: buildState() });
    expect(same.log).toHaveLength(1);
  });
});

describe('tabMessage', () => {
  const s = () => buildState([buildEntry({ def: { hash: 'a', tableName: 'thing' } })], R.outboxReplace([buildOutboxItem({ id: 'm1', recordId: 'thing:1' })]));
  it('ignores junk', async () => {
    for (const junk of [
      null,
      'x',
      {},
      { type: 'weird' },
      { type: 'ingest', records: [] },
      { type: 'membership-dirty' },
      { type: 'failed-mutations-changed' },
      { type: 'version-settled' },
      { type: 'version-settled', recordId: 'thing:1', version: '2' },
    ]) {
      const out = await runPure(tabMessage(env, junk), { state: R.setVersions([['thing:1', 5]])(s()) });
      expect(out.emitted).toEqual([]);
      expect(out.dispatched).toEqual([]);
      expect(out.state.versions.get('thing:1')).toBe(5);
    }
  });
  it('ingest: feeds the circuit, tracks versions, dirties tables; a failing ingest is logged', async () => {
    const msg = {
      type: 'ingest',
      records: [
        { table: 'thing', op: 'CREATE', id: 'thing:2', record: { _00_rv: 3 } },
        { table: 'thing', op: 'DELETE', id: 'thing:1', record: {} },
        { table: 'other', op: 'UPDATE', id: 'other:1', record: {} },
      ],
    };
    const out = await runPure(tabMessage(env, msg), { state: R.setVersions([['thing:1', 1]])(s()), handlers: { 'ssp.ingest': () => undefined } });
    expect(out.state.versions.get('thing:2')).toBe(3);
    expect(out.state.versions.get('other:1')).toBe(0);
    expect(out.state.versions.has('thing:1')).toBe(false);
    expect(out.state.dirty.has('a')).toBe(true);
    // A relayed delete (another tab's GC) may drop a body this tab names: the fetch plan decides.
    expect(out.dispatched).toEqual([{ type: 'FetchRows' }]);
    const writesOnly = await runPure(tabMessage(env, { ...msg, records: msg.records.filter((r) => r.op !== 'DELETE') }), { state: s(), handlers: { 'ssp.ingest': () => undefined } });
    expect(writesOnly.dispatched).toEqual([]);
    const failing = await runPure(tabMessage(env, msg), {
      state: s(),
      handlers: {
        'ssp.ingest': () => {
          throw new Error('wasm');
        },
      },
    });
    expect(failing.emitted).toEqual([expect.objectContaining({ level: 'warn' })]);
  });
  it('membership-dirty, outbox-changed (leader only), settled, rolled-back, tray count', async () => {
    const dirty = await runPure(tabMessage(env, { type: 'membership-dirty', hashes: ['a'] }), { state: { ...s(), tabRole: 'follower' } });
    expect(dirty.state.membershipDirty.has('a')).toBe(true);
    const ob = await runPure(tabMessage(env, { type: 'outbox-changed', mutationId: 'm' }), { state: { ...s(), tabRole: 'leader' }, handlers: { 'local.query': () => [] } });
    expect(ob.log.some((e) => e.kind === 'local.query')).toBe(true);
    const obFollower = await runPure(tabMessage(env, { type: 'outbox-changed', mutationId: 'm' }), { state: { ...s(), tabRole: 'follower' } });
    expect(obFollower.log.some((e) => e.kind === 'local.query')).toBe(false);
    const settled = await runPure(tabMessage(env, { type: 'mutation-settled', mutationId: 'm1', recordId: 'thing:1', eventType: 'create' }), { state: s(), now: 9 });
    expect(settled.state.outbox[0]).toMatchObject({ status: 'acked', ackedAt: 9 });
    expect(settled.emitted).toEqual([{ type: 'mutation:settled', mutationId: 'm1', recordId: 'thing:1', eventType: 'create' }]);
    const alone = await runPure(tabMessage(env, { type: 'mutation-settled', mutationId: 'm1', recordId: 'thing:1', eventType: 'update', uncontested: true }), { state: s(), now: 9 });
    expect(alone.emitted).toEqual([{ type: 'mutation:settled', mutationId: 'm1', recordId: 'thing:1', eventType: 'update', uncontested: true }]);
    const rolled = await runPure(tabMessage(env, { type: 'mutation-rolled-back', mutationId: 'm1', recordId: 'thing:1', eventType: 'create', error: 'denied' }), { state: s() });
    expect(rolled.state.outbox).toEqual([]);
    expect(rolled.state.dirty.has('a')).toBe(true);
    expect(rolled.emitted[0]).toMatchObject({ type: 'mutation:rolled-back', error: 'denied' });
    // As the leader's own rollback: the server's row comes back over the reverted one.
    expect(rolled.dispatched).toEqual([{ type: 'FetchRows' }]);
    const tray = await runPure(tabMessage(env, { type: 'failed-mutations-changed', count: 4 }), { state: s() });
    expect(tray.state.failedCount).toBe(4);
    expect(tray.emitted).toEqual([{ type: 'tray:changed', count: 4 }]);
  });
  it("version-settled: the leader's check of an acked UPDATE settles this tab's guess the same way", async () => {
    const guessed = (extra = R.outboxReplace([])) => R.compose(R.setVersions([['thing:1', 3]]), extra)(s());
    const msg = (version: number | null) => ({ type: 'version-settled', recordId: 'thing:1', version });
    // Not the server's body at any version: drop it and fetch.
    const dropped = await runPure(tabMessage(env, msg(null)), { state: guessed() });
    expect(dropped.state.versions.has('thing:1')).toBe(false);
    expect(dropped.dispatched).toEqual([{ type: 'FetchRows' }]);
    // The server's body at 2: a higher guess comes down, never up.
    const lowered = await runPure(tabMessage(env, msg(2)), { state: guessed() });
    expect(lowered.state.versions.get('thing:1')).toBe(2);
    expect(lowered.dispatched).toEqual([]);
    const higher = await runPure(tabMessage(env, msg(4)), { state: guessed() });
    expect(higher.state.versions.get('thing:1')).toBe(3);
    const unknown = await runPure(tabMessage(env, { ...msg(1), recordId: 'thing:9' }), { state: guessed() });
    expect(unknown.state.versions.has('thing:9')).toBe(false);
    // A write of the row still pending here keeps the guess.
    const pendingItem = await runPure(tabMessage(env, msg(2)), { state: guessed(R.outboxReplace([buildOutboxItem({ id: 'm2', type: 'update', recordId: 'thing:1' })])) });
    expect(pendingItem.state.versions.get('thing:1')).toBe(3);
    const debounced = R.mergePendingWrite({ key: 'thing:1', table: 'thing', recordId: 'thing:1', data: { a: 1 }, before: null, firstAt: 0, mirrorId: null });
    const pendingPatch = await runPure(tabMessage(env, msg(2)), { state: guessed(R.compose(R.outboxReplace([]), debounced)) });
    expect(pendingPatch.state.versions.get('thing:1')).toBe(3);
  });
});
