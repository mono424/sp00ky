import { describe, expect, it } from 'vitest';
import { RecordId } from 'surrealdb';
import { runPure } from '../testing/run-pure';
import { buildEntry, buildState } from '../testing/build';
import * as R from '../state/reducers';
import { defaultEnv } from '../query/env';
import { liveChange, liveInvalidate, liveStart } from './live.saga';
import { rowOfEdge } from '../client/services';
import { deltaOfEdge } from '../utils/edges';

const env = defaultEnv({ tables: [] } as any);

// A restored session: boot sets the salt together with the user.
const booted = () => R.setIdentity({ sessionId: 'salt-1' })(buildState());

describe('liveStart', () => {
  it('waits for boot to restore the session', async () => {
    const out = await runPure(liveStart(env), { state: { ...buildState(), userId: 'user:abc' } });
    expect(out.log.filter((e) => e.kind === 'remote.live')).toHaveLength(0);
  });
  it('subscribes on the session table and records the uuid; no-op when already on it; followers never subscribe', async () => {
    const out = await runPure(liveStart(env), { state: { ...booted(), userId: 'user:abc' }, handlers: { 'remote.live': (e: any) => `uuid-${e.table}` } });
    expect(out.state.sync).toMatchObject({ liveUuid: 'uuid-_00_list_ref_user_abc', liveTable: '_00_list_ref_user_abc' });
    const same = await runPure(liveStart(env), { state: out.state });
    expect(same.log.filter((e) => e.kind === 'remote.live')).toHaveLength(0);
    const follower = await runPure(liveStart(env), { state: { ...buildState(), tabRole: 'follower' } });
    expect(follower.log.filter((e) => e.kind === 'remote.live')).toHaveLength(0);
  });
  it('kills the previous subscription when connected (ignoring kill errors), tolerates a failing subscribe', async () => {
    const prev = R.compose(R.patchSync({ liveUuid: 'old', liveTable: '_00_list_ref' }), R.setConnection('connected'))({ ...booted(), userId: 'user:x' });
    const killed: string[] = [];
    const out = await runPure(liveStart(env), {
      state: prev,
      handlers: {
        'remote.kill': (e: any) => {
          killed.push(e.uuid);
          throw new Error('gone');
        },
        'remote.live': () => 'new',
      },
    });
    expect(killed).toEqual(['old']);
    expect(out.state.sync.liveUuid).toBe('new');
    const clean = await runPure(liveStart(env), { state: prev, handlers: { 'remote.kill': () => undefined, 'remote.live': () => 'new2' } });
    expect(clean.state.sync.liveUuid).toBe('new2');
    expect(clean.emitted).toEqual([]);
    const offline = R.patchSync({ liveUuid: 'old', liveTable: '_00_list_ref' })({ ...booted(), userId: 'user:x' });
    const noKill = await runPure(liveStart(env), {
      state: offline,
      handlers: {
        'remote.live': () => {
          throw new Error('not connected');
        },
      },
    });
    expect(noKill.log.filter((e) => e.kind === 'remote.kill')).toHaveLength(0);
    expect(noKill.state.sync.liveUuid).toBeNull();
    expect(noKill.emitted).toEqual([expect.objectContaining({ level: 'warn' })]);
  });
  it('liveInvalidate clears the bookkeeping', async () => {
    const out = await runPure(liveInvalidate(), { state: R.patchSync({ liveUuid: 'u', liveTable: 't' })(buildState()) });
    expect(out.state.sync).toMatchObject({ liveUuid: null, liveTable: null });
  });
});

describe('liveChange', () => {
  it('marks known hashes dirty, resets the poll streak, relays as leader; ignores unknown hashes', async () => {
    const s = R.patchSync({ pollIdleStreak: 3 })(buildState([buildEntry({ def: { hash: 'a' } })]));
    const out = await runPure(liveChange(env, ['a', 'zz']), { state: { ...s, tabRole: 'leader' } });
    expect([...out.state.membershipDirty]).toEqual(['a']);
    expect(out.state.sync.pollIdleStreak).toBe(0);
    expect(out.timers.get('membership')).toEqual({ ms: 5, event: { type: 'ReadDirtyMembership' } });
    expect(out.emitted).toEqual([{ type: 'tabs:broadcast', message: { type: 'membership-dirty', hashes: ['a'] } }]);
    const solo = await runPure(liveChange(env, ['a']), { state: s });
    expect(solo.emitted).toEqual([]);
    const none = await runPure(liveChange(env, ['zz']), { state: s });
    expect(none.timers.size).toBe(0);
  });

  // Mounted before a sign-in, then moved to an id under the new salt; and
  // mounted once more after it, which is that very id.
  const moved = { id: new RecordId('_00_query', 'new-id') };
  const phase = { lifecycle: { phase: 'live', remote: 'registered' }, remoteArray: [['t:1', 1]] } as const;

  it('finds the queries by the id they are registered under, not the hash they are filed under', async () => {
    const s = buildState([
      buildEntry({ def: { hash: 'old-key', ...moved } }),
      buildEntry({ def: { hash: 'new-id', ...moved } }),
      buildEntry({ def: { hash: 'other' } }),
    ]);
    const out = await runPure(liveChange(env, ['new-id']), { state: { ...s, tabRole: 'leader' } });
    expect([...out.state.membershipDirty].sort()).toEqual(['new-id', 'old-key']);
    expect(out.emitted).toEqual([{ type: 'tabs:broadcast', message: { type: 'membership-dirty', hashes: ['new-id'] } }]);

    // The id it left says nothing about the rows it shows now.
    const left = await runPure(liveChange(env, ['old-key']), { state: buildState([buildEntry({ def: { hash: 'old-key', ...moved } })]) });
    expect(left.state.membershipDirty.size).toBe(0);
  });

  it('commits a joining row to every query under the id', async () => {
    const s = buildState([
      buildEntry({ def: { hash: 'old-key', viewKey: 'vk', ...moved }, ...phase } as any),
      buildEntry({ def: { hash: 'new-id', viewKey: 'vk', ...moved }, ...phase } as any),
    ]);
    const out = await runPure(liveChange(env, ['new-id'], undefined, [{ hash: 'new-id', id: 't:2', version: 1 }]), {
      state: s,
      handlers: { 'local.upsert': () => undefined },
    });
    for (const hash of ['old-key', 'new-id']) expect(out.state.queries.get(hash)!.remoteArray, hash).toEqual([['t:1', 1], ['t:2', 1]]);
    expect(out.state.membershipDirty.size).toBe(0);
  });

  it('pulls a backed-off poll back to the base cadence, and leaves an already-base one alone', async () => {
    const entry = buildEntry({ def: { hash: 'a' } });
    // Coasted up to the cap: the armed timer is the reason a change the poll
    // has to catch could wait 5s, so the event has to re-arm it, not just zero
    // the streak the next tick would read.
    const backedOff = R.patchSync({ pollIdleStreak: 4 })(buildState([entry]));
    const out = await runPure(liveChange(env, ['a']), { state: backedOff });
    expect(out.timers.get('poll')).toEqual({ ms: env.pollBaseMs, event: { type: 'PollTick' } });

    // Already at base: re-arming here would push the poll out by another
    // `pollBaseMs` on every notification and starve it under sustained LIVE.
    const atBase = R.patchSync({ pollIdleStreak: 0 })(buildState([entry]));
    const quiet = await runPure(liveChange(env, ['a']), { state: atBase });
    expect(quiet.timers.has('poll')).toBe(false);
    expect(quiet.state.membershipDirty.has('a')).toBe(true);

    // An unknown hash is not activity: nothing is touched.
    const unknown = await runPure(liveChange(env, ['zz']), { state: backedOff });
    expect(unknown.timers.has('poll')).toBe(false);
    expect(unknown.state.sync.pollIdleStreak).toBe(4);
  });
});

describe('rowOfEdge', () => {
  const rid = new RecordId('game', 'g1');

  it('reads the joined body off the notification', () => {
    expect(rowOfEdge({ in: new RecordId('_00_query', 'a'), out: { id: rid, result: '1-0' }, version: 7 })).toEqual({
      id: 'game:g1',
      version: 7,
      record: { id: rid, result: '1-0' },
    });
  });

  it('yields nothing when there is no body to read', () => {
    // No FETCH clause: `out` is still just the record id.
    expect(rowOfEdge({ out: rid, version: 7 })).toBeNull();
    // The session may not read the row, or its target is gone.
    expect(rowOfEdge({ out: null, version: 7 })).toBeNull();
    // A body with no version cannot be placed against what we already hold.
    expect(rowOfEdge({ out: { id: rid }, version: undefined })).toBeNull();
    // `landChunk` keys off a real RecordId; a string id would record the
    // version for a body it never wrote.
    expect(rowOfEdge({ out: { id: 'game:g1' }, version: 7 })).toBeNull();
    expect(rowOfEdge(null)).toBeNull();
  });
});

describe('liveChange with the body joined on', () => {
  const rid = new RecordId('game', 'g1');
  const row = (version: number) => ({ id: 'game:g1', version, record: { id: rid, result: '1-0' } });
  const handlers = { 'local.execute': () => undefined, 'ssp.ingest': () => undefined };

  it('lands the pushed body so the fetch plan has nothing left to pull', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' } })]);
    const out = await runPure(liveChange(env, ['a'], [row(7)]), { state: s, handlers });

    // Recorded at the edge's version: this is what makes `planFetch` skip it.
    expect(out.state.versions.get('game:g1')).toBe(7);
    // Written to the store and ingested into the circuit, exactly as a fetch would.
    expect(out.log.filter((e) => e.kind === 'local.execute')).toHaveLength(1);
    expect(out.log.filter((e) => e.kind === 'ssp.ingest')).toHaveLength(1);
    // Still a doorbell: membership is re-read regardless.
    expect([...out.state.membershipDirty]).toEqual(['a']);
  });

  it('ignores a body we already hold at that version or newer', async () => {
    const s = R.setVersions([['game:g1', 7]])(buildState([buildEntry({ def: { hash: 'a' } })]));
    const out = await runPure(liveChange(env, ['a'], [row(7)]), { state: s, handlers });
    expect(out.log.filter((e) => e.kind === 'local.execute')).toHaveLength(0);
    expect([...out.state.membershipDirty]).toEqual(['a']);
  });

  it('leaves a failed inline body for the fetch path without advancing its version', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' } })]);
    const out = await runPure(liveChange(env, ['a'], [row(7)]), {
      state: s,
      handlers: {
        'local.execute': () => { throw new Error('stale local epoch'); },
      },
    });
    expect(out.state.versions.has('game:g1')).toBe(false);
    expect([...out.state.membershipDirty]).toEqual(['a']);
    expect(out.log.filter((e) => e.kind === 'ssp.ingest')).toHaveLength(0);
    expect(out.emitted).toContainEqual({
      type: 'log',
      level: 'debug',
      message: 'inline live body not landed; the fetch path will pull it',
      data: { ids: ['game:g1'] },
    });
  });

  it('writes one copy when the same row arrives for several views', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' } })]);
    const out = await runPure(liveChange(env, ['a'], [row(7), row(7), row(8)]), { state: s, handlers });
    expect(out.log.filter((e) => e.kind === 'local.execute')).toHaveLength(1);
    expect(out.state.versions.get('game:g1')).toBe(8);
  });

  it('behaves exactly as before when no body rode along', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' } })]);
    const out = await runPure(liveChange(env, ['a']), { state: s, handlers });
    expect(out.log.filter((e) => e.kind === 'local.execute')).toHaveLength(0);
    expect(out.state.versions.size).toBe(0);
    expect([...out.state.membershipDirty]).toEqual(['a']);
  });
});

describe('deltaOfEdge', () => {
  const q = new RecordId('_00_query', 'a');
  const rid = new RecordId('thread__crdt_log', 'x1');
  it('reads a joining row off a CREATE or UPDATE, with or without the body joined on', () => {
    expect(deltaOfEdge('CREATE', { in: q, out: rid, version: 2 })).toEqual({ hash: 'a', id: 'thread__crdt_log:x1', version: 2 });
    expect(deltaOfEdge('UPDATE', { in: q, out: { id: rid, data: 'b' }, version: 3 })).toEqual({ hash: 'a', id: 'thread__crdt_log:x1', version: 3 });
  });
  it('leaves everything else to the re-read', () => {
    // A row leaving, or a view's edges being rewritten.
    expect(deltaOfEdge('DELETE', { in: q, out: rid, version: 2 })).toBeNull();
    // A subquery child.
    expect(deltaOfEdge('CREATE', { in: q, out: rid, version: 2, parent: new RecordId('thread', 't') })).toBeNull();
    // Nothing to place: no version, no target, a target the session may not read, no query.
    expect(deltaOfEdge('CREATE', { in: q, out: rid })).toBeNull();
    expect(deltaOfEdge('CREATE', { in: q, out: null, version: 2 })).toBeNull();
    expect(deltaOfEdge('CREATE', { in: q, out: 'thread__crdt_log:x1', version: 2 })).toBeNull();
    expect(deltaOfEdge('CREATE', { out: rid, version: 2 })).toBeNull();
  });
});

describe('liveChange with edge deltas', () => {
  const live = (hash: string) =>
    buildEntry({ def: { hash, viewKey: `vk-${hash}` }, lifecycle: { phase: 'live', remote: 'registered' }, remoteArray: [['t:1', 1]] });

  it('commits a row joining a live view at once, with no re-read', async () => {
    const out = await runPure(liveChange(env, ['a'], undefined, [{ hash: 'a', id: 't:2', version: 1 }]), {
      state: { ...buildState([live('a')]), tabRole: 'leader' },
      handlers: { 'local.upsert': () => undefined },
    });
    expect(out.state.queries.get('a')!.remoteArray).toEqual([['t:1', 1], ['t:2', 1]]);
    expect(out.state.membershipDirty.size).toBe(0);
    expect(out.timers.has('membership')).toBe(false);
    // Other tabs still hear about it.
    expect(out.emitted).toContainEqual({ type: 'tabs:broadcast', message: { type: 'membership-dirty', hashes: ['a'] } });
  });

  it('re-reads what it could not settle, and ignores deltas for unknown queries', async () => {
    const cold = buildEntry({ def: { hash: 'b' }, lifecycle: { phase: 'cold' } });
    const out = await runPure(
      liveChange(env, ['a', 'b'], undefined, [
        { hash: 'b', id: 't:2', version: 1 },
        { hash: 'zz', id: 't:9', version: 1 },
      ]),
      { state: buildState([live('a'), cold]) }
    );
    expect([...out.state.membershipDirty].sort()).toEqual(['a', 'b']);
    expect(out.timers.get('membership')).toEqual({ ms: 5, event: { type: 'ReadDirtyMembership' } });
  });
});
