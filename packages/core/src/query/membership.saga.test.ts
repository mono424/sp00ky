import { describe, expect, it } from 'vitest';
import { RecordId } from 'surrealdb';
import { runPure } from '../testing/run-pure';
import { buildEntry, buildOutboxItem, buildState } from '../testing/build';
import * as R from '../state/reducers';
import { defaultEnv } from './env';
import {
  applyEdgeDeltas,
  applyMembership,
  applySubqueryChildren,
  armMembershipRead,
  markMembershipDirty,
  readDirtyMembership,
  readMembership,
  recoverLostView,
} from './membership.saga';
import type { StatementResult } from '../kernel/effects';

const env = defaultEnv({ tables: [] } as any);
const ok = (result: unknown): StatementResult => ({ status: 'OK', result });
const ready = (rowCount: number) => ({ present: true, rowCount, state: 'ready' as const });

describe('applyMembership', () => {
  it('ignored: unknown hash, or an unexplained empty', async () => {
    expect((await runPure(applyMembership('zz', [['t:1', 1]]))).result).toBe('ignored');
    const s = buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'cold' } })]);
    const out = await runPure(applyMembership('a', [], { present: true, rowCount: 2, state: 'ready' }), { state: s });
    expect(out.result).toBe('ignored');
    expect(out.state.queries.get('a')!.serverState).toBe('ready');
  });
  it('view-lost: flips once, drops the registration, re-registers', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'live', remote: 'registered' }, remoteArray: [['t:1', 1]] })]);
    const out = await runPure(applyMembership('a', [], { present: false, rowCount: null, state: null }), { state: s });
    expect(out.result).toBe('view-lost');
    expect(out.state.queries.get('a')!.lifecycle).toMatchObject({ phase: 'view-lost', remote: 'unregistered' });
    expect(out.emitted).toEqual([{ type: 'query:view-lost', hash: 'a' }]);
    expect(out.dispatched).toEqual([{ type: 'EnsureRegistered' }]);
    expect(out.state.queries.get('a')!).toMatchObject({ viewLostCount: 1, viewLostRetryAt: null });
  });
  it('a cold query whose registered row is gone registers again at once, then paced, and stays cold', async () => {
    const gone = { present: false, rowCount: null, state: null };
    const cold = (viewLostCount: number) =>
      buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'cold', remote: 'registered' }, viewLostCount })]);
    const first = await runPure(applyMembership('a', [], gone), { state: cold(0) });
    expect(first.state.queries.get('a')!.lifecycle).toMatchObject({ phase: 'cold', remote: 'unregistered' });
    expect(first.dispatched).toEqual([{ type: 'EnsureRegistered' }]);
    expect(first.emitted).toEqual([]);
    const second = await runPure(applyMembership('a', [], gone), { state: cold(1), now: 1_000 });
    expect(second.dispatched).toEqual([]);
    expect(second.timers.get('view-lost:a')!.ms).toBe(1_000);
    const due = await runPure(recoverLostView('a'), { state: second.state });
    expect(due.dispatched).toEqual([{ type: 'RegisterRemote', hash: 'a' }]);
    // Still registering: the row is not expected yet.
    const early = buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'cold', remote: 'registering' } })]);
    expect((await runPure(applyMembership('a', [], gone), { state: early })).result).toBe('ignored');
  });
  it('view-lost again before the row is seen: paced, and reads while it waits do nothing', async () => {
    const lost = buildState([
      buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'view-lost', remote: 'registered' }, remoteArray: [['t:1', 1]], viewLostCount: 1 }),
    ]);
    const again = await runPure(applyMembership('a', []), { state: lost, now: 1_000 });
    expect(again.result).toBe('view-lost');
    expect(again.emitted.filter((e) => e.type === 'query:view-lost')).toEqual([]);
    expect(again.dispatched).toEqual([]);
    expect(again.state.queries.get('a')!).toMatchObject({ viewLostCount: 2, viewLostRetryAt: 2_000 });
    expect(again.state.queries.get('a')!.lifecycle.remote).toBe('registered');
    expect(again.timers.get('view-lost:a')).toEqual({ ms: 1_000, event: { type: 'RecoverLostView', hash: 'a' } });

    const waiting = await runPure(applyMembership('a', []), { state: again.state, now: 1_500 });
    expect(waiting.dispatched).toEqual([]);
    expect(waiting.timers.size).toBe(0);
    expect(waiting.state.queries.get('a')!).toMatchObject({ viewLostCount: 2, viewLostRetryAt: 2_000 });

    // The next retry waits longer.
    const third = buildState([
      buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'view-lost', remote: 'registered' }, remoteArray: [['t:1', 1]], viewLostCount: 3 }),
    ]);
    expect((await runPure(applyMembership('a', []), { state: third })).timers.get('view-lost:a')!.ms).toBe(4_000);
  });
  it('recoverLostView re-registers only while still lost and still scheduled', async () => {
    const scheduled = (phase: 'view-lost' | 'live', retryAt: number | null) =>
      buildState([
        buildEntry({ def: { hash: 'a' }, lifecycle: { phase, remote: 'registered' }, remoteArray: [['t:1', 1]], viewLostCount: 2, viewLostRetryAt: retryAt }),
      ]);
    const due = await runPure(recoverLostView('a'), { state: scheduled('view-lost', 2_000) });
    expect(due.dispatched).toEqual([{ type: 'RegisterRemote', hash: 'a' }]);
    expect(due.state.queries.get('a')!).toMatchObject({ viewLostRetryAt: null, viewLostCount: 2 });
    expect(due.state.queries.get('a')!.lifecycle.remote).toBe('unregistered');
    expect((await runPure(recoverLostView('a'), { state: scheduled('view-lost', null) })).dispatched).toEqual([]);
    expect((await runPure(recoverLostView('a'), { state: scheduled('live', 2_000) })).dispatched).toEqual([]);
    expect((await runPure(recoverLostView('zz'), { state: scheduled('view-lost', 2_000) })).dispatched).toEqual([]);
  });
  it('seeing the row again resets the pacing', async () => {
    const s = buildState([
      buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'view-lost', remote: 'registered' }, remoteArray: [['t:1', 1]], viewLostCount: 3, viewLostRetryAt: 9_000 }),
    ]);
    const out = await runPure(applyMembership('a', [], { present: true, rowCount: 1, state: 'materializing' }), { state: s });
    expect(out.result).toBe('ignored');
    expect(out.state.queries.get('a')!).toMatchObject({ viewLostCount: 0, viewLostRetryAt: null });
  });
  it('applied: commits, writes the view row, releases acked items, asks for bodies; authority waits for the render', async () => {
    const s = buildState(
      [buildEntry({ def: { hash: 'a', viewKey: 'vk' }, lifecycle: { phase: 'cold' }, subqueryRemoteArray: [['c:1', 1]] })],
      R.outboxReplace([buildOutboxItem({ id: 'm', recordId: 't:1', status: 'acked', ackedAt: 1 })])
    );
    const out = await runPure(applyMembership('a', [['t:1', 1]], ready(1)), { state: s, now: 42, handlers: { 'local.upsert': () => undefined } });
    expect(out.result).toBe('applied');
    expect(out.state.queries.get('a')!.lifecycle.phase).toBe('live');
    expect(out.state.outbox).toEqual([]);
    // The set is known, but no row of it is painted: `materialize` flips authority.
    expect(out.emitted).toEqual([]);
    expect(out.state.queries.get('a')!.lifecycle.answered).toBe(false);
    expect(out.state.dirty.has('a')).toBe(true);
    expect(out.log.find((e) => e.kind === 'local.upsert')).toEqual({
      kind: 'local.upsert',
      table: '_00_view',
      id: new RecordId('_00_view', 'vk'),
      data: { ids: [['t:1', 1]], children: [['c:1', 1]], confirmed: true, updatedAt: 42 },
      mode: 'replace',
    });
    // The index vouches for what the row now holds: members and children.
    expect(out.state.views.get('vk')).toEqual(['t:1', 'c:1']);
    expect(out.dispatched).toEqual([{ type: 'FetchRows' }]);
    const second = await runPure(applyMembership('a', [['t:1', 2]], ready(1)), {
      state: out.state,
      handlers: {
        'local.upsert': () => {
          throw new Error('disk');
        },
      },
    });
    expect(second.emitted).toEqual([expect.objectContaining({ type: 'log', level: 'debug' })]);
  });
  it('verified removal applies an empty set without a row', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'live' }, remoteArray: [['t:1', 1]] })]);
    const out = await runPure(applyMembership('a', [], undefined, true), { state: s, handlers: { 'local.upsert': () => undefined } });
    expect(out.result).toBe('applied');
    expect(out.state.queries.get('a')!.remoteArray).toEqual([]);
  });
});

describe('applySubqueryChildren', () => {
  it('no-op when equal or unknown; otherwise sets and asks for bodies', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' }, subqueryRemoteArray: [['c:1', 1]] })]);
    expect((await runPure(applySubqueryChildren('a', [['c:1', 1]]), { state: s })).dispatched).toEqual([]);
    expect((await runPure(applySubqueryChildren('zz', []), { state: s })).dispatched).toEqual([]);
    const out = await runPure(applySubqueryChildren('a', [['c:2', 1]]), { state: s });
    expect(out.state.queries.get('a')!.subqueryRemoteArray).toEqual([['c:2', 1]]);
    expect(out.dispatched).toEqual([{ type: 'FetchRows' }]);
    // Cold: no `_00_view` row to record them in, and the index is untouched.
    expect(out.log.filter((e) => e.kind === 'local.upsert')).toEqual([]);
    expect(out.state.views.size).toBe(0);
  });
  it('a query with a view row records the children there and in the index; a failed write is logged', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a', viewKey: 'vk' }, lifecycle: { phase: 'live' }, remoteArray: [['t:1', 1]] })]);
    const out = await runPure(applySubqueryChildren('a', [['c:2', 1]]), { state: s, handlers: { 'local.upsert': () => undefined } });
    expect(out.log.find((e) => e.kind === 'local.upsert')).toEqual({
      kind: 'local.upsert',
      table: '_00_view',
      id: new RecordId('_00_view', 'vk'),
      data: { children: [['c:2', 1]] },
      mode: 'merge',
    });
    expect(out.state.views.get('vk')).toEqual(['t:1', 'c:2']);
    expect(out.dispatched).toEqual([{ type: 'FetchRows' }]);
    const failed = await runPure(applySubqueryChildren('a', [['c:3', 1]]), {
      state: s,
      handlers: {
        'local.upsert': () => {
          throw new Error('disk');
        },
      },
    });
    expect(failed.emitted).toEqual([expect.objectContaining({ level: 'debug', message: 'view row write failed' })]);
    expect(failed.dispatched).toEqual([{ type: 'FetchRows' }]);
  });
});

describe('rows the server takes out of a query', () => {
  it('a child nothing else holds is forgotten locally and the query re-renders; a held one stays', async () => {
    const s = buildState(
      [
        buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'live' }, remoteArray: [['t:1', 1]], subqueryRemoteArray: [['c:1', 1], ['c:9', 1]] }),
        buildEntry({ def: { hash: 'b' }, lifecycle: { phase: 'live' }, remoteArray: [['c:9', 1]] }),
      ],
      R.setVersions([['t:1', 1], ['c:1', 1], ['c:9', 1]])
    );
    const out = await runPure(applySubqueryChildren('a', []), {
      state: { ...s, dirty: new Set<string>() },
      handlers: { 'local.upsert': () => undefined, 'local.delete': () => undefined, 'ssp.ingest': () => undefined },
    });
    expect(out.log.filter((e) => e.kind === 'local.delete')).toEqual([expect.objectContaining({ table: 'c', id: 'c:1' })]);
    expect(out.log.find((e) => e.kind === 'ssp.ingest')).toEqual(
      expect.objectContaining({ records: [{ table: 'c', op: 'DELETE', id: 'c:1', record: {} }] })
    );
    expect(out.state.versions.has('c:1')).toBe(false);
    expect(out.state.versions.has('c:9')).toBe(true);
    expect(out.state.dirty.has('a')).toBe(true);
  });
  it('a row with a pending local write is kept, and a follower tab never deletes', async () => {
    const base = buildState(
      [buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'live' }, remoteArray: [['t:1', 1]], subqueryRemoteArray: [['c:1', 1]] })],
      R.setVersions([['t:1', 1], ['c:1', 1]])
    );
    const handlers = { 'local.upsert': () => undefined, 'local.delete': () => undefined, 'ssp.ingest': () => undefined };
    const pending = { ...base, outbox: [buildOutboxItem({ recordId: 'c:1' })] };
    expect((await runPure(applySubqueryChildren('a', []), { state: pending, handlers })).log.some((e) => e.kind === 'local.delete')).toBe(false);
    const follower = { ...base, tabRole: 'follower' as const };
    expect((await runPure(applySubqueryChildren('a', []), { state: follower, handlers })).log.some((e) => e.kind === 'local.delete')).toBe(false);
    const writing = {
      ...base,
      pendingWrites: new Map([['k', { key: 'k', table: 'c', recordId: 'c:1', data: {}, before: null, firstAt: 0, mirrorId: null }]]),
    };
    expect((await runPure(applySubqueryChildren('a', []), { state: writing, handlers })).log.some((e) => e.kind === 'local.delete')).toBe(false);
  });
  it('a leader relays the removal to its followers; a failed local delete keeps the row known', async () => {
    const base = buildState(
      [buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'live' }, remoteArray: [['t:1', 1]], subqueryRemoteArray: [['c:1', 1]] })],
      R.setVersions([['t:1', 1], ['c:1', 1]])
    );
    const ok = { 'local.upsert': () => undefined, 'local.delete': () => undefined, 'ssp.ingest': () => undefined };
    const leader = await runPure(applySubqueryChildren('a', []), { state: { ...base, tabRole: 'leader' as const }, handlers: ok });
    expect(leader.emitted).toContainEqual({ type: 'tabs:broadcast', message: { type: 'ingest', records: [{ table: 'c', op: 'DELETE', id: 'c:1', record: {} }] } });
    const failing = {
      ...ok,
      'local.delete': () => {
        throw new Error('locked');
      },
    };
    const out = await runPure(applySubqueryChildren('a', []), { state: base, handlers: failing });
    expect(out.state.versions.has('c:1')).toBe(true);
    expect(out.log.some((e) => e.kind === 'ssp.ingest')).toBe(false);
  });
});

describe('readMembership', () => {
  const qid = (h: string) => new RecordId('_00_query', h);
  const out1 = (id: string, v = 1) => ({ out: new RecordId('thing', id), version: v });
  it('nothing to read', async () => {
    expect((await runPure(readMembership(env, ['nope']), { state: buildState() })).result).toEqual({ changed: false, failed: false });
  });
  it('single query: one single-shape request; applies a changed set and clears dirt', async () => {
    const s = R.markMembershipDirty(['a'])(buildState([buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'live' }, remoteArray: [['thing:1', 1]] })]));
    const out = await runPure(readMembership(env, ['a']), {
      state: s,
      handlers: {
        'remote.query': (e: any) => {
          expect(e.sql.startsWith('SELECT out, version FROM $in->_00_list_ref WHERE parent IS NONE')).toBe(true);
          return [ok([out1('1'), out1('2')]), ok({ rowCount: 2, state: 'ready' }), ok([])];
        },
        'local.upsert': () => undefined,
      },
    });
    expect(out.result).toEqual({ changed: true, failed: false });
    expect(out.state.queries.get('a')!.remoteArray).toEqual([['thing:1', 1], ['thing:2', 1]]);
    expect(out.state.membershipDirty.size).toBe(0);
    expect(out.dispatched.at(-1)).toEqual({ type: 'SyncOutcome', ok: true, error: undefined });
  });
  it('a meta statement that errored is a failed read, not a lost row', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'live', remote: 'registered' }, remoteArray: [['thing:1', 1]] })]);
    const out = await runPure(readMembership(env, ['a']), {
      state: s,
      handlers: {
        'remote.query': () => [ok([]), { status: 'ERR', error: 'The query was not executed due to a failed transaction' }, ok([])],
      },
    });
    expect(out.result).toEqual({ changed: false, failed: true });
    expect(out.state.queries.get('a')!.lifecycle).toMatchObject({ phase: 'live', remote: 'registered' });
    expect(out.dispatched.filter((e) => e.type === 'EnsureRegistered')).toEqual([]);
    expect(out.dispatched.at(-1)).toEqual({ type: 'SyncOutcome', ok: false, error: 'membership read failed' });
  });
  it('a batch whose meta statement errored is a failed read for every query in it', async () => {
    const s = buildState([
      buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'cached', remote: 'registered' } }),
      buildEntry({ def: { hash: 'b', id: qid('b') }, lifecycle: { phase: 'cached', remote: 'registered' } }),
    ]);
    const out = await runPure(readMembership(env, ['a', 'b']), {
      state: s,
      handlers: { 'remote.query': () => [ok([]), { status: 'ERR', error: 'timeout' }] },
    });
    expect(out.result.failed).toBe(true);
    for (const h of ['a', 'b']) expect(out.state.queries.get(h)!.lifecycle.phase).toBe('cached');
    expect(out.dispatched.filter((e) => e.type === 'EnsureRegistered')).toEqual([]);
  });
  it('equal set on a live query applies nothing; a cached query with the same set still flips to live', async () => {
    const live = buildState([buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'live' }, remoteArray: [['thing:1', 1]], serverState: 'ready' })]);
    const handlers = { 'remote.query': () => [ok([out1('1')]), ok({ rowCount: 1, state: 'ready' }), ok([])], 'local.upsert': () => undefined };
    const a = await runPure(readMembership(env, ['a']), { state: live, handlers });
    expect(a.result.changed).toBe(false);
    expect(a.log.filter((e) => e.kind === 'local.upsert')).toHaveLength(0);
    const cached = buildState([buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'cached' }, remoteArray: [['thing:1', 1]], serverState: 'ready' })]);
    const b = await runPure(readMembership(env, ['a']), { state: cached, handlers });
    expect(b.state.queries.get('a')!.lifecycle.phase).toBe('live');
  });
  it('many queries: one batch request; suspect entries are re-read singly; children applied', async () => {
    const s = buildState([
      buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'live' }, remoteArray: [['thing:1', 1]] }),
      buildEntry({ def: { hash: 'b', id: qid('b') }, lifecycle: { phase: 'live' }, remoteArray: [['thing:2', 1]] }),
    ]);
    const calls: string[] = [];
    const out = await runPure(readMembership(env, ['a', 'b']), {
      state: s,
      handlers: {
        'remote.query': (e: any) => {
          calls.push(e.sql.split('\n')[0]);
          if (e.sql.includes('$ins->')) {
            return [
              ok([{ in: qid('a'), out: new RecordId('thing', '1'), version: 1 }, { in: qid('a'), out: new RecordId('child', 'x'), version: 1, parent: qid('a') }]),
              ok([{ id: qid('a'), rowCount: 1, state: 'ready' }]),
            ];
          }
          return [ok([out1('2'), out1('3')]), ok({ rowCount: 2, state: 'ready' }), ok([])];
        },
        'local.upsert': () => undefined,
      },
    });
    expect(calls).toEqual(['SELECT in, out, version, parent FROM $ins->_00_list_ref;', 'SELECT out, version FROM $in->_00_list_ref WHERE parent IS NONE;']);
    expect(out.state.queries.get('a')!.subqueryRemoteArray).toEqual([['child:x', 1]]);
    expect(out.state.queries.get('b')!.remoteArray).toEqual([['thing:2', 1], ['thing:3', 1]]);
    expect(out.result.changed).toBe(true);
  });
  it('two queries registered under one id both get its answer', async () => {
    const s = buildState(['a', 'b'].map((hash) => buildEntry({ def: { hash, id: qid('shared') }, lifecycle: { phase: 'live' } })));
    let calls = 0;
    const out = await runPure(readMembership(env, ['a', 'b']), {
      state: s,
      handlers: {
        'remote.query': () => {
          calls++;
          return [ok([{ in: qid('shared'), out: new RecordId('thing', '1'), version: 2 }]), ok([{ id: qid('shared'), rowCount: 1, state: 'ready' }])];
        },
        'local.upsert': () => undefined,
      },
    });
    expect(calls).toBe(1);
    for (const hash of ['a', 'b']) expect(out.state.queries.get(hash)!.remoteArray, hash).toEqual([['thing:1', 2]]);
  });
  it('failures: a failed chunk or re-read reports failed; a non-array primary is a failed read', async () => {
    const s = buildState([
      buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'live' }, remoteArray: [['thing:1', 1]] }),
      buildEntry({ def: { hash: 'b', id: qid('b') }, lifecycle: { phase: 'live' }, remoteArray: [['thing:2', 1]] }),
    ]);
    const chunkFail = await runPure(readMembership(env, ['a', 'b']), {
      state: s,
      handlers: {
        'remote.query': () => {
          throw new Error('offline');
        },
      },
    });
    expect(chunkFail.result).toEqual({ changed: false, failed: true });
    expect(chunkFail.dispatched.at(-1)).toMatchObject({ type: 'SyncOutcome', ok: false });
    let n = 0;
    const rereadFail = await runPure(readMembership(env, ['a', 'b']), {
      state: s,
      handlers: {
        'remote.query': (e: any) => {
          n++;
          if (e.sql.includes('$ins->')) return [ok([]), ok([])];
          throw new Error('offline');
        },
      },
    });
    expect(rereadFail.result.failed).toBe(true);
    expect(n).toBe(3);
    const rereadUnusable = await runPure(readMembership(env, ['a', 'b']), {
      state: s,
      handlers: { 'remote.query': (e: any) => (e.sql.includes('$ins->') ? [ok([]), ok([])] : [ok('x'), ok(null), ok(null)]) },
    });
    expect(rereadUnusable.result).toEqual({ changed: false, failed: true });
    const single = buildState([buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'live' }, remoteArray: [['thing:1', 1]] })]);
    const notArray = await runPure(readMembership(env, ['a']), { state: single, handlers: { 'remote.query': () => [ok('x'), ok(null), ok(null)] } });
    expect(notArray.result).toEqual({ changed: false, failed: true });
    expect(notArray.state.queries.get('a')!.lifecycle.phase).toBe('live');
    const batchNotArray = await runPure(readMembership(env, ['a', 'b']), { state: s, handlers: { 'remote.query': () => [ok(null), ok(null)] } });
    expect(batchNotArray.result).toEqual({ changed: false, failed: true });
    const undefinedResult = await runPure(readMembership(env, ['a']), { state: single, handlers: { 'remote.query': () => undefined } });
    expect(undefinedResult.result).toEqual({ changed: false, failed: true });
    const errStmt = await runPure(readMembership(env, ['a']), { state: single, handlers: { 'remote.query': () => [{ status: 'ERR', error: 'x' }, ok(null), ok(null)] } });
    expect(errStmt.result).toEqual({ changed: false, failed: true });
    // None of those is evidence the view is gone.
    for (const r of [notArray, undefinedResult, errStmt]) expect(r.dispatched.filter((d) => d.type === 'EnsureRegistered')).toEqual([]);
  });
  it('materializing views walk the re-read ladder then stop', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'cold' } })]);
    const mat = { 'remote.query': () => [ok([]), ok({ rowCount: 2, state: 'materializing' }), ok([])] };
    const r1 = await runPure(readMembership(env, ['a']), { state: s, handlers: mat });
    expect(r1.state.membershipReread.get('a')).toBe(1);
    expect(r1.state.membershipDirty.has('a')).toBe(true);
    expect(r1.timers.get('membership')).toEqual({ ms: 50, event: { type: 'ReadDirtyMembership' } });
    expect(r1.state.membershipDueAt).toBe(1_700_000_000_000 + 50);
    // Each later step is the timer firing: `readDirtyMembership` releases the
    // deadline, reads, and arms the next step.
    const r2 = await runPure(readDirtyMembership(env), { state: r1.state, handlers: mat });
    expect(r2.timers.get('membership')!.ms).toBe(100);
    const r3 = await runPure(readDirtyMembership(env), { state: r2.state, handlers: mat });
    expect(r3.timers.get('membership')!.ms).toBe(200);
    const r4 = await runPure(readDirtyMembership(env), { state: r3.state, handlers: mat });
    expect(r4.timers.get('membership')!.ms).toBe(400);
    const r5 = await runPure(readDirtyMembership(env), { state: r4.state, handlers: mat });
    expect(r5.timers.get('membership')!.ms).toBe(800);
    const r6 = await runPure(readDirtyMembership(env), { state: r5.state, handlers: mat });
    expect(r6.timers.get('membership')!.ms).toBe(1500);
    const r7 = await runPure(readDirtyMembership(env), { state: r6.state, handlers: mat });
    expect(r7.timers.size).toBe(0);
    expect(r7.state.membershipReread.has('a')).toBe(false);
    expect(r7.state.membershipDueAt).toBeNull();
    const landed = await runPure(readMembership(env, ['a']), {
      state: r2.state,
      handlers: { 'remote.query': () => [ok([out1('1')]), ok({ rowCount: 1, state: 'ready' }), ok([])], 'local.upsert': () => undefined },
    });
    expect(landed.state.membershipReread.has('a')).toBe(false);
  });
  it('arms the shortest ladder step due across several materializing views', async () => {
    const s = R.setMembershipReread('b', 3)(
      buildState([
        buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'cold' } }),
        buildEntry({ def: { hash: 'b', id: qid('b') }, lifecycle: { phase: 'cold' } }),
      ])
    );
    const out = await runPure(readMembership(env, ['a', 'b']), {
      state: s,
      handlers: {
        'remote.query': (e: any) =>
          e.sql.includes('$ins->')
            ? [ok([]), ok([{ id: qid('a'), rowCount: 0, state: 'materializing' }, { id: qid('b'), rowCount: 0, state: 'materializing' }])]
            : [ok([]), ok({ rowCount: 0, state: 'materializing' }), ok([])],
      },
    });
    // 'b' is on step 3 (400 ms), 'a' on its first (50 ms): the first wins.
    expect(out.state.membershipReread.get('a')).toBe(1);
    expect(out.state.membershipReread.get('b')).toBe(4);
    expect(out.timers.get('membership')).toEqual({ ms: 50, event: { type: 'ReadDirtyMembership' } });
  });
  it('skips entries that vanish between the read and the apply', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'live' }, remoteArray: [] })]);
    const out = await runPure(readMembership(env, ['a']), {
      state: s,
      handlers: {
        'remote.query': (_e, ctx) => {
          ctx.state = R.removeQuery('a')(ctx.state);
          return [ok([out1('1')]), ok({ rowCount: 1, state: 'ready' }), ok([])];
        },
      },
    });
    expect(out.result.changed).toBe(false);
  });
});

describe('dirty helpers', () => {
  it('markMembershipDirty coalesces into one timer; readDirtyMembership is a no-op when clean', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' } })]);
    const out = await runPure(markMembershipDirty(['a']), { state: s });
    expect(out.state.membershipDirty.has('a')).toBe(true);
    expect(out.timers.get('membership')).toEqual({ ms: 5, event: { type: 'ReadDirtyMembership' } });
    const clean = await runPure(readDirtyMembership(env), { state: s });
    expect(clean.log.filter((e) => e.kind === 'remote.query')).toHaveLength(0);
    const dirty = await runPure(readDirtyMembership(env), {
      state: out.state,
      handlers: { 'remote.query': () => [ok([]), ok(null), ok([])] },
    });
    expect(dirty.log.filter((e) => e.kind === 'remote.query')).toHaveLength(1);
  });

  it('reads at once after a quiet spell, and waits out the window after a recent read', async () => {
    const now = 1_000_000;
    const quiet = await runPure(markMembershipDirty(['a']), { state: buildState([buildEntry({ def: { hash: 'a' }, lastPolledAt: now - 5_000 })]), now });
    expect(quiet.timers.get('membership')?.ms).toBe(5);
    const recent = await runPure(markMembershipDirty(['a', 'b']), {
      state: buildState([buildEntry({ def: { hash: 'a' }, lastPolledAt: now - 30 }), buildEntry({ def: { hash: 'b' }, lastPolledAt: null })]),
      now,
    });
    expect(recent.timers.get('membership')?.ms).toBe(20);
  });

  it('arms the window once per burst, and again for dirt the read left behind', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' } }), buildEntry({ def: { hash: 'b' } })]);
    const first = await runPure(markMembershipDirty(['a']), { state: s });
    // A second event inside the same window must NOT push the read out: with
    // `timer.set` replacing the pending timer, re-arming on every LIVE event
    // starved the read on a busy table.
    const second = await runPure(markMembershipDirty(['b']), { state: first.state });
    expect(second.timers.has('membership')).toBe(false);
    expect([...second.state.membershipDirty]).toEqual(['a', 'b']);

    // A read that cannot answer a hash leaves it dirty, and re-arms for it.
    const stuck = await runPure(readDirtyMembership(env), {
      state: second.state,
      handlers: { 'remote.query': () => { throw new Error('offline'); } },
    });
    expect(stuck.state.membershipDirty.size).toBe(2);
    expect(stuck.timers.get('membership')).toEqual({ ms: 50, event: { type: 'ReadDirtyMembership' } });
  });

  it('readDirtyMembership preserves the materializing ladder timer instead of clobbering it with 50 ms', async () => {
    const s = R.compose(R.markMembershipDirty(['a']), R.setMembershipReread('a', 2))(
      buildState([buildEntry({ def: { hash: 'a', id: new RecordId('_00_query', 'a') }, lifecycle: { phase: 'cold' } })])
    );
    const out = await runPure(readDirtyMembership(env), {
      state: s,
      handlers: { 'remote.query': () => [ok([]), ok({ rowCount: 3, state: 'materializing' }), ok([])] },
    });
    // Attempt 2 -> 200 ms on the ladder; must NOT be overwritten with MEMBERSHIP_COALESCE_MS (50 ms).
    expect(out.state.membershipReread.get('a')).toBe(3);
    expect(out.timers.get('membership')).toEqual({ ms: 200, event: { type: 'ReadDirtyMembership' } });
  });

  it('other dirt left after the read takes the coalesce window, ahead of a longer ladder step', async () => {
    const both = R.compose(R.markMembershipDirty(['a']), R.setMembershipReread('a', 2))(
      buildState([
        buildEntry({ def: { hash: 'a', id: new RecordId('_00_query', 'a') }, lifecycle: { phase: 'cold' } }),
        buildEntry({ def: { hash: 'b', id: new RecordId('_00_query', 'b') }, lifecycle: { phase: 'live' } }),
      ])
    );
    // `b` turns dirty while the read of `a` is in flight (a LIVE event mid-read).
    const midRead = await runPure(readDirtyMembership(env), {
      state: both,
      handlers: {
        'remote.query': (_e, ctx) => {
          ctx.state = R.markMembershipDirty(['b'])(ctx.state);
          return [ok([]), ok({ rowCount: 3, state: 'materializing' }), ok([])];
        },
      },
    });
    expect(midRead.timers.get('membership')).toEqual({ ms: 50, event: { type: 'ReadDirtyMembership' } });

    // A read that leaves nothing behind and no ladder arms nothing.
    const onlyB = R.compose(R.markMembershipDirty(['b']), R.setMembershipDueAt(1_700_000_000_000))(
      buildState([buildEntry({ def: { hash: 'b', id: new RecordId('_00_query', 'b') }, lifecycle: { phase: 'live' } })])
    );
    const done = await runPure(readDirtyMembership(env), {
      state: onlyB,
      handlers: { 'remote.query': () => [ok([]), ok({ rowCount: 0, state: 'ready' }), ok([])], 'local.upsert': () => undefined },
    });
    expect(done.timers.has('membership')).toBe(false);
    expect(done.state.membershipDueAt).toBeNull();
  });
});

describe('armMembershipRead', () => {
  const now = 1_700_000_000_000;
  const at = (dueAt: number | null) => R.setMembershipDueAt(dueAt)(buildState([buildEntry({ def: { hash: 'a' } })]));

  it('pulls a pending read earlier but never pushes it later', async () => {
    // A LIVE event during a 1.5 s ladder step: the read goes out at the leading edge.
    const sooner = await runPure(markMembershipDirty(['a']), { state: at(now + 1_500), now });
    expect(sooner.timers.get('membership')).toEqual({ ms: 5, event: { type: 'ReadDirtyMembership' } });
    expect(sooner.state.membershipDueAt).toBe(now + 5);
    // A later arm leaves the earlier deadline alone.
    const later = await runPure(armMembershipRead(800), { state: sooner.state, now });
    expect(later.timers.has('membership')).toBe(false);
    expect(later.state.membershipDueAt).toBe(now + 5);
  });

  it('holds off while a read runs, unless that read is long gone', async () => {
    const running = await runPure(armMembershipRead(5), { state: at(now - 10), now });
    expect(running.timers.has('membership')).toBe(false);
    const stale = await runPure(armMembershipRead(5), { state: at(now - 181_000), now });
    expect(stale.timers.get('membership')?.ms).toBe(5);
    expect(stale.state.membershipDueAt).toBe(now + 5);
  });
});

describe('applyEdgeDeltas', () => {
  const handlers = { 'local.upsert': () => undefined };
  const live = (over: Record<string, unknown> = {}) =>
    buildEntry({ def: { hash: 'a', viewKey: 'vk' }, lifecycle: { phase: 'live', remote: 'registered' }, remoteArray: [['t:1', 1]], ...over });

  it('commits a joining row to a live view without reading the edges', async () => {
    const out = await runPure(applyEdgeDeltas([{ hash: 'a', id: 't:2', version: 1 }, { hash: 'a', id: 't:1', version: 3 }]), {
      state: buildState([live()]),
      handlers,
    });
    expect([...out.result]).toEqual(['a']);
    expect(out.state.queries.get('a')!.remoteArray).toEqual([['t:1', 3], ['t:2', 1]]);
    expect(out.log.some((e) => e.kind === 'remote.query')).toBe(false);
    // The durable view row follows, and the bodies are asked for.
    expect(out.log.filter((e) => e.kind === 'local.upsert')).toHaveLength(1);
    expect(out.dispatched).toContainEqual({ type: 'FetchRows' });
  });

  it('takes the fast path for a planned query with no LIMIT too', async () => {
    const out = await runPure(applyEdgeDeltas([{ hash: 'a', id: 't:2', version: 1 }]), {
      state: buildState([live({ def: { hash: 'a', viewKey: 'vk', plan: { table: 't' } } })]),
      handlers,
    });
    expect([...out.result]).toEqual(['a']);
  });

  it('settles a delta it already holds without writing anything', async () => {
    const out = await runPure(applyEdgeDeltas([{ hash: 'a', id: 't:1', version: 1 }]), { state: buildState([live()]) });
    expect([...out.result]).toEqual(['a']);
    expect(out.log.some((e) => e.kind === 'local.upsert')).toBe(false);
  });

  it('leaves to the read a view whose membership is not known and current', async () => {
    const deltas = [{ hash: 'a', id: 't:2', version: 1 }];
    for (const entry of [
      live({ lifecycle: { phase: 'cold' } }),
      live({ lifecycle: { phase: 'cached' } }),
      live({ lifecycle: { phase: 'view-lost' } }),
      live({ serverState: 'materializing' }),
      live({ viewLostRetryAt: 9_000 }),
      // A bounded view: the row this one pushes out must leave in the same render.
      live({ def: { hash: 'a', surql: 'SELECT * FROM t ORDER BY at DESC LIMIT 10' } }),
      live({ def: { hash: 'a', plan: { table: 't', limit: 10 } } }),
    ]) {
      const out = await runPure(applyEdgeDeltas(deltas), { state: buildState([entry]) });
      expect(out.result.size).toBe(0);
      expect(out.state.queries.get('a')!.remoteArray).toEqual([['t:1', 1]]);
    }
    expect((await runPure(applyEdgeDeltas([{ hash: 'zz', id: 't:2', version: 1 }]), { state: buildState([live()]) })).result.size).toBe(0);
  });

  it('commits a version bump of a held row in a bounded view without reading the edges', async () => {
    for (const def of [
      { hash: 'a', viewKey: 'vk', surql: 'SELECT * FROM t ORDER BY at DESC LIMIT 10' },
      { hash: 'a', viewKey: 'vk', plan: { table: 't', limit: 10 } },
    ]) {
      const out = await runPure(applyEdgeDeltas([{ hash: 'a', id: 't:1', version: 4 }]), { state: buildState([live({ def })]), handlers });
      expect([...out.result]).toEqual(['a']);
      expect(out.state.queries.get('a')!.remoteArray).toEqual([['t:1', 4]]);
      expect(out.log.some((e) => e.kind === 'remote.query')).toBe(false);
    }
  });

  it('leaves a bounded view to the read when any delta in the batch is a joiner', async () => {
    const entry = live({ def: { hash: 'a', plan: { table: 't', limit: 10 } } });
    const out = await runPure(applyEdgeDeltas([{ hash: 'a', id: 't:1', version: 4 }, { hash: 'a', id: 't:2', version: 1 }]), {
      state: buildState([entry]),
    });
    expect(out.result.size).toBe(0);
    expect(out.state.queries.get('a')!.remoteArray).toEqual([['t:1', 1]]);
  });
});

describe('readMembership after a LIVE delta', () => {
  const qid = (h: string) => new RecordId('_00_query', h);
  it('a read sent before a row joined does not take it back', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a', id: qid('a') }, lifecycle: { phase: 'live' }, remoteArray: [['thing:1', 1]], serverState: 'ready' })]);
    const out = await runPure(readMembership(env, ['a']), {
      state: s,
      handlers: {
        // The server answers for the moment it ran the read; the delta lands
        // while the answer travels back.
        'remote.query': (_e: any, ctx: any) => {
          ctx.state = R.commitMembership('a', [['thing:1', 1], ['thing:2', 1]], true)(ctx.state);
          return [ok([{ out: new RecordId('thing', '1'), version: 1 }]), ok({ rowCount: 1, state: 'ready' }), ok([])];
        },
        'local.upsert': () => undefined,
      },
    });
    expect(out.state.queries.get('a')!.remoteArray).toEqual([['thing:1', 1], ['thing:2', 1]]);
  });
});
