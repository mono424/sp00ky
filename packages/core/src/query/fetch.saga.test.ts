import { describe, expect, it } from 'vitest';
import { RecordId } from 'surrealdb';
import { runPure } from '../testing/run-pure';
import { buildEntry, buildOutboxItem, buildState } from '../testing/build';
import * as R from '../state/reducers';
import { defaultEnv } from './env';
import { fetchRows, landChunk } from './fetch.saga';
import type { StatementResult } from '../kernel/effects';

const env = defaultEnv({ tables: [{ name: 'thing', columns: { a: {} } }] } as any);
const ok = (result: unknown): StatementResult => ({ status: 'OK', result });
const live = { phase: 'live' } as const;
const primed = (s: ReturnType<typeof buildState>) => ({ ...s, primed: true });

describe('fetchRows', () => {
  it('waits for the prime and returns on an empty plan (resetting the attempt counter)', async () => {
    const s = R.patchSync({ fetchAttempts: 3 })(buildState());
    const out = await runPure(fetchRows(env), { state: s, handlers: { 'state.wait': (_e, ctx) => void (ctx.state = { ...ctx.state, primed: true }) } });
    expect(out.state.sync.fetchAttempts).toBe(0);
    expect(out.log.filter((e) => e.kind === 'remote.query')).toHaveLength(0);
  });

  it('fetches the deduped set once, writes + ingests bodies, records versions, balances fetch depth', async () => {
    const s = primed(
      buildState(
        [
          buildEntry({ def: { hash: 'a' }, lifecycle: live, remoteArray: [['thing:1', 2], ['thing:2', 1]] }),
          buildEntry({ def: { hash: 'b' }, lifecycle: live, remoteArray: [['thing:2', 1], ['thing:3', 1]] }),
        ],
        R.setVersions([['thing:3', 1], ['thing:1', 1]]),
        R.outboxReplace([buildOutboxItem({ type: 'delete', recordId: 'thing:2' })])
      )
    );
    const depths: number[] = [];
    const out = await runPure(fetchRows(env), {
      state: s,
      epoch: 7,
      handlers: {
        'remote.query': (e: any, ctx) => {
          depths.push(ctx.state.queries.get('a')!.lifecycle.fetchDepth);
          expect(e.sql).toBe('SELECT * FROM $ids');
          expect(e.vars.ids).toEqual([new RecordId('thing', '1')]);
          return [ok([{ id: new RecordId('thing', '1'), a: 'x', junk: true }])];
        },
        'local.execute': () => undefined,
        'ssp.ingest': () => undefined,
      },
    });
    expect(depths).toEqual([1]);
    expect(out.state.queries.get('a')!.lifecycle.fetchDepth).toBe(0);
    expect(out.state.versions.get('thing:1')).toBe(2);
    const exec = out.log.find((e) => e.kind === 'local.execute') as any;
    expect(exec.vars.content0).toEqual({ a: 'x', _00_rv: 2 });
    expect(exec.epoch).toBe(7);
    expect(out.log.findIndex((e) => e.kind === 'local.epoch')).toBeLessThan(out.log.findIndex((e) => e.kind === 'all'));
    const ingest = out.log.find((e) => e.kind === 'ssp.ingest') as any;
    expect(ingest.records).toEqual([{ table: 'thing', op: 'UPDATE', id: 'thing:1', record: { id: new RecordId('thing', '1'), a: 'x', _00_rv: 2 } }]);
    expect(out.dispatched).toEqual([{ type: 'SyncOutcome', ok: true, error: undefined }]);
    expect(out.state.dirty.has('a')).toBe(true);
  });

  it('a body the server does not return is remembered at the requested version so the plan converges', async () => {
    const s = primed(buildState([buildEntry({ def: { hash: 'a' }, lifecycle: live, remoteArray: [['thing:1', 1], ['other:2', 1]] })]));
    let calls = 0;
    const out = await runPure(fetchRows(env), {
      state: s,
      handlers: {
        'remote.query': () => {
          calls++;
          return [ok([{ id: new RecordId('other', '2'), z: 1 }, { nope: true }])];
        },
        'local.execute': () => undefined,
        'ssp.ingest': () => undefined,
      },
    });
    expect(calls).toBe(1);
    expect(out.state.versions.get('thing:1')).toBe(1);
    expect(out.state.versions.get('other:2')).toBe(1);
    const extra = await runPure(fetchRows(env), {
      state: s,
      handlers: {
        'remote.query': () => [ok([{ id: new RecordId('thing', '1') }, { id: new RecordId('thing', 'unrequested') }])],
        'local.execute': () => undefined,
        'ssp.ingest': (e: any) => {
          expect(e.records[1]).toMatchObject({ id: 'thing:unrequested', record: { _00_rv: 0 } });
        },
      },
    });
    expect(extra.state.versions.has('thing:unrequested')).toBe(false);
    const ingest = out.log.find((e) => e.kind === 'ssp.ingest') as any;
    expect(ingest.records[0]).toMatchObject({ table: 'other', op: 'CREATE', record: { z: 1, _00_rv: 1 } });
  });

  it('failures back off: transport error, ERR statement, non-array result, local write error; ingest errors are logged only', async () => {
    const s = primed(buildState([buildEntry({ def: { hash: 'a' }, lifecycle: live, remoteArray: [['thing:1', 1]] })]));
    const expectBackoff = (out: Awaited<ReturnType<typeof runPure>>, attempts: number) => {
      expect(out.state.sync.fetchAttempts).toBe(attempts);
      expect(out.timers.get('fetch')).toEqual({ ms: 500 * 2 ** (attempts - 1), event: { type: 'FetchRows' } });
      expect(out.state.queries.get('a')!.lifecycle.fetchDepth).toBe(0);
      expect(out.dispatched.at(-1)).toMatchObject({ type: 'SyncOutcome', ok: false });
    };
    expectBackoff(await runPure(fetchRows(env), { state: s, handlers: { 'remote.query': () => { throw new Error('offline'); } } }), 1);
    expectBackoff(await runPure(fetchRows(env), { state: s, handlers: { 'remote.query': () => [{ status: 'ERR', error: 'x' }] } }), 1);
    expectBackoff(await runPure(fetchRows(env), { state: s, handlers: { 'remote.query': () => [ok('nope')] } }), 1);
    expectBackoff(
      await runPure(fetchRows(env), {
        state: R.patchSync({ fetchAttempts: 1 })(s),
        handlers: {
          'remote.query': () => [ok([{ id: new RecordId('thing', '1') }])],
          'local.execute': () => {
            throw new Error('stale epoch');
          },
        },
      }),
      2
    );
    const ingestFail = await runPure(fetchRows(env), {
      state: s,
      handlers: {
        'remote.query': () => [ok([{ id: new RecordId('thing', '1') }])],
        'local.execute': () => undefined,
        'ssp.ingest': () => {
          throw new Error('wasm');
        },
      },
    });
    expect(ingestFail.state.sync.fetchAttempts).toBe(0);
    expect(ingestFail.emitted).toContainEqual(expect.objectContaining({ message: 'circuit ingest failed' }));
  });

  it('a leader relays landed bodies to followers', async () => {
    const s = { ...primed(buildState([buildEntry({ def: { hash: 'a' }, lifecycle: live, remoteArray: [['thing:1', 1]] })])), tabRole: 'leader' as const };
    const out = await runPure(fetchRows(env), {
      state: s,
      handlers: { 'remote.query': () => [ok([{ id: new RecordId('thing', '1') }])], 'local.execute': () => undefined, 'ssp.ingest': () => undefined },
    });
    expect(out.emitted).toContainEqual({ type: 'tabs:broadcast', message: { type: 'ingest', records: [expect.objectContaining({ id: 'thing:1' })] } });
  });

  it('loops until the plan is empty', async () => {
    const s = primed(buildState([buildEntry({ def: { hash: 'a' }, lifecycle: live, remoteArray: [['thing:1', 1]] })]));
    let calls = 0;
    const out = await runPure(fetchRows(env), {
      state: s,
      handlers: {
        'remote.query': (_e, ctx) => {
          calls++;
          if (calls === 1) ctx.state = R.commitMembership('a', [['thing:1', 1], ['thing:2', 1]], true)(ctx.state);
          return [ok([])];
        },
      },
    });
    expect(calls).toBe(2);
    expect(out.state.versions.get('thing:2')).toBe(1);
  });
  it('marks fetches on already-answered queries as background and assigns remote priority', async () => {
    const answeredState = primed(
      buildState([
        buildEntry({
          def: { hash: 'painted' },
          subscribers: 1,
          lifecycle: { phase: 'live', answered: true, notified: true },
          remoteArray: [['thing:1', 2]],
        }),
      ])
    );
    const seen: Array<{ fetchDepth: number; backgroundDepth: number; priority?: string }> = [];
    const out = await runPure(fetchRows(env), {
      state: answeredState,
      handlers: {
        'remote.query': (e: any, ctx) => {
          const l = ctx.state.queries.get('painted')!.lifecycle;
          seen.push({ fetchDepth: l.fetchDepth, backgroundDepth: l.backgroundDepth, priority: e.priority });
          return [ok([{ id: new RecordId('thing', '1'), a: 'v2' }])];
        },
        'local.execute': () => undefined,
        'ssp.ingest': () => undefined,
      },
    });
    expect(seen).toEqual([{ fetchDepth: 1, backgroundDepth: 1, priority: 'normal' }]);
    expect(out.state.queries.get('painted')!.lifecycle).toMatchObject({ fetchDepth: 0, backgroundDepth: 0 });

    const coldSubscribed = primed(
      buildState([
        buildEntry({
          def: { hash: 'cold' },
          subscribers: 1,
          lifecycle: { phase: 'live', answered: false },
          remoteArray: [['thing:2', 1]],
        }),
      ])
    );
    let coldPriority: string | undefined;
    await runPure(fetchRows(env), {
      state: coldSubscribed,
      handlers: {
        'remote.query': (e: any, ctx) => {
          const l = ctx.state.queries.get('cold')!.lifecycle;
          expect(l.fetchDepth).toBe(1);
          expect(l.backgroundDepth).toBe(0);
          coldPriority = e.priority;
          return [ok([{ id: new RecordId('thing', '2'), a: 'v1' }])];
        },
        'local.execute': () => undefined,
        'ssp.ingest': () => undefined,
      },
    });
    expect(coldPriority).toBe('high');

    const preloadOnly = primed(
      buildState([
        buildEntry({
          def: { hash: 'pre' },
          subscribers: 0,
          lifecycle: { phase: 'live', answered: false },
          remoteArray: [['thing:3', 1]],
        }),
      ])
    );
    let preloadPriority: string | undefined;
    await runPure(fetchRows(env), {
      state: preloadOnly,
      handlers: {
        'remote.query': (e: any) => {
          preloadPriority = e.priority;
          return [ok([{ id: new RecordId('thing', '3'), a: 'v1' }])];
        },
        'local.execute': () => undefined,
        'ssp.ingest': () => undefined,
      },
    });
    // Row downloads run on the serial fetch lane and never drop below `normal`,
    // so a preload batch never holds up a foreground click's download behind it.
    expect(preloadPriority).toBe('normal');
  });
});

describe('landChunk', () => {
  const typed = defaultEnv({
    tables: [
      {
        name: 'broadcast',
        columns: {
          title: { type: 'string', optional: false },
          owner: { type: 'string', recordId: true, optional: false },
          club: { type: 'string', recordId: true, optional: true },
          note: { type: 'string', optional: true },
        },
      },
    ],
  } as any);

  // `UPDATE broadcast:x UNSET club` leaves no `club` key in the body the server
  // returns, and a MERGE that does not name it kept the stale local club.
  it('names each optional column the body lacks as undefined so the MERGE clears it', async () => {
    const rid = new RecordId('broadcast', 'x');
    const out = await runPure(landChunk(typed, ['broadcast:x'], [{ id: rid, title: 't', note: 'n', _00_extra: 1 }], new Map([['broadcast:x', 4]]), buildState(), 3), {
      handlers: { 'local.execute': () => undefined, 'ssp.ingest': () => undefined },
    });
    expect(out.result).toBe(true);
    const exec = out.log.find((e) => e.kind === 'local.execute') as any;
    expect(exec.query.sql).toContain('UPSERT ONLY $id0 MERGE $content0');
    expect(exec.vars.content0).toStrictEqual({ club: undefined, title: 't', note: 'n', _00_extra: 1, _00_rv: 4 });
    expect(Object.prototype.hasOwnProperty.call(exec.vars.content0, 'club')).toBe(true);
    // A required column (`owner`) is never cleared: its absence means hidden, not unset.
    expect(Object.prototype.hasOwnProperty.call(exec.vars.content0, 'owner')).toBe(false);
    // The circuit record carries no clear: CREATE/UPDATE replace the circuit row.
    const ingest = out.log.find((e) => e.kind === 'ssp.ingest') as any;
    expect(ingest.records[0].record).toStrictEqual({ id: rid, title: 't', note: 'n', _00_extra: 1, _00_rv: 4 });
  });

  const queued = (id: string, data: Record<string, unknown>) => ({
    id: new RecordId('_00_pending_mutations', id),
    recordId: 'broadcast:x',
    tableName: 'broadcast',
    mutationType: 'update',
    data,
  });
  const item = (id: string, over = {}) =>
    buildOutboxItem({ id: `_00_pending_mutations:${id}`, type: 'update', recordId: 'broadcast:x', table: 'broadcast', ...over });

  it('keeps the own updates still queued for the row over the body of the server, the last one winning', async () => {
    const rid = new RecordId('broadcast', 'x');
    const state = buildState(
      [],
      R.outboxReplace([item('1'), item('2'), item('0', { status: 'acked', ackedAt: 1 }), item('9', { recordId: 'broadcast:other' })])
    );
    const out = await runPure(landChunk(typed, ['broadcast:x'], [{ id: rid, title: 'server', note: 'server' }], new Map([['broadcast:x', 4]]), state, 3), {
      state,
      handlers: {
        // Read back in any order; only the queued ones of this row are asked for.
        'local.query': (e: any) => {
          expect(e.vars.ids.map((i: RecordId) => i.id)).toEqual(['1', '2']);
          return [[queued('2', { title: 'second' }), queued('1', { title: 'first', owner: 'user:me' })]];
        },
        'local.execute': () => undefined,
        'ssp.ingest': () => undefined,
      },
    });
    const execs = out.log.filter((e) => e.kind === 'local.execute') as any[];
    expect(execs).toHaveLength(1);
    expect(execs[0].vars.content0).toMatchObject({ title: 'second', note: 'server', _00_rv: 4 });
    const ingest = out.log.find((e) => e.kind === 'ssp.ingest') as any;
    expect(ingest.records[0].record).toMatchObject({ title: 'second', note: 'server', owner: new RecordId('user', 'me'), _00_rv: 4 });
    expect(out.state.versions.get('broadcast:x')).toBe(4);
  });

  it('puts an update made while the body landed back over it, and a debounced one', async () => {
    const rid = new RecordId('broadcast', 'x');
    const out = await runPure(landChunk(typed, ['broadcast:x'], [{ id: rid, title: 'server', note: 'server' }], new Map([['broadcast:x', 4]]), buildState(), 3), {
      state: buildState(),
      handlers: {
        'local.query': () => [[queued('1', { title: 'typed' })]],
        'local.execute': (_e, ctx) => {
          if (ctx.state.outbox.length > 0) return;
          ctx.state = R.compose(
            R.outboxReplace([item('1')]),
            R.mergePendingWrite({ key: 'k', table: 'broadcast', recordId: 'broadcast:x', data: { note: 'typing' }, before: null, firstAt: 1, mirrorId: null })
          )(ctx.state);
        },
        'ssp.ingest': () => undefined,
      },
    });
    const execs = out.log.filter((e) => e.kind === 'local.execute') as any[];
    expect(execs).toHaveLength(2);
    expect(execs[1].vars.content0).toStrictEqual({ title: 'typed', note: 'typing' });
    const ingest = out.log.find((e) => e.kind === 'ssp.ingest') as any;
    expect(ingest.records[0].record).toMatchObject({ title: 'typed', note: 'typing', _00_rv: 4 });
  });

  it('lands the body as it came when the own writes cannot be read, or are of no use', async () => {
    const land = async (table: string, answer: () => unknown) => {
      const id = `${table}:x`;
      const state = buildState([], R.outboxReplace([item('1', { recordId: id, table })]));
      const out = await runPure(landChunk(typed, [id], [{ id: new RecordId(table, 'x'), title: 'server' }], new Map([[id, 4]]), state, 3), {
        state,
        handlers: { 'local.query': answer, 'local.execute': () => undefined, 'ssp.ingest': () => undefined },
      });
      const execs = out.log.filter((e) => e.kind === 'local.execute') as any[];
      expect(execs).toHaveLength(1);
      return { title: execs[0].vars.content0.title, warned: out.emitted.filter((e) => e.type === 'log').map((e: any) => e.message) };
    };
    const unread = ['queued writes not read; a landed body may show without them'];
    expect(
      await land('broadcast', () => {
        throw new Error('store closed');
      })
    ).toEqual({ title: 'server', warned: unread });
    // Pushed and deleted meanwhile, or not a row this client can read.
    expect(await land('broadcast', () => [])).toEqual({ title: 'server', warned: [] });
    expect(await land('broadcast', () => [[{ id: new RecordId('_00_pending_mutations', '1') }]])).toEqual({ title: 'server', warned: [] });
    // A table the schema does not know: the data goes over it as stored.
    expect(await land('other', () => [[{ ...queued('1', { title: 'mine' }), recordId: 'other:x', tableName: 'other' }]])).toEqual({ title: 'mine', warned: [] });
  });

  it('says so when a write made while the body landed cannot be put back', async () => {
    const rid = new RecordId('broadcast', 'x');
    let writes = 0;
    const out = await runPure(landChunk(typed, ['broadcast:x'], [{ id: rid, title: 'server' }], new Map([['broadcast:x', 4]]), buildState(), 3), {
      state: buildState(),
      handlers: {
        'local.query': () => [[queued('1', { title: 'typed' })]],
        'local.execute': (_e, ctx) => {
          if (++writes > 1) throw new Error('store closed');
          ctx.state = R.outboxReplace([item('1')])(ctx.state);
        },
        'ssp.ingest': () => undefined,
      },
    });
    expect(out.emitted.filter((e) => e.type === 'log').map((e: any) => e.message)).toEqual(['own write not put back over a landed body']);
    // What shows has the write all the same.
    const ingest = out.log.find((e) => e.kind === 'ssp.ingest') as any;
    expect(ingest.records[0].record).toMatchObject({ title: 'typed', _00_rv: 4 });
  });

  it('a body from before an own write the server has acknowledged since does not land over it', async () => {
    const rid = new RecordId('broadcast', 'x');
    const land = async (held: number, ackedAs: number | undefined, version: number) => {
      const state = buildState([], R.compose(R.outboxReplace([item('1', { status: 'acked', ackedAt: 1, ackedAs })]), R.setVersions([['broadcast:x', held]])));
      const out = await runPure(landChunk(typed, ['broadcast:x'], [{ id: rid, title: 'server' }], new Map([['broadcast:x', version]]), state, 3), {
        state,
        handlers: { 'local.execute': () => undefined, 'ssp.ingest': () => undefined },
      });
      return { written: out.log.filter((e) => e.kind === 'local.execute').length, held: out.state.versions.get('broadcast:x') };
    };
    expect(await land(6, 6, 5)).toEqual({ written: 0, held: 6 });
    // The body has the write, or nothing says which version the write got.
    expect(await land(6, 6, 6)).toEqual({ written: 1, held: 6 });
    expect(await land(6, undefined, 5)).toEqual({ written: 1, held: 5 });
    // The server counts from somewhere else: the plan would ask again forever.
    expect(await land(5000, 4000, 5)).toEqual({ written: 1, held: 5 });
  });

  it('names nothing for a table without a schema', async () => {
    const out = await runPure(landChunk(typed, ['other:1'], [{ id: new RecordId('other', '1'), z: 1 }], new Map([['other:1', 1]]), buildState(), 0), {
      handlers: { 'local.execute': () => undefined, 'ssp.ingest': () => undefined },
    });
    const exec = out.log.find((e) => e.kind === 'local.execute') as any;
    expect(exec.vars.content0).toStrictEqual({ z: 1, _00_rv: 1 });
  });
});
