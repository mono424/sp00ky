import { describe, expect, it } from 'vitest';
import { RecordId } from 'surrealdb';
import { runPure } from '../testing/run-pure';
import { buildEntry, buildOutboxItem, buildState } from '../testing/build';
import * as R from '../state/reducers';
import { NO_BASE, type ClientState } from '../state/client-state';
import { defaultEnv } from '../query/env';
import { drain, loadOutbox, refreshFailedCount, rollback } from './push.saga';
import type { StatementResult } from '../kernel/effects';
import { ACK_REFUSED, BATCH_SKIPPED, type PendingMutationRow } from './rows';
import { SPLICE_BASE } from './text-splice';

const env = defaultEnv({ tables: [{ name: 'thing', columns: {} }] } as any, { outboxBatchSize: 2 });
const ok = (result: unknown = null): StatementResult => ({ status: 'OK', result });
const err = (error: string): StatementResult => ({ status: 'ERR', error });
/** What SurrealDB answers for a chained statement whose predecessor failed. */
const skipped = (): StatementResult => err(`An error occurred: ${BATCH_SKIPPED}`);
/** The row numbers a pushed batch carries, from its `$id<i>` vars. */
const pushedRows = (vars: Record<string, unknown>) =>
  Object.keys(vars)
    .filter((k) => /^id\d+$/.test(k))
    .map((k) => String((vars[k] as RecordId).id));
const pendingRow = (n: number, type: PendingMutationRow['mutationType'] = 'create', extra: Partial<PendingMutationRow> = {}) => ({
  id: `_00_pending_mutations:m${n}`,
  mutationType: type,
  recordId: `thing:${n}`,
  tableName: 'thing',
  data: type === 'delete' ? undefined : { a: n },
  beforeRecord: type === 'create' ? undefined : { id: `thing:${n}`, a: 0, _00_rv: 7 },
  createdAt: 1,
  v: 2,
  ...extra,
});
const items = (...ns: number[]) => ns.map((n) => buildOutboxItem({ id: `_00_pending_mutations:m${n}`, recordId: `thing:${n}`, type: 'create' }));
const stateWith = (rows: number[], ...extra: Parameters<typeof buildState>[1][]) =>
  buildState([buildEntry({ def: { hash: 'q', tableName: 'thing' } })], R.outboxReplace(items(...rows)), ...extra);

describe('drain', () => {
  it('re-types stored payloads from the schema before pushing (a stored record field is a string)', async () => {
    const typedEnv = defaultEnv({ tables: [{ name: 'thing', columns: { owner: { recordId: true } } }] } as any, { outboxBatchSize: 2 });
    let vars: any = null;
    await runPure(drain(typedEnv), {
      state: stateWith([1]),
      handlers: {
        'local.query': (e: any) => (e.sql === 'SELECT * FROM $ids' ? [[pendingRow(1, 'create', { data: { owner: 'user:u1' } })]] : []),
        'remote.query': (e: any) => ((vars = e.vars), [ok()]),
      },
    });
    expect(vars.d0_owner).toEqual(new RecordId('user', 'u1'));
  });

  it('pushes batches in FIFO order, acks each accepted row, deletes its pending row, then loops', async () => {
    const pushed: string[] = [];
    const out = await runPure(drain(env), {
      state: stateWith([1, 2, 3]),
      now: 500,
      handlers: {
        'local.query': (e: any) => {
          if (e.sql === 'SELECT * FROM $ids') return [e.vars.ids.map((id: RecordId) => pendingRow(Number(String(id.id).slice(1))))];
          return [];
        },
        'remote.query': (e: any) => {
          pushed.push(e.sql);
          return e.sql.split(';\n').map(() => ok());
        },
      },
    });
    expect(pushed).toEqual([
      `LET $ok0 = { CREATE ONLY $id0 SET a = $d0_a; true };\nLET $ok1 = { IF !$ok0 { THROW "${BATCH_SKIPPED}" }; CREATE ONLY $id1 SET a = $d1_a; true };\nRETURN [$ok0, $ok1]`,
      'LET $ok0 = { CREATE ONLY $id0 SET a = $d0_a; true };\nRETURN [$ok0]',
    ]);
    expect(out.state.outbox.every((i) => i.status === 'acked' && i.ackedAt === 500)).toBe(true);
    expect(out.log.filter((e) => e.kind === 'local.query' && (e as any).sql === 'DELETE $mid')).toHaveLength(3);
    expect(out.emitted.filter((e) => e.type === 'mutation:settled')).toHaveLength(3);
    expect(out.timers.get('ack-prune')).toEqual({ ms: 30_000, event: { type: 'AckPrune' } });
    expect(out.dispatched.filter((d) => d.type === 'SyncOutcome')).toEqual([{ type: 'SyncOutcome', ok: true, error: undefined }, { type: 'SyncOutcome', ok: true, error: undefined }]);
  });

  it('a rejected statement rolls back only that row; the rows the server skipped after it go out again at once', async () => {
    const pushed: string[][] = [];
    const out = await runPure(drain(env), {
      state: stateWith([1, 2, 3]),
      handlers: {
        'local.query': (e: any) =>
          e.sql === 'SELECT * FROM $ids' ? [e.vars.ids.map((id: RecordId) => pendingRow(Number(String(id.id).slice(1))))] : [],
        'remote.query': (e: any) => {
          pushed.push(pushedRows(e.vars));
          return pushed.length === 1 ? [err('permission denied'), skipped()] : e.sql.split(';\n').map(() => ok());
        },
        'local.execute': () => undefined,
        'ssp.ingest': () => undefined,
      },
    });
    expect(pushed).toEqual([['1', '2'], ['2', '3']]);
    expect(out.state.outbox.map((i) => [i.id, i.status, i.attempts])).toEqual([
      ['_00_pending_mutations:m2', 'acked', 0],
      ['_00_pending_mutations:m3', 'acked', 0],
    ]);
    expect(out.state.failedCount).toBe(1);
    expect(out.emitted.filter((e) => e.type === 'mutation:rolled-back')).toEqual([
      expect.objectContaining({ mutationId: '_00_pending_mutations:m1', error: 'permission denied' }),
    ]);
    expect(out.timers.has('outbox')).toBe(false);
    expect(out.dispatched.filter((d) => d.type === 'SyncOutcome').every((d: any) => d.ok)).toBe(true);
  });

  it('an edit of a long text the server holds another version of goes out again whole, at once, and nothing is rolled back', async () => {
    const text = 'some "scene" '.repeat(2000);
    const row = (n: number) => pendingRow(n, 'update', { data: { text: `${text}${n}` }, beforeRecord: { id: `thing:${n}`, text, _00_rv: 7 } });
    const pushed: Array<Record<string, any>> = [];
    const out = await runPure(drain(env), {
      state: stateWith([1, 2]),
      handlers: {
        'local.query': (e: any) => (e.sql === 'SELECT * FROM $ids' ? [e.vars.ids.map((id: RecordId) => row(Number(String(id.id).slice(1))))] : []),
        'remote.query': (e: any) => {
          pushed.push(e.vars);
          return pushed.length === 1 ? [err(`An error occurred: ${SPLICE_BASE}`), skipped()] : [ok(), ok(), ok([{ ok: true, vb: 7, va: 8, ex: true }, { ok: true, vb: 7, va: 8, ex: true }])];
        },
      },
    });
    expect(pushed).toHaveLength(2);
    expect(pushed[0].data0).toEqual({});
    // The refused one whole, the other as before.
    expect(pushed[1].data0).toEqual({ text: `${text}1` });
    expect(pushed[1].data1).toEqual({});
    expect(pushed[1].s1_text.text).toBe('2');
    expect(out.state.outbox.every((i) => i.status === 'acked')).toBe(true);
    expect(out.state.failedCount).toBe(0);
    expect(out.timers.has('outbox')).toBe(false);
  });

  it.each([
    ['of the row', false],
    ['of the whole request', true],
  ])('a splice refused for any other reason (%s) goes out whole; only the whole write can be rejected', async (_what, thrown) => {
    const text = 'some "scene" '.repeat(2000);
    const row = pendingRow(1, 'update', { data: { text: `${text}!` }, beforeRecord: { id: 'thing:1', text, _00_rv: 7 } });
    const run = async (wholeToo: boolean) => {
      const pushed: Array<Record<string, any>> = [];
      const refuse = (message: string) => {
        if (thrown) throw new Error(message);
        return [err(message)];
      };
      const out = await runPure(drain(env), {
        state: stateWith([1]),
        handlers: {
          'local.query': (e: any) => (e.sql === 'SELECT * FROM $ids' ? [[row]] : []),
          'remote.query': (e: any) => {
            pushed.push(e.vars);
            if (pushed.length === 1) return refuse('Incorrect arguments for function string::concat(). Output must not exceed 1048576 bytes.');
            return wholeToo ? refuse('permission denied') : [ok(), ok([{ ok: true, vb: 7, va: 8, ex: true }])];
          },
        },
      });
      expect(pushed.map((vars) => Object.keys(vars.data0))).toEqual([[], ['text']]);
      return out;
    };
    expect((await run(false)).state.outbox.map((i) => i.status)).toEqual(['acked']);
    const refused = await run(true);
    expect(refused.state.outbox).toEqual([]);
    expect(refused.state.failedCount).toBe(1);
  });

  it('a CRDT edit-log CREATE that finds its row already there is acked, any other duplicate rolls back', async () => {
    const logEnv = defaultEnv({ tables: [{ name: 'thing', columns: {} }, { name: 'doc__crdt_log', columns: {} }] } as any, { outboxBatchSize: 2 });
    const logRow = pendingRow(1, 'create', { tableName: 'doc__crdt_log', recordId: 'doc__crdt_log:1' });
    let calls = 0;
    const out = await runPure(drain(logEnv), {
      state: stateWith([1, 2]),
      handlers: {
        'local.query': (e: any) =>
          e.sql === 'SELECT * FROM $ids' ? [[logRow, pendingRow(2)].filter((r) => e.vars.ids.some((id: RecordId) => r.id.endsWith(String(id.id))))] : [],
        // The duplicate log row still stops the chain on the server: row 2 goes again on its own.
        'remote.query': () =>
          ++calls === 1 ? [err('Database record `doc__crdt_log:1` already exists'), skipped()] : [err('Database record `thing:2` already exists')],
      },
    });
    expect(calls).toBe(2);
    expect(out.state.outbox.find((i) => i.id === '_00_pending_mutations:m1')?.status).toBe('acked');
    expect(out.state.outbox.some((i) => i.id === '_00_pending_mutations:m2')).toBe(false);
  });

  it('transport failures keep the tail queued behind a backoff timer (thrown, or a network ERR mid-batch, or a short result list)', async () => {
    const thrown = await runPure(drain(env), {
      state: stateWith([1, 2]),
      handlers: {
        'local.query': () => [[pendingRow(1), pendingRow(2)]],
        'remote.query': () => {
          throw new Error('socket closed');
        },
      },
    });
    expect(thrown.state.outbox.map((i) => i.status)).toEqual(['pending', 'pending']);
    expect(thrown.state.outbox[0].attempts).toBe(1);
    // No answer: the server may have committed any of them.
    expect(thrown.state.outbox.map((i) => i.inDoubt)).toEqual([true, true]);
    expect(thrown.timers.get('outbox')).toEqual({ ms: 500, event: { type: 'Drain' } });
    expect(thrown.dispatched).toEqual([{ type: 'SyncOutcome', ok: false, error: new Error('socket closed') }]);
    const mid = await runPure(drain(env), {
      state: stateWith([1, 2]),
      handlers: { 'local.query': () => [[pendingRow(1), pendingRow(2)]], 'remote.query': () => [ok(), err('connection reset')] },
    });
    expect(mid.state.outbox.map((i) => [i.status, i.attempts])).toEqual([['acked', 0], ['pending', 1]]);
    // A failed statement did not commit, so its row is not in doubt.
    expect(mid.state.outbox[1].inDoubt).toBeUndefined();
    expect(mid.timers.get('outbox')!.ms).toBe(500);
    const short = await runPure(drain(env), {
      state: stateWith([1, 2]),
      handlers: { 'local.query': () => [[pendingRow(1), pendingRow(2)]], 'remote.query': () => [ok()] },
    });
    expect(short.state.outbox.map((i) => [i.status, i.inDoubt])).toEqual([['acked', undefined], ['pending', true]]);
    const undefinedRows = await runPure(drain(env), { state: stateWith([1]), handlers: { 'local.query': () => undefined } });
    expect(undefinedRows.state.outbox).toEqual([]);
    const notArray = await runPure(drain(env), {
      state: stateWith([1]),
      handlers: { 'local.query': () => [[pendingRow(1)]], 'remote.query': () => 'nope' },
    });
    expect(notArray.timers.has('outbox')).toBe(true);
  });

  it('a push whose answer was lost goes out again with CREATEs that accept their own earlier commit', async () => {
    const pushed: string[] = [];
    const rowsOf = (e: any) => [e.vars.ids.map((id: RecordId) => pendingRow(Number(String(id.id).slice(1))))];
    const out = await runPure(drain(env), {
      state: stateWith([1, 2]),
      handlers: {
        'local.query': (e: any) => (e.sql === 'SELECT * FROM $ids' ? rowsOf(e) : []),
        'remote.query': (e: any) => {
          pushed.push(e.sql);
          // The server ran the batch; the answer never came back.
          if (pushed.length === 1) throw new Error('Remote request timed out after 15000ms');
          return [ok(), ok()];
        },
      },
    });
    expect(out.timers.get('outbox')).toEqual({ ms: 500, event: { type: 'Drain' } });
    const again = await runPure(drain(env), {
      state: out.state,
      handlers: {
        'local.query': (e: any) => (e.sql === 'SELECT * FROM $ids' ? rowsOf(e) : []),
        'remote.query': (e: any) => (pushed.push(e.sql), [ok(), ok()]),
      },
    });
    const tolerant = (i: number) =>
      `LET $was${i} = (SELECT * FROM ONLY $id${i}); IF ($was${i} = NONE) OR ($was${i}.a != $d${i}_a) { CREATE ONLY $id${i} SET a = $d${i}_a }`;
    expect(pushed[0]).not.toContain('$was');
    expect(pushed[1]).toBe(
      `LET $ok0 = { ${tolerant(0)}; true };\nLET $ok1 = { IF !$ok0 { THROW "${BATCH_SKIPPED}" }; ${tolerant(1)}; true };\nRETURN [$ok0, $ok1]`
    );
    expect(again.emitted.filter((e) => e.type === 'mutation:rolled-back')).toEqual([]);
    expect(again.state.outbox.map((i) => i.status)).toEqual(['acked', 'acked']);
  });

  it('a request rejected as a whole with an application error rolls back the head and continues', async () => {
    let calls = 0;
    const out = await runPure(drain(env), {
      state: stateWith([1, 2]),
      handlers: {
        'local.query': (e: any) => (e.sql === 'SELECT * FROM $ids' ? [e.vars.ids.map((id: RecordId) => pendingRow(Number(String(id.id).slice(1))))] : []),
        'remote.query': () => {
          calls++;
          if (calls === 1) throw 'Parse error at line 1';
          return [ok()];
        },
        'local.execute': () => undefined,
        'ssp.ingest': () => undefined,
      },
    });
    expect(calls).toBe(2);
    expect(out.state.failedCount).toBe(1);
    expect(out.state.outbox.map((i) => [i.id, i.status])).toEqual([['_00_pending_mutations:m2', 'acked']]);
    const asError = await runPure(drain(env), {
      state: stateWith([1]),
      handlers: {
        'local.query': () => [[pendingRow(1)]],
        'remote.query': () => {
          throw new Error('Parse error at line 1');
        },
        'local.execute': (e: any) => {
          if (e.vars.failed) expect(e.vars.failed.error.message).toBe('Parse error at line 1');
        },
        'ssp.ingest': () => undefined,
      },
    });
    expect(asError.state.failedCount).toBe(1);
  });

  it('skips pending rows the store no longer has, does nothing as a follower or when empty, tolerates a failed row delete', async () => {
    const gone = await runPure(drain(env), { state: stateWith([1]), handlers: { 'local.query': () => [[]] } });
    expect(gone.state.outbox).toEqual([]);
    expect(gone.log.filter((e) => e.kind === 'remote.query')).toHaveLength(0);
    const follower = await runPure(drain(env), { state: { ...stateWith([1]), tabRole: 'follower' } });
    expect(follower.log.filter((e) => e.kind === 'local.query')).toHaveLength(0);
    const empty = await runPure(drain(env), { state: buildState() });
    expect(empty.log.filter((e) => e.kind === 'local.query')).toHaveLength(0);
    const delFail = await runPure(drain(env), {
      state: stateWith([1]),
      handlers: {
        'local.query': (e: any) => {
          if (e.sql === 'DELETE $mid') throw new Error('locked');
          return [[pendingRow(1)]];
        },
        'remote.query': () => [ok()],
      },
    });
    expect(delFail.state.outbox[0].status).toBe('acked');
    expect(delFail.emitted).toContainEqual(expect.objectContaining({ level: 'error' }));
  });
});

describe('drain: an acked UPDATE settles the version the client holds', () => {
  const thing1 = new RecordId('thing', '1');
  const update = (n: number, base: number) =>
    pendingRow(n, 'update', { recordId: 'thing:1', data: { a: n }, beforeRecord: { id: 'thing:1', a: 0, _00_rv: base } });
  const updateItem = (n: number, inDoubt?: boolean) =>
    buildOutboxItem({ id: `_00_pending_mutations:m${n}`, recordId: 'thing:1', type: 'update', ...(inDoubt ? { inDoubt } : {}) });

  /**
   * Outbox UPDATEs of `thing:1` (`rows`), the local row at `local` (its
   * `_00_rv`, also the held version), and the server answering the batch with
   * one ledger probe per row.
   */
  async function pushProbed(
    rows: PendingMutationRow[],
    local: number,
    probes: Array<Record<string, unknown>>,
    opts: {
      role?: ClientState['tabRole'];
      extra?: Parameters<typeof buildState>[1];
      inDoubt?: boolean;
      state?: ClientState;
      /** The stored row instead of one at `local`; null: not stored. */
      localRow?: Record<string, unknown> | null;
    } = {}
  ) {
    let localRv = local;
    const merged: number[] = [];
    const reads: number[] = [];
    const out = await runPure(drain(env), {
      state: opts.state ?? {
        ...buildState(
          [buildEntry({ def: { hash: 'q', tableName: 'thing' } })],
          R.outboxReplace(rows.map((r) => updateItem(Number(r.id.slice(r.id.indexOf(':m') + 2)), opts.inDoubt))),
          R.setVersions([['thing:1', local]]),
          ...(opts.extra ? [opts.extra] : [])
        ),
        tabRole: opts.role ?? 'solo',
      },
      handlers: {
        'local.query': (e: any) => {
          if (e.sql === 'SELECT * FROM $ids') return [rows];
          if (e.sql === 'SELECT * FROM ONLY $id') {
            expect(e.vars.id).toEqual(thing1);
            reads.push(localRv);
            if (opts.localRow !== undefined) return opts.localRow === null ? [] : [opts.localRow];
            return [{ id: thing1, a: 1, _00_rv: localRv }];
          }
          return [];
        },
        'local.execute': (e: any) => {
          expect(e.query.sql).toBe('BEGIN TRANSACTION;\nUPDATE ONLY $id MERGE $patch;\nCOMMIT TRANSACTION;');
          expect(e.vars.id).toEqual(thing1);
          localRv = e.vars.patch._00_rv;
          merged.push(localRv);
        },
        'remote.query': () => [...rows.map(() => ok()), ok(probes.map((p) => ({ ok: true, ...p })))],
      },
    });
    expect(out.state.outbox.every((i) => i.status === 'acked')).toBe(true);
    const fetched = out.dispatched.filter((d) => d.type === 'FetchRows').length;
    return { out, localRv, merged, reads, fetched };
  }

  it('an UPDATE the server built on the same version keeps the guess', async () => {
    const { out, localRv, merged, fetched } = await pushProbed([update(1, 1)], 2, [{ vb: 1, va: 2 }]);
    expect(out.state.versions.get('thing:1')).toBe(2);
    expect(localRv).toBe(2);
    expect(merged).toEqual([]);
    expect(fetched).toBe(0);
  });

  it("a newer body landed under the write before its answer came: it is fetched again, the write is not on top of it on the server", async () => {
    // Written as 2, then another client wrote 3. That body came first and took
    // the write, still queued here, on top.
    const named = (version: number) => (s: any) => ({
      ...s,
      queries: new Map([...s.queries].map(([hash, e]: any) => [hash, { ...e, remoteArray: [['thing:1', version]] }])),
    });
    const { out, localRv, fetched } = await pushProbed([update(1, 1)], 3, [{ vb: 1, va: 2 }], { extra: named(3) });
    expect(out.state.versions.get('thing:1')).toBe(2);
    expect(localRv).toBe(2);
    expect(fetched).toBe(1);
    // Nothing known of the row before the write: the body is no server version.
    const unknown = await pushProbed([update(1, undefined as any)], 3, [{ vb: 1, va: 2 }], { extra: named(3) });
    expect(unknown.out.state.versions.has('thing:1')).toBe(false);
    expect(unknown.fetched).toBe(1);
  });

  it('an UPDATE that changed nothing on the server lowers the guess', async () => {
    // SurrealDB wrote nothing, so the ledger stayed at 1: holding 2 would hide
    // the next client's write (version 2) for good.
    const { out, localRv, fetched } = await pushProbed([update(1, 1)], 2, [{ vb: 1, va: 1 }], { role: 'leader' });
    expect(out.state.versions.get('thing:1')).toBe(1);
    expect(localRv).toBe(1);
    expect(fetched).toBe(0);
    // Followers took the same guess from the write's ingest.
    expect(out.emitted).toContainEqual({ type: 'tabs:broadcast', message: { type: 'version-settled', recordId: 'thing:1', version: 1 } });
  });

  it("a debounced write's inflated local version comes down to the server's", async () => {
    // Five merged keystrokes bumped the local row five times; the server saw one UPDATE.
    const { out, localRv } = await pushProbed([update(1, 1)], 6, [{ vb: 1, va: 2 }]);
    expect(out.state.versions.get('thing:1')).toBe(2);
    expect(localRv).toBe(2);
  });

  it("an UPDATE built on an older version than the server's drops the row for a fetch", async () => {
    // Another client's write (version 2) landed first: the local body lacks it
    // whatever version the server ends at.
    const { out, localRv, fetched } = await pushProbed([update(1, 1)], 2, [{ vb: 2, va: 2 }], { role: 'leader' });
    expect(out.state.versions.has('thing:1')).toBe(false);
    expect(localRv).toBe(0);
    expect(fetched).toBe(1);
    expect(out.emitted).toContainEqual({ type: 'tabs:broadcast', message: { type: 'version-settled', recordId: 'thing:1', version: null } });
  });

  it('tells whether another write came before an acked UPDATE, also the followers', async () => {
    const said = async (...args: Parameters<typeof pushProbed>) => {
      const { out } = await pushProbed(...args);
      const settled = out.emitted.filter((e) => e.type === 'mutation:settled').map((e: any) => e.uncontested ?? false);
      const relayed = out.emitted.map((e: any) => e.message).filter((m) => m?.type === 'mutation-settled').map((m) => m.uncontested ?? false);
      expect(relayed).toEqual(settled);
      return settled;
    };
    expect(await said([update(1, 1)], 2, [{ vb: 1, va: 2 }])).toEqual([true]);
    expect(await said([update(1, 1)], 2, [{ vb: 2, va: 3 }])).toEqual([false]);
    // The second is built on what the first left, not on the guess it was made with.
    expect(await said([update(1, 1), update(2, 2)], 3, [{ vb: 1, va: 1 }, { vb: 1, va: 2 }])).toEqual([true, true]);
    expect(await said([update(1, 1), update(2, 2)], 3, [{ vb: 1, va: 2 }, { vb: 3, va: 4 }])).toEqual([true, false]);
    // Not known: no version of the row then, no versions in the answer, the row
    // gone, or an earlier attempt that may have counted.
    expect(await said([update(1, undefined as any)], 2, [{ vb: 1, va: 2 }])).toEqual([false]);
    expect(await said([update(1, 1)], 2, [{}])).toEqual([false]);
    expect(await said([update(1, 1)], 2, [{ ex: false }])).toEqual([false]);
    expect(await said([update(1, 1)], 2, [{ vb: 1, va: 2 }], { inDoubt: true })).toEqual([false]);
  });

  it('an update of a row another client deleted drops the guess', async () => {
    // The UPDATE found no row and changed nothing; a later re-creation of the
    // id may reach the guessed version 3 with a body this client never saw.
    const { out, localRv, merged, fetched } = await pushProbed([update(1, 2)], 3, [{ ex: false }], { role: 'leader' });
    expect(out.state.versions.has('thing:1')).toBe(false);
    expect(localRv).toBe(0);
    expect(merged).toEqual([0]);
    // No membership names a missing row: nothing to fetch yet.
    expect(fetched).toBe(0);
    expect(out.emitted).toContainEqual({ type: 'tabs:broadcast', message: { type: 'version-settled', recordId: 'thing:1', version: null } });
    // A row that is there with versions reads as before.
    const there = await pushProbed([update(1, 1)], 2, [{ vb: 1, va: 1, ex: true }]);
    expect(there.out.state.versions.get('thing:1')).toBe(1);
    expect(there.localRv).toBe(1);
  });

  it('reads a row the client does not store, or stores without a version, as no version to correct', async () => {
    // Not stored: nothing to reset, the held version still goes.
    const gone = await pushProbed([update(1, 2)], 3, [{ ex: false }], { localRow: null });
    expect(gone.out.state.versions.has('thing:1')).toBe(false);
    expect(gone.merged).toEqual([]);
    // Stored without `_00_rv`: read as 0, nothing above the server's to lower.
    const bare = await pushProbed([update(1, 1)], 2, [{ vb: 1, va: 1, ex: true }], { localRow: { id: thing1, a: 1 } });
    expect(bare.out.state.versions.get('thing:1')).toBe(1);
    expect(bare.merged).toEqual([]);
  });

  it('an UPDATE whose stored row records no base leaves the guess as it is', async () => {
    const noBase = pendingRow(1, 'update', { recordId: 'thing:1', data: { a: 1 }, beforeRecord: { id: 'thing:1', a: 0 } });
    const { out, merged, fetched } = await pushProbed([noBase], 2, [{ vb: 5, va: 6, ex: true }]);
    expect(out.state.versions.get('thing:1')).toBe(2);
    expect(merged).toEqual([]);
    expect(fetched).toBe(0);
  });

  it('the next update is judged against what the last one left, across drains', async () => {
    // m1 changed nothing (the server stayed at 1) while a debounced patch of
    // the row was built on m1's guess (2). Another client then took the server
    // to 2; the patch flushes in a later drain and must not take that 2 for
    // its own base.
    const debounced = R.mergePendingWrite({ key: 'thing:1', table: 'thing', recordId: 'thing:1', data: { a: 9 }, before: { id: 'thing:1', _00_rv: 2 }, firstAt: 0, mirrorId: null });
    const first = await pushProbed([update(1, 1)], 3, [{ vb: 1, va: 1, ex: true }], { extra: debounced });
    expect(first.out.state.updateBases.get('thing:1')).toBe(1);
    expect(first.out.state.versions.get('thing:1')).toBe(3);
    expect(first.localRv).toBe(3);
    // The flush queues the patch's row; the next drain pushes it.
    const flushed = R.compose(R.clearPendingWrite('thing:1'), R.outboxPush(updateItem(2)))(first.out.state);
    const second = await pushProbed([update(2, 2)], 3, [{ vb: 2, va: 3, ex: true }], { state: flushed });
    expect(second.out.state.versions.has('thing:1')).toBe(false);
    expect(second.out.state.updateBases.size).toBe(0);
    expect(second.localRv).toBe(0);
    expect(second.fetched).toBe(1);
  });

  it('an in-doubt update has no trusted base', async () => {
    // An earlier attempt may have committed, or the row was loaded at boot
    // with a guess whose base is gone: even a matching base proves nothing.
    const { out, localRv, fetched } = await pushProbed([update(1, 1)], 2, [{ vb: 1, va: 2, ex: true }], { inDoubt: true });
    expect(out.state.versions.has('thing:1')).toBe(false);
    expect(localRv).toBe(0);
    expect(fetched).toBe(1);
  });

  it('an in-doubt update the server skipped as already applied drops the guess and fetches', async () => {
    // With acks the server found this row among its client's applied ids and
    // answered no versions: the local guess cannot be checked.
    const { out, localRv, fetched } = await pushProbed([update(1, 1)], 2, [{ applied: true }], { inDoubt: true });
    expect(out.state.versions.has('thing:1')).toBe(false);
    expect(localRv).toBe(0);
    expect(fetched).toBe(1);
  });

  it('an acked write without a probe: a CREATE or DELETE forgets the base, an UPDATE with writes still pending leaves none trusted', async () => {
    const based = R.setUpdateBase('thing:1', 5);
    const ack = (type: PendingMutationRow['mutationType'], extra: Parameters<typeof buildState>[1]) =>
      runPure(drain(env), {
        state: buildState([], R.outboxReplace([buildOutboxItem({ id: '_00_pending_mutations:m1', recordId: 'thing:1', type })]), based, extra),
        handlers: {
          'local.query': (e: any) => (e.sql === 'SELECT * FROM $ids' ? [[pendingRow(1, type, { recordId: 'thing:1' })]] : []),
          // No RETURN statement in the answer: no probe.
          'remote.query': () => [ok()],
        },
      });
    const debounced = R.mergePendingWrite({ key: 'thing:1', table: 'thing', recordId: 'thing:1', data: { a: 9 }, before: null, firstAt: 0, mirrorId: null });
    expect((await ack('create', debounced)).state.updateBases.size).toBe(0);
    expect((await ack('delete', debounced)).state.updateBases.size).toBe(0);
    expect((await ack('update', debounced)).state.updateBases.get('thing:1')).toBe(NO_BASE);
    expect((await ack('update', R.compose())).state.updateBases.size).toBe(0);
  });

  it('a probe without ledger versions changes nothing', async () => {
    const { out, localRv, reads, fetched } = await pushProbed([update(1, 1)], 2, [{}]);
    expect(out.state.versions.get('thing:1')).toBe(2);
    expect(localRv).toBe(2);
    expect(reads).toEqual([]);
    expect(fetched).toBe(0);
    expect(out.emitted.some((e) => e.type === 'tabs:broadcast' && (e.message as any).type === 'version-settled')).toBe(false);
  });

  it("a second UPDATE of the row in the same drain is checked against the first one's result; a pending write keeps the guess", async () => {
    // m1 changed nothing (ledger stays 1) while m2 was still queued; m2 was
    // built on the local guess 2 but the server ran it on 1, where m1 left it.
    const { out, localRv, merged, fetched } = await pushProbed([update(1, 1), update(2, 2)], 3, [
      { vb: 1, va: 1 },
      { vb: 1, va: 2 },
    ]);
    expect(merged).toEqual([2]);
    expect(localRv).toBe(2);
    expect(out.state.versions.get('thing:1')).toBe(2);
    expect(fetched).toBe(0);
    // A debounced patch of the row still to flush: the guess stays.
    const debounced = R.mergePendingWrite({ key: 'thing:1', table: 'thing', recordId: 'thing:1', data: { a: 9 }, before: null, firstAt: 0, mirrorId: null });
    const held = await pushProbed([update(1, 1)], 2, [{ vb: 1, va: 1 }], { extra: debounced });
    expect(held.out.state.versions.get('thing:1')).toBe(2);
    expect(held.localRv).toBe(2);
  });

  it("a failed local version write is logged, the push still stands", async () => {
    const out = await runPure(drain(env), {
      state: buildState([], R.outboxReplace([updateItem(1)]), R.setVersions([['thing:1', 2]])),
      handlers: {
        'local.query': (e: any) => (e.sql === 'SELECT * FROM $ids' ? [[update(1, 1)]] : e.sql === 'SELECT * FROM ONLY $id' ? [{ id: thing1, _00_rv: 2 }] : []),
        'local.execute': () => {
          throw new Error('locked');
        },
        'remote.query': () => [ok(), ok([{ ok: true, vb: 1, va: 1 }])],
      },
    });
    expect(out.state.outbox[0].status).toBe('acked');
    expect(out.state.versions.get('thing:1')).toBe(1);
    expect(out.emitted).toContainEqual(expect.objectContaining({ type: 'log', level: 'warn', message: "could not correct a row's version after a push" }));
  });
});

describe('rollback', () => {
  it('create: tray move first, local delete, circuit DELETE, version dropped, owner relay when leading', async () => {
    const order: string[] = [];
    const state = { ...stateWith([1]), tabRole: 'leader' as const, tabId: 'tab-a' };
    const row = pendingRow(1, 'create', { id: '_00_pending_mutations:1700000000000_0001_tabz' });
    const out = await runPure(rollback(env, row, { message: 'denied', kind: 'application' }), {
      state: R.setVersions([['thing:1', 1]])(state),
      handlers: {
        'local.execute': (e: any) => void order.push(e.query.sql.includes('_00_failed') || e.query.sql.includes('CREATE ONLY $fid') ? 'tray' : 'revert'),
        'ssp.ingest': (e: any) => void order.push(`circuit:${e.records[0].op}`),
      },
    });
    expect(order).toEqual(['tray', 'revert', 'circuit:DELETE']);
    expect(out.state.versions.has('thing:1')).toBe(false);
    // Another client may hold the id: with the version gone, the fetcher pulls its row.
    expect(out.dispatched).toEqual([{ type: 'FetchRows' }]);
    expect(out.state.failedCount).toBe(1);
    expect(out.state.dirty.has('q')).toBe(true);
    expect(out.emitted).toContainEqual({ type: 'tabs:sendTo', tabId: 'tabz', message: expect.objectContaining({ type: 'mutation-rolled-back' }) });
    expect(out.emitted).toContainEqual({ type: 'tabs:broadcast', message: { type: 'ingest', records: [expect.objectContaining({ op: 'DELETE' })] } });
    expect(out.emitted).toContainEqual({ type: 'tray:changed', count: 1 });
    expect(out.emitted).toContainEqual({ type: 'tabs:broadcast', message: { type: 'failed-mutations-changed', count: 1 } });
  });
  it('update / delete restore beforeRecord and its version; legacy rows read the server row (or end partial)', async () => {
    const upd = await runPure(rollback(env, pendingRow(1, 'update'), { message: 'x', kind: 'application' }), {
      state: stateWith([1]),
      handlers: { 'local.execute': () => undefined, 'ssp.ingest': (e: any) => expect(e.records[0].op).toBe('UPDATE') },
    });
    expect(upd.state.versions.get('thing:1')).toBe(7);
    expect(upd.dispatched).toEqual([{ type: 'FetchRows' }]);
    const del = await runPure(rollback(env, pendingRow(1, 'delete'), { message: 'x', kind: 'application' }), {
      state: stateWith([1]),
      handlers: { 'local.execute': () => undefined, 'ssp.ingest': (e: any) => expect(e.records[0].op).toBe('CREATE') },
    });
    expect(del.state.versions.get('thing:1')).toBe(7);
    const legacy = await runPure(rollback(env, pendingRow(1, 'update', { beforeRecord: undefined }), { message: 'x', kind: 'application' }), {
      state: stateWith([1]),
      handlers: {
        'remote.query': () => [ok({ id: new RecordId('thing', '1'), a: 9, _00_rv: 2 })],
        'local.execute': (e: any) => {
          if (e.query.sql.includes('CREATE ONLY $fid')) expect(e.vars.failed.revert).toBe('full');
        },
        'ssp.ingest': () => undefined,
      },
    });
    expect(legacy.state.versions.get('thing:1')).toBe(2);
    const partial = await runPure(rollback(env, pendingRow(1, 'update', { beforeRecord: undefined }), { message: 'x', kind: 'application' }), {
      state: stateWith([1]),
      handlers: {
        'remote.query': () => {
          throw new Error('offline');
        },
        'local.execute': (e: any) => expect(e.vars.failed.revert).toBe('partial'),
        'ssp.ingest': () => undefined,
      },
    });
    expect(partial.log.filter((e) => e.kind === 'local.execute')).toHaveLength(1);
    const errRow = await runPure(rollback(env, pendingRow(1, 'update', { beforeRecord: undefined }), { message: 'x', kind: 'application' }), {
      state: stateWith([1]),
      handlers: { 'remote.query': () => [err('nope')], 'local.execute': () => undefined, 'ssp.ingest': () => undefined },
    });
    expect(errRow.state.failedCount).toBe(1);
  });
  it('every local step is best-effort: tray move, revert and circuit failures are logged', async () => {
    const out = await runPure(rollback(env, pendingRow(1, 'update'), { message: 'x', kind: 'unreplayable' }), {
      state: stateWith([1]),
      handlers: {
        'local.execute': () => {
          throw new Error('disk');
        },
        'ssp.ingest': () => {
          throw new Error('wasm');
        },
      },
    });
    expect(out.emitted.filter((e) => e.type === 'log')).toHaveLength(3);
    expect(out.state.outbox).toEqual([]);
  });
});

describe('drain: client acks', () => {
  const ackId = '_00_pending_mutations:1700000000000_0001_ca';
  const signedIn = () =>
    buildState([], R.outboxReplace([buildOutboxItem({ id: ackId, recordId: 'thing:1', type: 'create' })]), (s) => ({ ...s, userId: 'user:u1' }));
  const handlers = (remote: (e: any) => unknown) => ({
    'local.query': (e: any) => (e.sql === 'SELECT * FROM $ids' ? [[pendingRow(1, 'create', { id: ackId, recordId: 'thing:1' })]] : []),
    'remote.query': remote,
  });

  it.each([
    ['a missing table', "The table '_00_client' does not exist"],
    ['a dropped ack', `An error occurred: ${ACK_REFUSED}`],
  ])('a server without _00_client (%s) gets the push again without acks: no rollback, no loop', async (_case, refusal) => {
    const pushed: string[] = [];
    const out = await runPure(drain(env), {
      state: signedIn(),
      handlers: handlers((e: any) => {
        pushed.push(e.sql);
        return e.sql.includes('_00_client') ? [err(refusal), ok([null])] : [ok(), ok([true])];
      }),
    });
    expect(pushed).toHaveLength(2);
    expect(pushed[0]).toContain("UPSERT type::record('_00_client'");
    expect(pushed[1]).not.toContain('_00_client');
    expect(out.state.clientAcksUnsupported).toBe(true);
    expect(out.state.failedCount).toBe(0);
    expect(out.state.outbox[0].status).toBe('acked');
    expect(out.emitted).toContainEqual(
      expect.objectContaining({ type: 'log', level: 'warn', message: 'the server has no _00_client; pushing without acks (migrate the server schema)' })
    );
    // Not signed in: no acks at all.
    const anon = await runPure(drain(env), {
      state: buildState([], R.outboxReplace([buildOutboxItem({ id: ackId, recordId: 'thing:1', type: 'create' })])),
      handlers: handlers((e: any) => (pushed.push(e.sql), [ok(), ok([true])])),
    });
    expect(pushed[2]).not.toContain('_00_client');
    expect(anon.state.clientAcksUnsupported).toBe(false);
  });

  it('a whole request refused over _00_client goes out again without acks', async () => {
    const pushed: string[] = [];
    const out = await runPure(drain(env), {
      state: signedIn(),
      handlers: handlers((e: any) => {
        pushed.push(e.sql);
        if (e.sql.includes('_00_client')) throw new Error("Parse error: the table '_00_client' does not exist");
        return [ok(), ok([true])];
      }),
    });
    expect(pushed).toHaveLength(2);
    expect(pushed[1]).not.toContain('_00_client');
    expect(out.state.clientAcksUnsupported).toBe(true);
    expect(out.state.failedCount).toBe(0);
    expect(out.state.outbox[0].status).toBe('acked');
    // Once off, an error naming `_00_client` is an ordinary rejection.
    const off = await runPure(drain(env), {
      state: { ...signedIn(), clientAcksUnsupported: true },
      handlers: { ...handlers(() => [err("The table '_00_client' does not exist")]), 'local.execute': () => undefined, 'ssp.ingest': () => undefined },
    });
    expect(off.state.failedCount).toBe(1);
  });
});

describe('loadOutbox (reload)', () => {
  it("a leader reloading a follower's rows keeps its own in-doubt flags; rows it never saw were never sent", async () => {
    const stored = [pendingRow(1, 'update'), pendingRow(2, 'update'), pendingRow(3, 'update')];
    const held = buildState(
      [],
      R.outboxReplace([
        buildOutboxItem({ id: '_00_pending_mutations:m1', recordId: 'thing:1', type: 'update', inDoubt: true }),
        buildOutboxItem({ id: '_00_pending_mutations:m2', recordId: 'thing:2', type: 'update' }),
      ])
    );
    const handlers = { 'local.query': (e: any) => (e.sql.startsWith('SELECT * FROM _00_pending_mutations') ? [stored] : []) };
    const reloaded = await runPure(loadOutbox(env, { reload: true }), { state: { ...held, tabRole: 'leader' }, handlers });
    expect(reloaded.state.outbox.map((i) => [i.id, i.inDoubt])).toEqual([
      ['_00_pending_mutations:m1', true],
      ['_00_pending_mutations:m2', undefined],
      ['_00_pending_mutations:m3', undefined],
    ]);
    // Boot, a bucket switch or a takeover: another session may have sent any of them.
    const loaded = await runPure(loadOutbox(env), { state: held, handlers });
    expect(loaded.state.outbox.map((i) => i.inDoubt)).toEqual([true, true, true]);
  });
});

describe('loadOutbox / refreshFailedCount', () => {
  it('mirrors pending rows, sends unreplayable ones to the tray, refreshes the count, starts a drain', async () => {
    const out = await runPure(loadOutbox(env), {
      state: buildState(),
      handlers: {
        'local.query': (e: any) => {
          if (e.sql.startsWith('SELECT * FROM _00_pending_mutations'))
            return [[pendingRow(1), { id: '_00_pending_mutations:bad', mutationType: 'create', recordId: 'thing:9' }, { tableName: 'thing' }, { mutationType: 'delete' }, 'junk']];
          if (e.sql.startsWith('SELECT count()')) return [[{ count: 4 }]];
          return [];
        },
        'local.execute': () => undefined,
        'ssp.ingest': () => undefined,
      },
    });
    expect(out.state.outbox.map((i) => i.id)).toEqual(['_00_pending_mutations:m1']);
    expect(out.emitted).toContainEqual(expect.objectContaining({ type: 'mutation:rolled-back', mutationId: '_00_pending_mutations:bad' }));
    expect(out.emitted).toContainEqual(expect.objectContaining({ type: 'mutation:rolled-back', mutationId: '' }));
    expect(out.state.failedCount).toBe(4);
    // Each unreplayable row's rollback asks for a fetch, then the drain starts.
    expect(out.dispatched).toEqual([{ type: 'FetchRows' }, { type: 'FetchRows' }, { type: 'FetchRows' }, { type: 'Drain' }, { type: 'AdoptPendingWrites' }]);
    const empty = await runPure(loadOutbox(env), { state: buildState(), handlers: { 'local.query': () => [] } });
    expect(empty.dispatched).toEqual([{ type: 'AdoptPendingWrites' }]);
    const missingTable = await runPure(refreshFailedCount(), {
      state: R.setFailedCount(2)(buildState()),
      handlers: {
        'local.query': () => {
          throw new Error('no table');
        },
      },
    });
    expect(missingTable.state.failedCount).toBe(2);
    const noRows = await runPure(refreshFailedCount(), { state: R.setFailedCount(2)(buildState()), handlers: { 'local.query': () => [[]] } });
    expect(noRows.state.failedCount).toBe(0);
  });
});
