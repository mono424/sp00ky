import { describe, expect, it } from 'vitest';
import { RecordId } from 'surrealdb';
import { runPure, sha256Hex } from '../testing/run-pure';
import { buildEntry, buildState } from '../testing/build';
import { defaultEnv } from './env';
import { queryHashInput } from './hash';
import { ensureRegistered, isNotAllowlisted, registerLocal, registerRemote, releaseSuperseded } from './register.saga';
import { seedLifecycle } from '../state/lifecycle';
import { fakeServices } from '../testing/services';
import * as R from '../state/reducers';
import { emptyState } from '../state/client-state';
import type { StatementResult } from '../kernel/effects';

const env = defaultEnv({ tables: [{ name: 'thing', columns: {} }] } as any);
const input = { tableName: 'thing', surql: 'SELECT * FROM thing', params: {}, ttl: '10m' as const };
const sspOk = () => ({ localArray: [['thing:9', 1]], timings: { parseMs: 1, planMs: 1, snapshotMs: 1, wallMs: 1 } });
const okStmt = (result: unknown): StatementResult => ({ status: 'OK', result });

describe('registerLocal', () => {
  it('cold: no view row -> cold entry, SSP view, EnsureRegistered', async () => {
    const state = { ...emptyState({ tabId: 't' }), sessionId: 'sess' };
    const out = await runPure(registerLocal(env, input), {
      state,
      handlers: { 'local.getById': () => null, 'ssp.register': sspOk },
    });
    const hash = await sha256Hex(queryHashInput(input, 'sess'));
    expect(out.result).toBe(hash);
    const entry = out.state.queries.get(hash)!;
    expect(entry.lifecycle.phase).toBe('cold');
    expect(entry.remoteArray).toEqual([]);
    expect(entry.localArray).toEqual([['thing:9', 1]]);
    expect(entry.def.ttlMs).toBe(600_000);
    expect(entry.telemetry.registrationTimings.wallMs).toBe(1);
    expect(out.state.dirty.has(hash)).toBe(true);
    expect(out.state.registering.size).toBe(0);
    expect(out.dispatched).toEqual([{ type: 'EnsureRegistered' }]);
    const reg = out.log.find((e) => e.kind === 'ssp.register');
    expect(reg).toMatchObject({ plan: { queryHash: hash, tableName: 'thing', ttl: '10m' } });
  });

  describe('painting from the last page load', () => {
    const plan = { table: 'thing' } as any;
    const planned = { ...input, plan };
    const viewRow = () => ({ ids: [['thing:1', 2], ['thing:2', 1]], confirmed: true });

    it('is born with the rows the store kept for this query, neither notified nor answered', async () => {
      const painted = [{ id: 'thing:1', n: 1 }, { id: 'thing:2', n: 2 }];
      const out = await runPure(registerLocal(env, planned), {
        handlers: { 'local.getById': viewRow, 'ssp.register': sspOk, 'local.peekSelect': () => painted },
      });
      const entry = out.state.queries.get(out.result)!;
      expect(entry.records).toEqual(painted);
      expect(entry.lifecycle.phase).toBe('cached');
      expect(entry.lifecycle.notified).toBe(false);
      expect(entry.lifecycle.answered).toBe(false);
      // The render that answers still runs: the query is dirty like any new one.
      expect(out.state.dirty.has(out.result)).toBe(true);
      // The peek names the read after the query (its text and parameters, which a
      // page has before the client is open) and asks for the render set.
      const peek = out.log.find((e) => e.kind === 'local.peekSelect') as any;
      expect(peek.paintKey).toBe(JSON.stringify({ surql: input.surql, params: input.params }));
      expect(peek.plan.ids.map((id: RecordId) => String(id.id))).toEqual(['1', '2']);
    });

    it('paints nothing when the store kept nothing, has no peek, or the peek throws', async () => {
      for (const peek of [() => null, () => [], undefined, () => { throw new Error('storage'); }]) {
        const out = await runPure(registerLocal(env, planned), {
          handlers: { 'local.getById': viewRow, 'ssp.register': sspOk, ...(peek ? { 'local.peekSelect': peek } : {}) },
        });
        expect(out.state.queries.get(out.result)!.records).toEqual([]);
      }
    });

    it('does not peek for a query without a plan', async () => {
      const out = await runPure(registerLocal(env, input), {
        handlers: { 'local.getById': viewRow, 'ssp.register': sspOk, 'local.peekSelect': () => [{ id: 'thing:1' }] },
      });
      expect(out.log.some((e) => e.kind === 'local.peekSelect')).toBe(false);
      expect(out.state.queries.get(out.result)!.records).toEqual([]);
    });

    it('cold: shows of a kept scan only the rows a view vouches for', async () => {
      // No view row for this query: a predicate scan. `thing:1` is vouched for by another query's view.
      const out = await runPure(registerLocal(env, planned), {
        state: { ...emptyState({ tabId: 't' }), views: new Map([['other', ['thing:1']]]) },
        handlers: {
          'local.getById': () => null,
          'ssp.register': sspOk,
          'local.peekSelect': () => [{ id: 'thing:1' }, { id: 'thing:orphan' }],
        },
      });
      const entry = out.state.queries.get(out.result)!;
      expect(entry.lifecycle.phase).toBe('cold');
      expect(entry.records).toEqual([{ id: 'thing:1' }]);
      const peek = out.log.find((e) => e.kind === 'local.peekSelect') as any;
      expect(peek.plan.ids).toBeUndefined();
      // A scan's copy has a name of its own: it is not what a closed client may paint.
      expect(peek.paintKey).toBe(`${JSON.stringify({ surql: input.surql, params: input.params })}\ncold`);
    });
  });

  it('cached: a durable view row seeds membership; unconfirmed empty stays cold; a failing read is cold', async () => {
    const cached = await runPure(registerLocal(env, input), {
      handlers: { 'local.getById': () => ({ ids: [['thing:1', 2]], confirmed: false }), 'ssp.register': sspOk },
    });
    const e1 = cached.state.queries.get(cached.result)!;
    expect(e1.lifecycle.phase).toBe('cached');
    expect(e1.remoteArray).toEqual([['thing:1', 2]]);
    const confirmedEmpty = await runPure(registerLocal(env, input), {
      handlers: { 'local.getById': () => ({ ids: [], confirmed: true }), 'ssp.register': sspOk },
    });
    expect(confirmedEmpty.state.queries.get(confirmedEmpty.result)!.lifecycle.phase).toBe('cached');
    const unconfirmed = await runPure(registerLocal(env, input), {
      handlers: { 'local.getById': () => ({ ids: [], confirmed: false }), 'ssp.register': sspOk },
    });
    expect(unconfirmed.state.queries.get(unconfirmed.result)!.lifecycle.phase).toBe('cold');
    const failing = await runPure(registerLocal(env, input), {
      handlers: {
        'local.getById': () => {
          throw new Error('no table');
        },
        'ssp.register': sspOk,
      },
    });
    expect(failing.state.queries.get(failing.result)!.lifecycle.phase).toBe('cold');
  });

  it('dedupes: active returns immediately, pending waits for the other registration', async () => {
    const hash = await sha256Hex(queryHashInput(input, null));
    const active = buildState([buildEntry({ def: { hash } })]);
    const a = await runPure(registerLocal(env, input), { state: active });
    expect(a.result).toBe(hash);
    expect(a.log.filter((e) => e.kind === 'ssp.register')).toHaveLength(0);
    const pending = R.beginRegistering(hash)(emptyState({ tabId: 't' }));
    const p = await runPure(registerLocal(env, input), {
      state: pending,
      handlers: { 'state.wait': (_e, ctx) => void (ctx.state = R.endRegistering(hash)(ctx.state)) },
    });
    expect(p.result).toBe(hash);
    expect(p.log.some((e) => e.kind === 'state.wait')).toBe(true);
  });

  it('clears any pending eviction timer and promotes preloaded entries on foreground registerLocal', async () => {
    const hash = await sha256Hex(queryHashInput(input, null));
    const preloaded = buildState([buildEntry({ def: { hash }, preloaded: true, subscribers: 0 })]);
    const out = await runPure(registerLocal(env, input), { state: preloaded });
    expect(out.result).toBe(hash);
    expect(out.state.queries.get(hash)!.preloaded).toBe(false);
    expect(out.log.some((e) => e.kind === 'timer.clear' && e.key === `evict:${hash}`)).toBe(true);
  });

  it('registerRemote prioritizes cold foreground views as high even before subscribe, cached as normal, and preload-only as low', async () => {
    const seen: Record<string, string | undefined> = {};
    const runOne = async (hash: string, entryOver: Parameters<typeof buildEntry>[0]) => {
      const state = buildState([buildEntry({ def: { hash }, ...entryOver })]);
      await runPure(registerRemote(env, hash), {
        state,
        handlers: {
          'remote.query': (e: any) => {
            seen[hash] = e.priority;
            return [okStmt(null), okStmt([]), okStmt({ rowCount: 0, state: 'ready' }), okStmt([])];
          },
          'local.execute': () => undefined,
        },
      });
    };
    await runOne('cold-fg', { subscribers: 0, preloaded: false, lifecycle: seedLifecycle(false) });
    await runOne('warm-fg', { subscribers: 0, preloaded: false, lifecycle: seedLifecycle(true) });
    await runOne('preload', { subscribers: 0, preloaded: true, lifecycle: seedLifecycle(false) });
    expect(seen).toEqual({ 'cold-fg': 'high', 'warm-fg': 'normal', preload: 'low' });
  });

  it('a failing SSP registration clears the in-flight marker and rethrows', async () => {
    await expect(
      runPure(registerLocal(env, input), {
        handlers: {
          'local.getById': () => null,
          'ssp.register': () => {
            throw new Error('wasm down');
          },
        },
      })
    ).rejects.toThrow('wasm down');
  });
});

describe('ensureRegistered', () => {
  it('dispatches RegisterRemote for every unregistered query only', async () => {
    const s = buildState([buildEntry({ def: { hash: 'a' } }), buildEntry({ def: { hash: 'b' }, lifecycle: { remote: 'registered' } })]);
    const out = await runPure(ensureRegistered(env), { state: s });
    expect(out.dispatched).toEqual([{ type: 'RegisterRemote', hash: 'a' }]);
    const none = await runPure(ensureRegistered(env), { state: buildState() });
    expect(none.dispatched).toEqual([]);
  });
  it('waits while the queries are being moved to a new principal', async () => {
    const s = { ...buildState([buildEntry({ def: { hash: 'a' } })]), rekeying: true };
    expect((await runPure(ensureRegistered(env), { state: s })).dispatched).toEqual([]);
    expect((await runPure(ensureRegistered(env, { requireAuth: true }), { state: { ...s, userId: 'user:me' } })).dispatched).toEqual([]);
  });
  it('with requireAuth: probes $auth.id, retries on a timer, gives up after the budget, skips when anonymous', async () => {
    const s = { ...buildState([buildEntry({ def: { hash: 'a' } })]), userId: 'user:1' };
    const authed = await runPure(ensureRegistered(env, { requireAuth: true }), {
      state: s,
      handlers: { 'remote.query': () => [okStmt('user:1')] },
    });
    expect(authed.dispatched).toEqual([{ type: 'RegisterRemote', hash: 'a' }]);
    const notYet = await runPure(ensureRegistered(env, { requireAuth: true, attempt: 2 }), {
      state: s,
      handlers: { 'remote.query': () => [okStmt(null)] },
    });
    expect(notYet.dispatched).toEqual([]);
    expect(notYet.timers.get('ensure-registered')).toEqual({ ms: 500, event: { type: 'EnsureRegistered', requireAuth: true, attempt: 3 } });
    const thrown = await runPure(ensureRegistered(env, { requireAuth: true }), {
      state: s,
      handlers: {
        'remote.query': () => {
          throw new Error('offline');
        },
      },
    });
    expect(thrown.timers.has('ensure-registered')).toBe(true);
    const exhausted = await runPure(ensureRegistered(env, { requireAuth: true, attempt: 9 }), {
      state: s,
      handlers: { 'remote.query': () => [okStmt(null)] },
    });
    expect(exhausted.timers.size).toBe(0);
    expect(exhausted.emitted).toEqual([expect.objectContaining({ type: 'log', level: 'warn' })]);
    const anon = await runPure(ensureRegistered(env, { requireAuth: true }), { state: { ...s, userId: null } });
    expect(anon.dispatched).toEqual([{ type: 'RegisterRemote', hash: 'a' }]);
  });
});

describe('registerRemote', () => {
  const entry = buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'cold' } });
  const happy = () => [
    okStmt(null),
    okStmt([{ out: new RecordId('thing', '1'), version: 1 }]),
    okStmt({ rowCount: 1, state: 'ready' }),
    okStmt([{ out: new RecordId('child', 'c'), version: 1 }]),
  ];
  it('registers, applies membership + children, flips registered, fetch-begin/end balanced', async () => {
    const out = await runPure(registerRemote(env, 'a'), {
      state: buildState([entry]),
      handlers: { 'remote.query': happy, 'local.upsert': () => undefined },
    });
    const e = out.state.queries.get('a')!;
    expect(e.lifecycle).toMatchObject({ phase: 'live', remote: 'registered', fetchDepth: 0 });
    expect(e.remoteArray).toEqual([['thing:1', 1]]);
    expect(e.subqueryRemoteArray).toEqual([['child:c', 1]]);
    expect(e.serverState).toBe('ready');
    const req = out.log.find((x) => x.kind === 'remote.query') as any;
    expect(req.sql.startsWith('fn::query::register($config);')).toBe(true);
    expect(req.vars.config).toMatchObject({ surql: entry.def.surql, ttl: '10m' });
    expect(out.dispatched).toEqual([{ type: 'FetchRows' }, { type: 'FetchRows' }, { type: 'SyncOutcome', ok: true }]);
    // Authority follows the render of these rows, not the registration.
    expect(out.emitted.some((ev) => ev.type === 'query:authority')).toBe(false);
  });
  it('a cold registration is foreground; a cached or live one is background', async () => {
    for (const [phase, background] of [['cold', 0], ['cached', 1], ['live', 1]] as const) {
      const seen: Array<[number, number]> = [];
      const out = await runPure(registerRemote(env, 'a'), {
        state: buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { phase } })]),
        handlers: {
          'remote.query': (_e: unknown, ctx) => {
            const l = ctx.state.queries.get('a')!.lifecycle;
            seen.push([l.fetchDepth, l.backgroundDepth]);
            return happy();
          },
          'local.upsert': () => undefined,
        },
      });
      expect(seen).toEqual([[1, background]]);
      expect(out.state.queries.get('a')!.lifecycle).toMatchObject({ fetchDepth: 0, backgroundDepth: 0 });
    }
  });
  it('guards: missing entry, already registered / failed, registering without retry', async () => {
    const none = await runPure(registerRemote(env, 'zzz'), { state: buildState([]) });
    expect(none.log.filter((x) => x.kind === 'remote.query')).toHaveLength(0);
    for (const remote of ['registered', 'failed', 'registering'] as const) {
      const out = await runPure(registerRemote(env, 'a'), { state: buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { remote } })]) });
      expect(out.log.filter((x) => x.kind === 'remote.query')).toHaveLength(0);
    }
    const retry = await runPure(registerRemote(env, 'a', true), {
      state: buildState([buildEntry({ def: { hash: 'a' }, lifecycle: { remote: 'registering' } })]),
      handlers: { 'remote.query': happy, 'local.upsert': () => undefined },
    });
    expect(retry.state.queries.get('a')!.lifecycle.remote).toBe('registered');
  });
  it('materializing answer schedules the re-read ladder without resetting an already-armed timer', async () => {
    const out = await runPure(registerRemote(env, 'a'), {
      state: buildState([entry]),
      handlers: { 'remote.query': () => [okStmt(null), okStmt([]), okStmt({ rowCount: 3, state: 'materializing' }), okStmt([])] },
    });
    expect(out.state.membershipDirty.has('a')).toBe(true);
    expect(out.state.membershipReread.get('a')).toBe(1);
    expect(out.timers.get('membership')).toEqual({ ms: 50, event: { type: 'ReadDirtyMembership' } });
    expect(out.state.queries.get('a')!.lifecycle).toMatchObject({ phase: 'cold', remote: 'registered' });

    // A second concurrent registration returning materializing while the timer
    // is already armed must NOT reset it.
    const second = buildEntry({ def: { hash: 'b', id: new RecordId('_00_query', 'b') } });
    const s2 = R.putQuery(second)(out.state);
    const out2 = await runPure(registerRemote(env, 'b'), {
      state: s2,
      handlers: { 'remote.query': () => [okStmt(null), okStmt([]), okStmt({ rowCount: 2, state: 'materializing' }), okStmt([])] },
    });
    expect(out2.state.membershipDirty.has('b')).toBe(true);
    expect(out2.timers.has('membership')).toBe(false);

    // One landing during a long ladder step of another view pulls the read in.
    const s3 = R.setMembershipDueAt(1_700_000_000_000 + 1_500)(R.putQuery(second)(out.state));
    const out3 = await runPure(registerRemote(env, 'b'), {
      state: s3,
      handlers: { 'remote.query': () => [okStmt(null), okStmt([]), okStmt({ rowCount: 2, state: 'materializing' }), okStmt([])] },
    });
    expect(out3.timers.get('membership')).toEqual({ ms: 50, event: { type: 'ReadDirtyMembership' } });
  });
  it('snaps a backed-off poll to base on registration, and leaves a base-cadence poll alone', async () => {
    const backedOff = R.patchSync({ pollIdleStreak: 3 })(buildState([entry]));
    const out = await runPure(registerRemote(env, 'a'), {
      state: backedOff,
      handlers: { 'remote.query': happy, 'local.upsert': () => undefined },
    });
    expect(out.state.sync.pollIdleStreak).toBe(0);
    expect(out.timers.get('poll')).toEqual({ ms: env.pollBaseMs, event: { type: 'PollTick' } });
    const base = await runPure(registerRemote(env, 'a'), {
      state: buildState([entry]),
      handlers: { 'remote.query': happy, 'local.upsert': () => undefined },
    });
    expect(base.timers.has('poll')).toBe(false);
  });
  it('re-arms LiveStart after registration when a signed-in session has no liveUuid yet', async () => {
    const signedIn = R.setIdentity({ userId: 'user:alice' })(buildState([entry]));
    const out = await runPure(registerRemote(env, 'a'), {
      state: signedIn,
      handlers: { 'remote.query': happy, 'local.upsert': () => undefined },
    });
    expect(out.dispatched).toContainEqual({ type: 'LiveStart' });
  });
  it('errors: transport failure backs off, statement errors count as failures, budget exhausts to failed', async () => {
    const boom = () => {
      throw new Error('socket closed');
    };
    const first = await runPure(registerRemote(env, 'a'), { state: buildState([entry]), handlers: { 'remote.query': boom } });
    expect(first.state.queries.get('a')!.lifecycle).toMatchObject({ remote: 'registering', fetchDepth: 0 });
    expect(first.state.queries.get('a')!.registerAttempts).toBe(1);
    expect(first.timers.get('register:a')).toEqual({ ms: 1000, event: { type: 'RegisterRemote', hash: 'a', retry: true } });
    expect(first.dispatched).toContainEqual({ type: 'SyncOutcome', ok: false, error: new Error('socket closed') });
    const errStmt = await runPure(registerRemote(env, 'a'), {
      state: buildState([entry]),
      handlers: { 'remote.query': () => [{ status: 'ERR', error: 'denied' }] },
    });
    expect(errStmt.state.queries.get('a')!.registerAttempts).toBe(1);
    // The register statement answered but the read-back did not: the query
    // IS registered, and its membership is read again rather than guessed.
    for (const readBack of [
      [okStmt(null), { status: 'ERR', error: 'no table' }, okStmt(null), okStmt(null)],
      [okStmt(null), okStmt('nope'), okStmt(null), okStmt(null)],
    ] as StatementResult[][]) {
      const out = await runPure(registerRemote(env, 'a'), { state: buildState([entry]), handlers: { 'remote.query': () => readBack } });
      const e = out.state.queries.get('a')!;
      expect(e.registerAttempts).toBe(0);
      expect(e.lifecycle).toMatchObject({ remote: 'registered', fetchDepth: 0 });
      expect(out.state.membershipDirty.has('a')).toBe(true);
      expect(out.timers.get('membership')).toEqual({ ms: 5, event: { type: 'ReadDirtyMembership' } });
      expect(out.dispatched).toContainEqual({ type: 'SyncOutcome', ok: false, error: 'registration read-back failed' });
    }
    const empty = await runPure(registerRemote(env, 'a'), { state: buildState([entry]), handlers: { 'remote.query': () => [] } });
    expect(empty.state.queries.get('a')!.registerAttempts).toBe(1);
    const last = await runPure(registerRemote(env, 'a'), {
      state: buildState([buildEntry({ def: { hash: 'a' }, registerAttempts: 2 })]),
      handlers: { 'remote.query': boom },
    });
    expect(last.state.queries.get('a')!.lifecycle.remote).toBe('failed');
    expect(last.timers.size).toBe(0);
  });
  it('not allowlisted: 403/Forbidden/not_allowlisted fails after ONE attempt with an error log, no retry timer', async () => {
    for (const text of ['HTTP 403 Forbidden', 'There was an error processing a remote HTTP request: {"error":"not_allowlisted"}', 'status 403']) {
      const out = await runPure(registerRemote(env, 'a'), {
        state: buildState([entry]),
        handlers: { 'remote.query': () => [{ status: 'ERR', error: text }] },
      });
      const e = out.state.queries.get('a')!;
      expect(e.lifecycle).toMatchObject({ remote: 'failed', phase: 'cold', fetchDepth: 0 });
      expect(e.registerAttempts).toBe(0);
      expect(out.timers.size).toBe(0);
      expect(out.emitted).toContainEqual(
        expect.objectContaining({
          type: 'log',
          level: 'error',
          message: 'query refused: not allowlisted',
          data: expect.objectContaining({ hash: 'a', table: entry.def.tableName, surql: entry.def.surql, params: [] }),
        })
      );
      expect(out.dispatched).toContainEqual(expect.objectContaining({ type: 'SyncOutcome', ok: false }));
    }
    const thrown = await runPure(registerRemote(env, 'a'), {
      state: buildState([entry]),
      handlers: {
        'remote.query': () => {
          throw new Error('Forbidden');
        },
      },
    });
    expect(thrown.state.queries.get('a')!.lifecycle.remote).toBe('failed');
    expect(thrown.timers.size).toBe(0);
    expect(isNotAllowlisted(new Error('socket closed'))).toBe(false);
    expect(isNotAllowlisted('HTTP 4030')).toBe(false);
  });

  it('an ERR meta or children statement applies nothing and re-reads, instead of reading as a lost row', async () => {
    const lostBefore = buildEntry({ def: { hash: 'a' }, lifecycle: { phase: 'view-lost' }, remoteArray: [['thing:1', 1]], viewLostCount: 1 });
    for (const [meta, kids] of [
      [{ status: 'ERR', error: 'meta' }, okStmt([])],
      [okStmt({ rowCount: 1, state: 'ready' }), { status: 'ERR', error: 'kids' }],
    ] as StatementResult[][]) {
      const out = await runPure(registerRemote(env, 'a'), {
        state: buildState([lostBefore]),
        handlers: { 'remote.query': () => [okStmt(null), okStmt([{ out: new RecordId('thing', '1'), version: 1 }]), meta, kids] },
      });
      const e = out.state.queries.get('a')!;
      expect(e.lifecycle).toMatchObject({ phase: 'view-lost', remote: 'registered' });
      expect(e.viewLostCount).toBe(1);
      expect(out.dispatched.filter((d) => d.type === 'EnsureRegistered')).toEqual([]);
      expect(out.state.membershipDirty.has('a')).toBe(true);
    }
  });
  it('a registration whose row is gone when read back backs off and tries again, instead of counting as registered', async () => {
    const out = await runPure(registerRemote(env, 'a'), {
      state: buildState([buildEntry({ def: { hash: 'a' } })]),
      handlers: { 'remote.query': () => [okStmt(null), okStmt([]), okStmt(null), okStmt([])] },
    });
    const e = out.state.queries.get('a')!;
    expect(e.lifecycle).toMatchObject({ phase: 'cold', fetchDepth: 0 });
    expect(e.lifecycle.remote).not.toBe('registered');
    expect(e.registerAttempts).toBe(1);
    expect([...out.timers.values()].map((t) => t.event.type)).toContain('RegisterRemote');
  });
  it('stops when the entry disappears mid-flight', async () => {
    const out = await runPure(registerRemote(env, 'a'), {
      state: buildState([entry]),
      handlers: {
        'remote.query': (_e, ctx) => {
          ctx.state = R.removeQuery('a')(ctx.state);
          return happy();
        },
      },
    });
    expect(out.state.queries.has('a')).toBe(false);
    expect(out.dispatched).toEqual([]);
    const gone = await runPure(registerRemote(env, 'a'), {
      state: buildState([entry]),
      handlers: {
        'remote.query': (_e, ctx) => {
          ctx.state = R.removeQuery('a')(ctx.state);
          throw new Error('x');
        },
      },
    });
    expect(gone.dispatched).toEqual([]);
  });
  it('a registration that lands after its query moved to a new id releases the id it registered and leaves the new one to register', async () => {
    // A sign-up: the page registered under the anonymous salt with the socket
    // already signed in, and the auth flip re-keyed the query while that
    // request was out. Before the fix the answer marked the NEW id registered,
    // so it was never registered, and nothing ever released the old one.
    const moved = new RecordId('_00_query', 'b'.repeat(64));
    for (const fail of [false, true]) {
      const out = await runPure(registerRemote(env, 'a'), {
        state: buildState([entry]),
        handlers: {
          'remote.query': (_e, ctx) => {
            ctx.state = R.rebindQuery('a', { id: moved, lifecycle: seedLifecycle(false), remoteArray: [], localArray: [] })(ctx.state);
            if (fail) throw new Error('Remote request timed out');
            return happy();
          },
          'local.upsert': () => undefined,
        },
      });
      const e = out.state.queries.get('a')!;
      expect(e.def.id).toBe(moved);
      expect(e.lifecycle).toMatchObject({ remote: 'unregistered', fetchDepth: 0, backgroundDepth: 0 });
      expect(e.remoteArray).toEqual([]);
      expect(e.registerAttempts).toBe(0);
      expect(out.dispatched).toEqual([{ type: 'ReleaseSuperseded', ids: [entry.def.id] }]);
      // The re-key's RegisterRemote joined this run on the per-hash lane: arm it again.
      expect([...out.timers]).toEqual([['register:a', { ms: 0, event: { type: 'RegisterRemote', hash: 'a' } }]]);
    }
  });
});

describe('releaseSuperseded', () => {
  it("per id: unsubscribe as this socket, then leave for this page's earlier sockets, in one request; a failure is only logged", async () => {
    const ids = [new RecordId('_00_query', 'a'.repeat(64)), new RecordId('_00_query', 'b'.repeat(64))];
    const out = await runPure(releaseSuperseded(env, ids), {
      handlers: {
        service: fakeServices({ 'remote.sessionIds': () => ['s1', 's2'] }).handler,
        'remote.query': () => [okStmt({ released: true }), okStmt({ leaving: false }), okStmt({ released: true }), okStmt({ leaving: false })],
      },
    });
    const req = out.log.find((x) => x.kind === 'remote.query') as any;
    expect(req.sql).toBe('fn::query::unsubscribe($id0);\nfn::query::leave($id0, $sids);\nfn::query::unsubscribe($id1);\nfn::query::leave($id1, $sids)');
    expect(req.vars).toEqual({ id0: ids[0], id1: ids[1], sids: ['s1', 's2'] });
    expect(req.timeoutMs).toBe(env.remoteTimeoutMs);
    const failing = await runPure(releaseSuperseded(env, ids), {
      handlers: {
        service: fakeServices({ 'remote.sessionIds': () => [] }).handler,
        'remote.query': () => {
          throw new Error('offline');
        },
      },
    });
    expect(failing.emitted).toEqual([expect.objectContaining({ type: 'log', level: 'debug' })]);
    const none = await runPure(releaseSuperseded(env, []), {});
    expect(none.log).toEqual([]);
  });
});
