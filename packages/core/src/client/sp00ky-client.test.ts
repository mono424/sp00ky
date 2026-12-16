import { describe, expect, it } from 'vitest';
import { RecordId } from 'surrealdb';
import { Sp00kyClient } from './sp00ky-client';
import { Runtime } from './runtime';
import { fakeAdapters } from '../testing/adapters';
import { fakeServiceBundle } from '../testing/fake-services';
import { defaultEnv } from '../query/env';
import type { StatementResult } from '../kernel/effects';
import { FakeRelay, settle } from '../modules/channel/rooms.fixture';

const schema = { tables: [{ name: 'thing', columns: { a: {} } }], backends: { api: { outboxTable: 'thing', routes: { go: { args: {} } } } } } as any;
const config = { database: { namespace: 'n', database: 'd' }, schema, schemaSurql: '', logLevel: 'silent' } as any;
const ok = (result: unknown): StatementResult => ({ status: 'OK', result });
const tick = () => new Promise((r) => setTimeout(r, 0));
const flush = async (n = 6) => {
  for (let i = 0; i < n; i++) await tick();
};

function makeClient(over: Parameters<typeof fakeAdapters>[0] = {}) {
  const services = fakeServiceBundle<any>();
  const a = fakeAdapters({
    ...over,
    services: {
      'hint.read': () => 'u1',
      'local.usesSurqlSchema': () => false,
      'auth.restoreSession': async () => null,
      'auth.sessionAuthId': () => null,
      'remote.connect': () => new Promise(() => {}),
      ...over.services,
    },
  });
  const runtime = new Runtime({ env: defaultEnv(schema, { materializeDebounceMs: 1 }), adapters: a.adapters, logger: services.logger, tabId: 'tab-test' });
  const client = new Sp00kyClient<any>(config, { services, runtime });
  return { client, a, services, runtime };
}

describe('Sp00kyClient facade', () => {
  it('hands DevTools the outbox and the failed tray', async () => {
    const { client } = makeClient();
    await client.init();
    const source = (client as any).devTools.mutationSource;
    expect(source.state()).toBe(client.state);
    expect(await source.listFailed()).toEqual([]);
    expect(await source.retryFailed('_00_pending_mutations:gone')).toBe(false);
    expect(await source.discardFailed('_00_pending_mutations:gone')).toBe(false);
  });

  it('logs each finished statement at debug, and nothing below it', () => {
    const { services } = makeClient();
    const lines: unknown[] = [];
    const log = services.logger as any;
    log.debug = (fields: unknown, msg: string) => lines.push([fields, msg]);
    log.isLevelEnabled = () => true;
    const long = `SELECT * FROM thing WHERE ${'a = 1 AND '.repeat(30)}b = 2`;
    services.emitStoreEvent('DATABASE_LOCAL_QUERY', { query: 'SELECT\n  1', vars: {}, duration: 1.234, success: true });
    services.emitStoreEvent('DATABASE_REMOTE_QUERY', { query: long, duration: 3, success: false, error: 'boom' });
    services.emitStoreEvent('DATABASE_LOCAL_QUERY', undefined);
    log.isLevelEnabled = () => false;
    services.emitStoreEvent('DATABASE_LOCAL_QUERY', { query: 'SELECT 3' });
    expect(lines).toEqual([
      [expect.objectContaining({ store: 'local', ms: 1.2, ok: true }), 'SELECT 1'],
      [expect.objectContaining({ store: 'remote', query: long, ok: false, error: 'boom' }), `${long.slice(0, 160)}…`],
      [expect.objectContaining({ store: 'local', ms: 0, ok: true }), ''],
    ]);
    expect((lines[0] as any[])[0].query).toBeUndefined();
  });

  it('init resolves from the local store while the remote connect never does', async () => {
    const { client, a } = makeClient();
    expect(client.isLocalReady()).toBe(false);
    await client.init();
    expect(client.isLocalReady()).toBe(true);
    await flush();
    expect(a.names()).toContain('service.remote.connect');
    expect(a.names().indexOf('service.local.connect')).toBeLessThan(a.names().indexOf('service.remote.connect'));
    expect(client.syncHealth.status).toBe('healthy');
    expect(client.storageHealth).toEqual({ status: 'unknown', fallback: false });
    expect(client.tabRole).toBeNull();
    expect(client.liveRetryCount).toBe(0);
  });

  it('a warm boot opens the hinted bucket alone; no anon switch races it', async () => {
    // A reload of a signed-in tab: the hint names the user's bucket and the
    // store takes a while to open (IndexedDB). The auth service's signed-out
    // answer at construction used to dispatch a flip to anon, which switched
    // stores and provisioned while boot was still connecting.
    let bucket = 'anon';
    let opened!: () => void;
    const { client, a, services } = makeClient({
      services: {
        'local.connect': (id: string) => {
          bucket = id;
          return new Promise<void>((r) => (opened = r));
        },
        'local.currentBucketId': () => bucket,
        'local.beginSwitch': () => () => {},
        'local.switchStore': async (id: string) => void (bucket = id),
      },
    });
    const init = client.init();
    await flush();
    opened();
    await init;
    await flush();
    expect(a.calls.filter(([n]) => n === 'service.local.connect').map(([, args]) => args)).toEqual([['u1']]);
    expect(a.names()).not.toContain('service.local.beginSwitch');
    expect(a.names()).not.toContain('service.local.switchStore');
    expect(a.names()).not.toContain('service.hint.write');
    expect(client.state.bucketId).toBe('u1');

    // A real auth change still flips.
    services.authListeners.forEach((cb) => cb(null));
    await flush();
    expect(a.calls.filter(([n]) => n === 'service.local.switchStore').map(([, args]) => args)).toEqual([['anon']]);
  });

  it('peekQuery hands back what the store kept for a query, with no init and no run', () => {
    const { client, services, a } = makeClient();
    const query = client.query('thing', {}).build();
    const asked: unknown[] = [];
    (services.local as any).peekSelect = (plan: any, _params: unknown, opts: { paintKey: string }) => {
      asked.push([plan.table, opts.paintKey]);
      return [{ id: 'thing:1' }];
    };
    expect(client.peekQuery(query)).toEqual([{ id: 'thing:1' }]);
    // The membership render's copy, named by what a page knows before the client is open.
    expect(asked).toEqual([['thing', JSON.stringify({ surql: query.innerQuery.selectQuery.query, params: {} })]]);
    expect(a.calls).toEqual([]);
    expect(client.isLocalReady()).toBe(false);
    // A store without a paint cache, or one that fails: nothing to paint, never an error.
    (services.local as any).peekSelect = undefined;
    expect(client.peekQuery(query)).toBeNull();
    (services.local as any).peekSelect = () => {
      throw new Error('storage');
    };
    expect(client.peekQuery(query)).toBeNull();
  });

  it('a query run before init waits for it', async () => {
    const { client } = makeClient();
    const query = client.query('thing', {}).build();
    let hash: string | undefined;
    const running = query.run().then((r) => {
      hash = r.hash;
    });
    let ready = false;
    void client.whenReady().then(() => {
      ready = true;
    });
    await flush();
    expect(hash).toBeUndefined();
    expect(ready).toBe(false);
    await client.init();
    await running;
    expect(ready).toBe(true);
    expect(client.state.queries.has(hash!)).toBe(true);
  });

  it('CRDT fields and files asked for before init wait for it too', async () => {
    const { client, services } = makeClient();
    const opened: string[] = [];
    (services.crdt as any).open = async (table: string, id: string, field: string) => (opened.push(`${table}/${id}/${field}`), {});
    const field = client.openCrdtField('thing', 'thing:1', 'body');
    // A handle of its own, so the test needs no bucket in the schema.
    const touched: string[] = [];
    const remote = new Proxy({}, { get: (_t, key) => (touched.push(String(key)), () => Promise.reject(new Error('remote')))});
    const { BucketHandle } = await import('./bucket-handle');
    const file = new BucketHandle('files', remote as any, null, undefined, () => (client.isLocalReady() ? undefined : client.whenReady())).exists('a.png');
    file.catch(() => {});
    await flush();
    expect(opened).toEqual([]);
    expect(touched).toEqual([]);
    await client.init();
    await field;
    await file.catch(() => {});
    expect(opened).toEqual(['thing/thing:1/body']);
    expect(touched.length).toBeGreaterThan(0);
  });

  it('what waited for init fails with it', async () => {
    const { client } = makeClient({
      services: {
        'local.connect': () => {
          throw new Error('no store');
        },
      },
    });
    const running = client.query('thing', {}).build().run();
    const writing = client.create('thing:1', { a: 1 });
    await expect(client.init()).rejects.toThrow('no store');
    await expect(client.whenReady()).rejects.toThrow('no store');
    await expect(running).rejects.toThrow('no store');
    await expect(writing).rejects.toThrow('no store');
  });

  it('queryRaw registers locally and returns the hash before any remote work; subscribers paint from the local store', async () => {
    // Boot loads the view index: `thing:1` is vouched for, `thing:2` is an orphan and stays hidden.
    const stored = (sql: string) =>
      sql.startsWith('SELECT * FROM thing')
        ? [[{ id: 'thing:1' }, { id: 'thing:2' }]]
        : sql === 'SELECT * FROM _00_view'
          ? [[{ id: '_00_view:k', ids: [['thing:1', 1]] }]]
          : [];
    const { client, a } = makeClient({ local: { query: (async (sql: string) => stored(sql)) as any } });
    await client.init();
    const hash = await client.queryRaw('SELECT * FROM thing', {}, '10m');
    expect(client.state.queries.get(hash)!.lifecycle.phase).toBe('cold');
    const rows: unknown[] = [];
    const off = await client.subscribe(hash, (r) => rows.push(r), { immediate: true });
    a.timers.fire(`mat:${hash}`);
    await flush();
    expect(rows.at(-1)).toEqual([{ id: 'thing:1' }]);
    const statuses: string[] = [];
    client.subscribeQueryStatus(hash, (s) => statuses.push(s), { immediate: true });
    const auth: boolean[] = [];
    client.subscribeQueryAuthority(hash, (k) => auth.push(k), { immediate: true });
    expect(statuses[0]).toBeDefined();
    expect(auth).toEqual([false]);
    client.reportFrontendTiming(hash, 3);
    client.reportFrontendTiming(hash, Number.NaN);
    expect(client.state.queries.get(hash)!.telemetry.phaseLast.frontend).toBe(3);
    off();
    client.deregisterQuery(hash);
    await flush();
    // Default 15s grace keeps the view resident until the grace timer fires.
    expect(client.state.queries.has(hash)).toBe(true);
    // Re-subscribing within the grace window cancels eviction.
    const off2 = await client.subscribe(hash, () => {});
    a.timers.fire(`evict:${hash}`);
    await flush();
    expect(client.state.queries.has(hash)).toBe(true);
    // Re-registering within the grace window cancels eviction even before subscribe().
    off2();
    client.deregisterQuery(hash);
    await client.queryRaw('SELECT * FROM thing', {}, '10m');
    a.timers.fire(`evict:${hash}`);
    await flush();
    expect(client.state.queries.has(hash)).toBe(true);
    // Once unsubscribed again, firing the grace timer evicts the view.
    client.deregisterQuery(hash);
    a.timers.fire(`evict:${hash}`);
    await flush();
    expect(client.state.queries.has(hash)).toBe(false);
    // Explicit `{ graceMs: 0 }` evicts immediately without waiting for a timer.
    const hash2 = await client.queryRaw('SELECT * FROM thing', { k: 2 }, '10m');
    client.deregisterQuery(hash2, { graceMs: 0 });
    await flush();
    expect(client.state.queries.has(hash2)).toBe(false);
    client.deregisterQuery('missing');
  });

  it('create writes locally, mirrors the outbox and reports activity; the tray API reads state', async () => {
    const { client } = makeClient({
      local: {
        execute: (async () => ({ id: new RecordId('thing', '1'), a: 1 })) as any,
        // The drain reads the pending rows back; hand it delete rows so the (empty) push answer keeps them queued.
        query: (async (sql: string, vars: any) =>
          sql === 'SELECT * FROM $ids' && String(vars.ids[0]).startsWith('_00_pending_mutations')
            ? [vars.ids.map((id: unknown) => ({ id: String(id), mutationType: 'delete', recordId: 'thing:1' }))]
            : []) as any,
      },
    });
    await client.init();
    const counts: number[] = [];
    const off = client.subscribeToPendingMutations((n) => counts.push(n));
    const created = await client.create('thing:1', { a: 1 });
    expect(created).toEqual({ id: new RecordId('thing', '1'), a: 1 });
    expect(client.pendingMutationCount).toBe(1);
    expect(counts).toEqual([0, 1]);
    off();
    const updated = await client.update('thing', 'thing:1', { a: 2 });
    expect(updated).toEqual({ a: 2 });
    await client.delete('thing', 'thing:1');
    await client.run('api', 'go', {} as never);
    expect(client.state.outbox).toHaveLength(4);
    const fetching: number[] = [];
    client.subscribeToFetchActivity((n) => fetching.push(n));
    expect(fetching).toEqual([0]);
    const tray: number[] = [];
    client.subscribeToFailedMutations((n) => tray.push(n));
    expect(tray).toEqual([0]);
    expect(client.failedMutationCount).toBe(0);
    expect(await client.listFailedMutations()).toEqual([]);
    expect(await client.retryFailedMutation('nope')).toBe(false);
    expect(await client.discardFailedMutation('nope')).toBe(false);
    const health: unknown[] = [];
    client.subscribeToSyncHealth((h) => health.push(h.status));
    expect(health).toEqual([client.syncHealth.status]);
    let stored = 0;
    client.subscribeToStorageHealth(() => stored++);
    expect(stored).toBe(1);
  });

  it('foreground cold query registers remote at high priority before subscribe, while preload uses low', async () => {
    const priorities: Array<{ sql: string; priority: string | undefined }> = [];
    const { client, a } = makeClient({
      services: { 'auth.restoreSession': async () => 'user:u1', 'auth.sessionAuthId': () => 'user:u1' },
      remote: {
        queryResponses: async (sql: string, _vars?: unknown, priority?: string) => {
          if (sql.startsWith('fn::query::register')) {
            priorities.push({ sql, priority });
            return [ok(null), ok([]), ok({ rowCount: 0, state: 'ready' }), ok([])];
          }
          return [ok(null)];
        },
      },
    });
    await client.init();
    // 1. Cold foreground view (before subscribe() attaches) -> high
    await client.queryRaw('SELECT * FROM thing WHERE a = 1', {}, '10m');
    await flush(6);
    expect(priorities.at(-1)?.priority).toBe('high');
    // 2. Background preload -> low
    const pre = { innerQuery: { tableName: 'thing', selectQuery: { query: 'SELECT * FROM thing WHERE a = 2', vars: {} } } } as any;
    const p = client.preload(pre);
    await flush(6);
    for (const key of [...a.timers.pending.keys()]) if (key.startsWith('mat:')) a.timers.fire(key);
    await p;
    expect(priorities.at(-1)?.priority).toBe('low');
  });

  it('preload: cold waits for membership + bodies; cached returns at once; abort rejects', async () => {
    const edges = [{ out: new RecordId('thing', '1'), version: 1 }];
    // Signed in: a signed-out session without anonymous live queries is never
    // sent membership, so its preload does not wait (see `preload`).
    const { client, a } = makeClient({
      services: { 'auth.restoreSession': async () => 'user:u1', 'auth.sessionAuthId': () => 'user:u1' },
      remote: {
        queryResponses: async (sql: string) => {
          if (sql.startsWith('fn::query::register')) return [ok(null), ok(edges), ok({ rowCount: 1, state: 'ready' }), ok([])];
          if (sql.startsWith('SELECT * FROM $ids')) return [ok([{ id: new RecordId('thing', '1'), a: 1 }])];
          return [ok(null)];
        },
      },
      local: { select: (async () => [{ id: 'thing:1' }]) as any },
    });
    await client.init();
    a.timers.fire('lifecycle');
    const q = { innerQuery: { tableName: 'thing', selectQuery: { query: 'SELECT * FROM thing', vars: {}, plan: { table: 'thing' } } } } as any;
    const done = client.preload(q).then(() => 'settled');
    await flush(10);
    for (const key of [...a.timers.pending.keys()]) if (key.startsWith('mat:')) a.timers.fire(key);
    await flush(10);
    expect(await done).toBe('settled');
    const hash = [...client.state.queries.keys()][0];
    expect(client.state.queries.get(hash)!.lifecycle.phase).toBe('live');
    await expect(client.preload(q)).resolves.toBeUndefined();
    const ctrl = new AbortController();
    const q2 = { innerQuery: { tableName: 'thing', selectQuery: { query: 'SELECT * FROM thing WHERE a = 1', vars: {} } } } as any;
    const aborted = client.preload(q2, { signal: ctrl.signal });
    await flush(4);
    ctrl.abort();
    await expect(aborted).rejects.toThrow('aborted');
  });

  it('adapter callbacks become runtime events; tabs relays reach the hub/forwarder; close tears down', async () => {
    const { client, services, runtime } = makeClient();
    await client.init();
    const seen: string[] = [];
    runtime.on('*', (e) => seen.push(e.type));
    services.receivers.forEach((r: any) => r.onStreamUpdate?.({ queryHash: 'zz', localArray: [] }));
    services.connectionListeners.forEach((cb) => cb('connected'));
    services.authListeners.forEach((cb) => cb(null));
    await flush();
    const sent: unknown[] = [];
    (client as any).hub = { relayIngest: (t: unknown) => sent.push(['relay', t]), broadcast: (m: unknown) => sent.push(['bcast', m]), sendTo: (id: string, m: unknown) => sent.push(['to', id, m]) };
    runtime.emit({ type: 'tabs:broadcast', message: { type: 'ingest', records: [] } });
    runtime.emit({ type: 'tabs:broadcast', message: { type: 'mutation-settled' } });
    runtime.emit({ type: 'tabs:sendTo', tabId: 'x', message: { type: 'mutation-rolled-back' } });
    (client as any).hub = null;
    (client as any).forwarder = { ingest: (t: unknown) => sent.push(['f-ingest', t]), mutationEnqueued: (id: string) => sent.push(['f-enq', id]) };
    runtime.emit({ type: 'tabs:broadcast', message: { type: 'ingest', records: [] } });
    runtime.emit({ type: 'tabs:broadcast', message: { type: 'outbox-changed', mutationId: 'm' } });
    runtime.emit({ type: 'tabs:broadcast', message: { type: 'membership-dirty', hashes: [] } });
    expect(sent).toEqual([['relay', []], ['bcast', { type: 'mutation-settled' }], ['to', 'x', { type: 'mutation-rolled-back' }], ['f-ingest', []], ['f-enq', 'm']]);
    runtime.emit({ type: 'query:status', hash: 'h', status: 'idle' });
    runtime.emit({ type: 'query:authority', hash: 'h', known: true });
    runtime.emit({ type: 'query:view-lost', hash: 'h' });
    runtime.emit({ type: 'mutation:event', event: { type: 'create', record_id: new RecordId('thing', '1'), data: {} } });
    runtime.emit({ type: 'mutation:settled', mutationId: 'm', recordId: 'thing:1', eventType: 'create' });
    runtime.emit({ type: 'mutation:rolled-back', mutationId: 'm2', recordId: 'thing:1', eventType: 'update', error: 'denied' });
    runtime.emit({ type: 'tray:changed', count: 1 });
    expect(await client.authenticate('tok')).toBe('tok');
    await client.deauthenticate();
    expect(await client.useRemote(async () => 'r')).toBe('r');
    expect(await client.remoteQuery('RETURN 1')).toEqual(['remote']);
    expect(client.remoteClient).toBeDefined();
    expect(client.localClient).toBe('local-client');
    expect(client.getBlobCacheStats()).toEqual({ entries: 0 });
    expect(client.bucket('files')).toBeDefined();
    expect(await client.openCrdtField('t', 'r', 'f')).toBe('field');
    client.closeCrdtField('t', 'r', 'f');
    expect(client.getFeatureOverrides()).toEqual({});
    client.setFeatureOverride('k', 'v');
    client.clearFeatureOverrides();
    expect(client.feature('k')).toBeDefined();
    expect(client.appRelease('web')).toBeDefined();
    await client.close();
    expect(client.state.localReady).toBe(true);
  });
});

describe('Sp00kyClient facade (write ordering)', () => {
  it("a debounced flush the timer started is queued before a plain write of the row made meanwhile", async () => {
    // The flush's outbox insert is slow (a busy store); the plain write's
    // transaction is quick. Both run on the writes' lane, so the plain write
    // waits for the flush instead of reaching the outbox, and so the server,
    // ahead of the older debounced value.
    let release!: () => void;
    const slow = new Promise<void>((r) => (release = r));
    const queued: unknown[] = [];
    const dataOf = new Map<string, unknown>();
    const { client, a } = makeClient({
      local: {
        execute: (async (q: { sql: string }, vars: any) => {
          const deferredInsert = q.sql.includes("mutationType = 'update'") && !q.sql.includes('_00_rv += 1');
          if (deferredInsert) await slow;
          if (q.sql.includes("mutationType = 'update'")) {
            queued.push(vars.data);
            dataOf.set(`${vars.mid.table.name}:${vars.mid.id}`, vars.data);
          }
          return q.sql.includes('_00_rv += 1') ? { target: { id: new RecordId('thing', '1'), ...vars.data, _00_rv: 2 } } : undefined;
        }) as any,
        // The drain reads the pending rows back; the (empty) push answer then
        // keeps them queued, in order, instead of dropping them as gone.
        query: (async (sql: string, vars: any) =>
          sql === 'SELECT * FROM $ids' ? [vars.ids.map((id: unknown) => ({ id: String(id), mutationType: 'delete', recordId: 'thing:1' }))] : []) as any,
      },
    });
    await client.init();
    await client.update('thing', 'thing:1', { a: 1 }, { debounced: { key: 'recordId', flushOnHide: false } });
    expect(a.timers.pending.has('debounce:thing:1')).toBe(true);
    a.timers.fire('debounce:thing:1');
    const plain = client.update('thing', 'thing:1', { a: 2 });
    await flush();
    release();
    await plain;
    await flush();
    expect(queued).toEqual([{ a: 1 }, { a: 2 }]);
    // The drain sends in outbox order, and a reloaded outbox in id order: both
    // put the debounced value first.
    const updates = client.state.outbox.filter((i) => i.recordId === 'thing:1');
    expect(updates.map((i) => dataOf.get(i.id))).toEqual([{ a: 1 }, { a: 2 }]);
    expect(updates[0].id < updates[1].id).toBe(true);
    expect(client.state.pendingWrites.size).toBe(0);
  });
});

describe('Sp00kyClient facade (builder, devtools source, event fan-out)', () => {
  it('query() builds through the QueryBuilder and registers locally; dispatch feeds the engine; DevTools reads state', async () => {
    const { client, runtime } = makeClient();
    await client.init();
    const { hash } = await (client.query('thing', {} as any) as any).build().run();
    expect(client.state.queries.has(hash)).toBe(true);
    const source = (client as any).devTools.dataManager;
    expect(source.getActiveQueries().map((q: any) => q.config.surql)).toEqual(['SELECT * FROM thing;']);
    const entry = client.state.queries.get(hash)!;
    expect(source.getQueryById(entry.def.id)!.config.membershipKey).toBe(entry.def.viewKey);
    expect(source.getQueryById({ id: 'nope', table: '_00_query' } as any)).toBeUndefined();
    expect(source.phaseTimings(source.getActiveQueries()[0]).updateCount).toBe(0);
    expect(source.phaseTimings({ config: { id: { id: 'nope' } } } as any)).toEqual({});
    await client.dispatch({ type: 'PollTick' });
    await expect((client.query('nope' as any, {} as any) as any).build().run()).rejects.toThrow('Table nope not found');
    const tray: number[] = [];
    const fetching: number[] = [];
    const health: string[] = [];
    client.subscribeToFailedMutations((n) => tray.push(n));
    client.subscribeToFetchActivity((n) => fetching.push(n));
    client.subscribeToSyncHealth((h) => health.push(h.status));
    runtime.emit({ type: 'tray:changed', count: 2 });
    runtime.emit({ type: 'activity:changed', fetching: 3, pending: 0 });
    runtime.emit({ type: 'health:changed', health: { ...client.syncHealth, status: 'degraded' } });
    runtime.emit({ type: 'query:evicted', hash });
    expect(tray).toEqual([0, 2]);
    expect(fetching).toEqual([0, 3]);
    expect(health).toEqual(['healthy', 'degraded']);
    const pending: number[] = [];
    client.subscribeToPendingMutations((n) => pending.push(n));
    runtime.emit({ type: 'activity:changed', fetching: 0, pending: 4 });
    expect(pending).toEqual([0, 4]);
  });
  it('gates queryRaw/useRemote/remoteQuery behind allowRawRemote when the schema policy turns the allowlist on', async () => {
    const services = fakeServiceBundle<any>();
    const a = fakeAdapters({});
    const runtime = new Runtime({ env: defaultEnv(schema), adapters: a.adapters, logger: services.logger, tabId: 't' });
    const withPolicy = (mode: string | undefined, allowRawRemote?: boolean) =>
      new Sp00kyClient<any>(
        { ...config, schema: mode === undefined ? schema : { ...schema, policy: { queryAllowlist: mode } }, allowRawRemote } as any,
        { services, runtime }
      );
    const msg = (m: string) => `sp00ky: ${m} is disabled because sync.queryAllowlist is on for this schema; pass allowRawRemote: true in the client config to opt in`;
    for (const mode of ['warn', 'enforce']) {
      const gated = withPolicy(mode);
      await expect(gated.queryRaw('SELECT * FROM thing', {}, '10m')).rejects.toThrow(msg('queryRaw'));
      await expect(gated.useRemote(() => 1)).rejects.toThrow(msg('useRemote'));
      await expect(gated.remoteQuery('RETURN 1')).rejects.toThrow(msg('remoteQuery'));
      expect(a.names().filter((n) => n === 'remote.query')).toEqual([]);
    }
    for (const client of [withPolicy('enforce', true), withPolicy('off'), withPolicy(undefined)]) {
      await expect(client.useRemote(() => 1)).resolves.toBe(1);
      await expect(client.remoteQuery('RETURN 1')).resolves.toBeDefined();
    }
  });

  it('honours config knobs when building the saga env', () => {
    const services = fakeServiceBundle<any>();
    const a = fakeAdapters();
    const runtime = new Runtime({ env: defaultEnv(schema), adapters: a.adapters, logger: services.logger, tabId: 't' });
    const tuned = new Sp00kyClient<any>(
      { ...config, database: { ...config.database, queryTimeoutMs: 5 }, syncHealth: false, pushTimeoutMs: 7, refSyncIntervalMs: 9, streamDebounceTime: 11, enableAnonymousLiveQueries: true, sharedTabs: true } as any,
      { services, runtime, env: { defaultTtlMs: 1 } }
    );
    expect((tuned as any).env).toMatchObject({ remoteTimeoutMs: 5, degradeAfter: 0, pushTimeoutMs: 7, pollBaseMs: 9, materializeDebounceMs: 11, anonLive: true, defaultTtlMs: 1 });
    const degraded = new Sp00kyClient<any>({ ...config, syncHealth: { degradeAfterConsecutiveFailures: 2 } } as any, { services, runtime });
    expect((degraded as any).env.degradeAfter).toBe(2);
    expect(tuned.tabRole).toBeNull();
  });
});

describe('Sp00kyClient facade (channels)', () => {
  const chSchema = {
    tables: [
      { name: 'room', columns: { a: { type: 'number', optional: true }, pos: { type: 'string', optional: true, ephemeral: true } }, channel: true },
    ],
    backends: {},
  } as any;

  function channelClient(channels?: unknown) {
    const services = fakeServiceBundle<any>();
    const a = fakeAdapters({
      local: {
        execute: (async (_q: unknown, vars: any) => ({ id: vars?.id ?? new RecordId('room', '1'), a: 1 })) as any,
        // The drain reads the pending rows back; hand it delete rows so the
        // (empty) push answer keeps them queued instead of dropping them as gone.
        query: (async (sql: string, vars: any) =>
          sql === 'SELECT * FROM $ids' ? [vars.ids.map((id: unknown) => ({ id: String(id), mutationType: 'delete', recordId: 'room:2' }))] : []) as any,
      },
      services: {
        'hint.read': () => 'u1',
        'local.usesSurqlSchema': () => false,
        'auth.restoreSession': async () => null,
        'auth.sessionAuthId': () => null,
        'remote.connect': () => new Promise(() => {}),
      },
    });
    const runtime = new Runtime({ env: defaultEnv(chSchema, { materializeDebounceMs: 1 }), adapters: a.adapters, logger: services.logger, tabId: 'tab-test' });
    const client = new Sp00kyClient<any>({ ...config, schema: chSchema, channels } as any, { services, runtime });
    return { client, runtime, services };
  }

  it('opens a channel, keeps ephemeral fields out of writes, scopes its own writes, and wires peer rows to the runtime', async () => {
    let wanted: ReadonlySet<string> = new Set();
    const { client } = channelClient({ transport: () => ({ supported: true, want: (u: ReadonlySet<string>) => (wanted = u), send() {}, close() {} }) });
    await client.init();
    (client as any).channels.setUser('user:a');
    const ch = client.channel((client.query('room', {} as any) as any).where({ a: 1 }), ['user:a', 'user:b']);
    const states: string[] = [];
    ch.subscribe((s) => states.push(s.status));
    expect([...wanted]).toEqual(['user:b']);
    expect(states).toEqual(['connecting']);
    expect(ch.tables()).toEqual(['room']);
    ch.setQueries([(client.query('room', {} as any) as any).limit(3).ignoreUnusedArgs().build()]);
    expect(() => client.channel([{} as any], [])).toThrow(/pass a query/);

    // Subscriptions see channel values folded in.
    const { hash } = await (client.query('room', {} as any) as any).build().run();
    const stop = await client.subscribe(hash, () => {}, { immediate: true });

    // Ephemeral-only: no write at all.
    expect(await client.update('room', 'room:1', { pos: '3' })).toEqual({ pos: '3' });
    expect(client.state.outbox).toHaveLength(0);
    // Mixed create: the database gets the persistent part only.
    expect(await client.create('room:2', { a: 1, pos: 'x' })).toMatchObject({ a: 1, pos: 'x' });
    expect(client.state.outbox).toHaveLength(1);
    await expect(client.delete('', 'room:2')).resolves.toBeUndefined();

    // The channel's own writes.
    expect(await ch.update('room', 'room:1', { pos: '4' } as never)).toEqual({ pos: '4' });
    expect(await ch.create('room:4', { a: 2 } as never)).toBeTruthy();
    await expect(ch.delete('room', 'room:4')).resolves.toBeUndefined();
    expect(() => ch.update('nope' as never, 'nope:1', {} as never)).toThrow(/no query on 'nope'/);
    // The filter is checked against the stored row.
    expect(await (client as any).channels.deps.rows.read('room:1')).toBeNull();

    const deps = (client as any).channels.deps.rows;
    expect(await deps.create('room', 'room:3', { a: 1 }, 1000)).toBe(true);
    expect(client.state.peerWrites.get('room:3')).toMatchObject({ kind: 'create' });
    expect(await deps.delete('room', 'room:3', 1000)).toBe(true);
    expect(client.state.peerWrites.has('room:3')).toBe(false);
    ch.setPeers(['user:c']);
    expect([...wanted]).toEqual(['user:c']);
    ch.close();
    expect([...wanted]).toEqual([]);
    expect(ch.state().status).toBe('connecting');
    stop();
    await client.close();
  });

  it('builds the WebRTC transport by default (unsupported without RTCPeerConnection)', async () => {
    const { client } = channelClient();
    await client.init();
    (client as any).channels.setUser('user:a');
    const ch = client.channel((client.query('room', {} as any) as any).build(), ['user:b']);
    expect(ch.state().status).toBe('unsupported');
    ch.close();
    await client.close();
  });

  it('shares writes with the user\'s other devices through the room relay', async () => {
    const relay = new FakeRelay();
    const g = globalThis as { WebSocket?: unknown };
    const before = g.WebSocket;
    g.WebSocket = relay.WebSocket;
    try {
      const channels = { relay: 'ws://relay.test/room', share: { tables: { room: true } } };
      const phone = channelClient(channels);
      const laptop = channelClient({ ...channels, relay: { url: 'ws://relay.test/room', direct: false } });
      for (const device of [phone, laptop]) {
        (device.services.remote as any).getAuthToken = () => 't-a';
        await device.client.init();
        (device.client as any).channels.setUser('user:a');
      }
      const states: string[] = [];
      const stopStates = phone.client.subscribeShareState((s) => states.push(s.status));
      await settle();
      // One socket each, signed in with the session token, in the room of their user.
      expect(relay.sockets.map((sock) => sock.sent[0])).toEqual([
        expect.objectContaining({ t: 'hello', v: 1, token: 't-a' }),
        expect.objectContaining({ t: 'hello', v: 1, token: 't-a' }),
      ]);
      expect([...relay.rooms.keys()]).toEqual(['user:a']);
      expect(phone.client.shareState()).toEqual({ status: 'connected', peers: ['user:a'] });
      expect(states).toEqual(['connecting', 'connected']);

      // The laptop shows nothing of the table yet: the write stays on the phone.
      const ops = () => relay.sockets[0].sent.filter((f) => f.t === 'msg' && (f.d as any)?.m?.m?.t === 'op');
      await phone.client.update('room', 'room:1', { a: 7 });
      await settle();
      expect(ops()).toEqual([]);

      // Once a query on it is mounted there, the next write goes out.
      const { hash } = await (laptop.client.query('room', {} as any) as any).build().run();
      const stop = await laptop.client.subscribe(hash, () => {}, { immediate: true });
      await settle();
      await phone.client.update('room', 'room:1', { a: 8 });
      await settle();
      expect(ops().map((f) => (f.d as any).m.m)).toEqual([expect.objectContaining({ t: 'op', table: 'room', id: 'room:1', patch: { a: 8 } })]);
      stop();
      stopStates();
      await phone.client.close();
      await laptop.client.close();
      await settle();
      expect(relay.rooms.size).toBe(0);
    } finally {
      g.WebSocket = before;
    }
  });

  it('says so when sharing is asked for without a relay', async () => {
    const services = fakeServiceBundle<any>();
    const warned: string[] = [];
    (services.logger as any).warn = (_fields: unknown, msg: string) => warned.push(msg);
    const a = fakeAdapters({ services: { 'hint.read': () => 'u1', 'local.usesSurqlSchema': () => false, 'auth.restoreSession': async () => null, 'auth.sessionAuthId': () => null, 'remote.connect': () => new Promise(() => {}) } });
    const runtime = new Runtime({ env: defaultEnv(chSchema, { materializeDebounceMs: 1 }), adapters: a.adapters, logger: services.logger, tabId: 'tab-test' });
    const client = new Sp00kyClient<any>({ ...config, schema: chSchema, channels: { share: { tables: { room: true } } } } as any, { services, runtime });
    expect(warned.filter((m) => m.includes('channels.relay'))).toHaveLength(1);
    expect(client.shareState().status).toBe('idle');
    await client.close();
  });
});
