import { describe, expect, it, vi } from 'vitest';
import { createRoot, createSignal } from 'solid-js';
import { useQuery } from '../use-query';
import { SyncedDb } from '../../index';

const settle = () => new Promise<void>((r) => setTimeout(r, 0));

type Row = Record<string, any>;

/**
 * The parts of the core that `useQuery` talks to, with the core's sharing
 * semantics (`Runtime.subscribe` / `Runtime.emit`): each query keeps ONE
 * records array as its current result, a fresh registration starts at `[]`,
 * every emission hands subscribers that array itself, and a later subscriber
 * is replayed the same array on `immediate`. Nothing is copied.
 */
function mockEngine() {
  const records = new Map<string, Row[]>();
  const subs = new Map<string, Set<(rows: Row[]) => void>>();
  const sp00ky = {
    isLocalReady: vi.fn(() => true),
    subscribe: vi.fn(async (hash: string, cb: (rows: Row[]) => void, o?: { immediate?: boolean }) => {
      const set = subs.get(hash) ?? new Set();
      set.add(cb);
      subs.set(hash, set);
      const current = records.get(hash);
      if (o?.immediate && current) cb(current);
      return () => void set.delete(cb);
    }),
    subscribeQueryStatus: vi.fn((_hash: string, cb: (s: string) => void, o?: { immediate?: boolean }) => {
      if (o?.immediate) cb('idle');
      return () => {};
    }),
    subscribeQueryAuthority: vi.fn((_hash: string, cb: (known: boolean) => void, o?: { immediate?: boolean }) => {
      if (o?.immediate) cb(true);
      return () => {};
    }),
    deregisterQuery: vi.fn(),
    reportFrontendTiming: vi.fn(),
  };
  const db = Object.create(SyncedDb.prototype) as SyncedDb<any>;
  (db as any).getSp00ky = () => sp00ky;
  (db as any).peekQuery = () => null;
  const register = (hash: string) => {
    if (!records.has(hash)) records.set(hash, []);
  };
  return {
    db,
    register,
    /** A materialization: the rows become the query's records and go out as-is. */
    emit: (hash: string, rows: Row[]) => {
      records.set(hash, rows);
      for (const cb of subs.get(hash) ?? []) cb(rows);
    },
    records: (hash: string) => records.get(hash),
    query: (hash: string, isOne = false) =>
      ({
        hash,
        isOne,
        run: async () => {
          register(hash);
          return { hash };
        },
      }) as any,
  };
}

const threadA = () => ({ id: 'thread:a', title: 'Hosting', created_at: new Date('2026-10-14T23:56:00Z'), author: { id: 'user:1', name: 'admin' } });
const threadB = () => ({ id: 'thread:b', title: 'Showcase: WhitePawn Web', created_at: new Date('2026-10-14T14:01:00Z'), author: { id: 'user:1', name: 'admin' } });
const threadC = () => ({ id: 'thread:c', title: 'Welcome to Sp00ky', created_at: new Date('2026-10-13T07:44:00Z'), author: { id: 'user:1', name: 'admin' } });

describe('useQuery', () => {
  it('a one() hook moved A -> B -> C -> A -> B -> C keeps every cached thread intact', async () => {
    const eng = mockEngine();
    const [hash, setHash] = createSignal('qa');
    let q!: ReturnType<typeof useQuery<any, any, any, any, true>>;
    const dispose = createRoot((d) => {
      q = useQuery(eng.db, () => eng.query(hash(), true));
      return d;
    });

    await settle();
    eng.emit('qa', [threadA()]);
    expect(q.data()?.id).toBe('thread:a');
    expect(q.data()?.created_at).toBeInstanceOf(Date);

    setHash('qb');
    await settle();
    eng.emit('qb', [threadB()]);
    expect(q.data()?.id).toBe('thread:b');

    setHash('qc');
    await settle();
    eng.emit('qc', [threadC()]);
    expect(q.data()?.id).toBe('thread:c');

    // All three queries are warm now: each revisit replays its cached rows.
    setHash('qa');
    await settle();
    expect(q.data()?.id).toBe('thread:a');
    expect(q.data()?.title).toBe('Hosting');

    setHash('qb');
    await settle();
    expect(q.data()?.id).toBe('thread:b');
    expect(q.data()?.title).toBe('Showcase: WhitePawn Web');

    setHash('qc');
    await settle();
    expect(q.data()?.id).toBe('thread:c');
    expect(q.data()?.title).toBe('Welcome to Sp00ky');

    expect(eng.records('qa')).toEqual([threadA()]);
    expect(eng.records('qb')).toEqual([threadB()]);
    expect(eng.records('qc')).toEqual([threadC()]);
    dispose();
  });

  it('a list hook whose first result is a query another screen already holds does not write into it', async () => {
    const eng = mockEngine();
    eng.register('qa');
    eng.emit('qa', [threadA()]);
    eng.register('qb');
    eng.emit('qb', [threadB()]);

    const [hash, setHash] = createSignal('qa');
    let q!: ReturnType<typeof useQuery<any, any, any, any, false>>;
    const dispose = createRoot((d) => {
      q = useQuery(eng.db, () => eng.query(hash()));
      return d;
    });
    await settle();
    expect(q.data()?.[0]?.title).toBe('Hosting');

    setHash('qb');
    await settle();
    expect(q.data()?.[0]?.title).toBe('Showcase: WhitePawn Web');

    setHash('qa');
    await settle();
    expect(q.data()?.[0]?.id).toBe('thread:a');
    expect(q.data()?.[0]?.title).toBe('Hosting');
    expect(eng.records('qa')).toEqual([threadA()]);
    expect(eng.records('qb')).toEqual([threadB()]);
    dispose();
  });

  it('two hooks on one query keep their own copies', async () => {
    const eng = mockEngine();
    eng.register('qa');
    eng.emit('qa', [threadA()]);
    eng.register('qb');
    eng.emit('qb', [threadB()]);

    const [hash, setHash] = createSignal('qa');
    let page!: ReturnType<typeof useQuery<any, any, any, any, false>>;
    let sidebar!: ReturnType<typeof useQuery<any, any, any, any, false>>;
    const dispose = createRoot((d) => {
      sidebar = useQuery(eng.db, () => eng.query('qa'));
      page = useQuery(eng.db, () => eng.query(hash()));
      return d;
    });
    await settle();

    setHash('qb');
    await settle();
    expect(page.data()?.[0]?.title).toBe('Showcase: WhitePawn Web');
    expect(sidebar.data()?.[0]?.title).toBe('Hosting');
    dispose();
  });
});
