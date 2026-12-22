import type { RecordId } from 'surrealdb';
import type { QueryPriority } from '../types';
import type { Saga } from '../kernel/saga';
import type { Settled, StatementResult } from '../kernel/effects';
import { fx } from '../kernel/effects';
import { backoffMs } from '../kernel/constants';
import type { IngestRecord } from '../services/stream-processor/index';
import type { ClientState } from '../state/client-state';
import * as R from '../state/reducers';
import { isOvertaken, planFetch } from '../state/selectors';
import { encodeRecordId, parseRecordIdString } from '../utils/index';
import { absentOptionalColumns, cleanRecord } from '../utils/parser';
import { hydrateRowData, parsePendingRow } from '../mutation/rows';
import type { SagaEnv } from './env';
import * as sql from './sql';

/**
 * The unified row fetcher (the poke analogue). Runs on the serial `fetch`
 * lane: computes the cross-query set of bodies missing or stale locally,
 * pulls them in parallel chunks, writes + ingests them, and loops until the
 * plan is empty. A row shared by N queries is fetched once. Bodies are never
 * deleted here; ids that left membership simply stop rendering.
 */
export function* fetchRows(env: SagaEnv): Saga<void> {
  yield fx.state.wait((s) => s.primed);
  for (;;) {
    const state = (yield fx.state.read((s) => s)) as ClientState;
    const plan = planFetch(state);
    if (plan.chunks.length === 0) {
      if (state.sync.fetchAttempts !== 0) yield fx.state.update(R.patchSync({ fetchAttempts: 0 }));
      return;
    }
    // The engine's epoch, not a mirrored counter: it also moves on transport
    // failover, and a stale value makes the store drop every body write.
    const epoch = (yield fx.local.epoch()) as number;
    // Queries that have already painted a known membership only refresh in the
    // background: they still hold `fetching` (so `isSettled` waits), without
    // driving the global downloading indicator.
    const tracked = plan.hashes.map((hash) => ({
      hash,
      background: state.queries.get(hash)?.lifecycle.answered === true,
    }));
    const hasForegroundSubscribed = tracked.some(({ hash, background }) => {
      const e = state.queries.get(hash);
      return !background && (e?.subscribers ?? 0) > 0;
    });
    // Row body fetches run on the serial `fetch` lane: never drop below
    // `normal`, or a preload batch in the 2-slot `low` lane would block a
    // foreground click's body download queued behind it.
    const priority: QueryPriority = hasForegroundSubscribed ? 'high' : 'normal';
    yield fx.state.update(
      R.compose(...tracked.map(({ hash, background }) => R.applyLifecycle(hash, { type: 'fetch-begin', background })))
    );
    let failed = 0;
    try {
      const results = (yield fx.all(
        plan.chunks.map((ids) => fx.remote.query(sql.bodySelect(), { ids: ids.map(parseRecordIdString) }, env.remoteTimeoutMs, priority))
      )) as Settled[];
      for (let i = 0; i < results.length; i++) {
        const r = results[i];
        const first = r.ok ? (r.value as StatementResult[])[0] : undefined;
        if (!r.ok || !first || first.status === 'ERR' || !Array.isArray(first.result)) {
          failed++;
          continue;
        }
        const landed = yield* landChunk(env, plan.chunks[i], first.result as Array<Record<string, unknown>>, plan.versions, state, epoch);
        if (!landed) failed++;
      }
    } finally {
      yield fx.state.update(
        R.compose(...tracked.map(({ hash, background }) => R.applyLifecycle(hash, { type: 'fetch-end', background })))
      );
    }
    yield fx.dispatch({ type: 'SyncOutcome', ok: failed === 0, error: failed > 0 ? 'body fetch failed' : undefined });
    if (failed > 0) {
      const attempt = (yield fx.state.read((s) => s.sync.fetchAttempts)) as number;
      yield fx.state.update(R.patchSync({ fetchAttempts: attempt + 1 }));
      yield fx.timer.set('fetch', backoffMs(attempt), { type: 'FetchRows' });
      return;
    }
  }
}

/**
 * Write one chunk's bodies to the store and circuit; record their versions.
 *
 * Shared with the LIVE path: a body that arrives on a notification is landed
 * through here so it is indistinguishable from a fetched one, which is what
 * makes `planFetch` stop asking for it.
 *
 * A body read before an own write reached the server lacks that write, so the
 * updates still queued for a row go on top of what lands: without them the
 * value the user just set went back to the old one until the push was through.
 * One acknowledged while the body was on its way has left the queue, so such a
 * body is not landed at all (`isOvertaken`): the row held here is newer.
 */
export function* landChunk(
  env: SagaEnv,
  requested: string[],
  rows: Array<Record<string, unknown>>,
  versions: ReadonlyMap<string, number>,
  state: ClientState,
  epoch: number
): Saga<boolean> {
  const bodies: Array<{ id: unknown; content: Record<string, unknown> }> = [];
  const ingest: IngestRecord[] = [];
  const own = yield* queuedPatches(env, requested);
  const overtaken = (yield fx.state.read((s) => new Set(requested.filter((id) => isOvertaken(s, id, versions.get(id) as number))))) as Set<string>;
  for (const row of rows) {
    const rid = row?.id as RecordId<string> | undefined;
    if (!rid || typeof rid !== 'object') continue;
    const id = encodeRecordId(rid);
    if (overtaken.has(id)) continue;
    const table = rid.table.name;
    const version = versions.get(id) ?? 0;
    const columns = env.schema.tables.find((t) => t.name === table)?.columns;
    const cleaned = columns ? cleanRecord(columns, row) : row;
    const { id: _id, ...content } = cleaned;
    // The row is the server's whole body, so an optional column it lacks was
    // cleared upstream: name it (as `undefined`) so the MERGE removes the local
    // copy instead of keeping it. `_00_*` local bookkeeping is never named, so
    // MERGE (not REPLACE) still preserves it. The circuit record below needs no
    // such key: CREATE/UPDATE replace the circuit's row outright.
    const patch = own.patches.get(id);
    bodies.push({ id: rid, content: { ...absentOptionalColumns(columns, row), ...content, ...patch, _00_rv: version } });
    ingest.push({ table, op: state.versions.has(id) ? 'UPDATE' : 'CREATE', id, record: { ...cleaned, ...patch, _00_rv: version } });
  }
  if (bodies.length > 0) {
    try {
      const tx = sql.upsertBodiesTx(bodies);
      yield fx.local.execute(tx.query, tx.vars, epoch);
    } catch (error) {
      yield fx.emit({ type: 'log', level: 'warn', message: 'body write failed', data: { error } });
      return false;
    }
    // A write made while the body was on its way into the store is under it now.
    const later = yield* queuedPatches(env, requested, own);
    const over = ingest.filter((r) => later.patches.has(r.id));
    if (over.length > 0) {
      for (const r of over) Object.assign(r.record as Record<string, unknown>, later.patches.get(r.id));
      try {
        const tx = sql.upsertBodiesTx(over.map((r) => ({ id: parseRecordIdString(r.id), content: later.patches.get(r.id)! })));
        yield fx.local.execute(tx.query, tx.vars, epoch);
      } catch (error) {
        yield fx.emit({ type: 'log', level: 'warn', message: 'own write not put back over a landed body', data: { error } });
      }
    }
    try {
      yield fx.ssp.ingest(ingest);
    } catch (error) {
      yield fx.emit({ type: 'log', level: 'warn', message: 'circuit ingest failed', data: { error } });
    }
    if (state.tabRole === 'leader') yield fx.emit({ type: 'tabs:broadcast', message: { type: 'ingest', records: ingest } });
  }
  // Ids the server did not return (deleted or unreadable upstream) count as
  // known at the requested version, so the plan stops asking for them; their
  // absence from the store is what the render shows.
  const entries: Array<readonly [string, number]> = requested.filter((id) => !overtaken.has(id)).map((id) => [id, versions.get(id) as number]);
  yield fx.state.update(R.setVersions(entries));
  return true;
}

/** The own updates of some rows still to reach the server, and which they are. */
interface QueuedPatches {
  /** By record id, the fields to put over a server body, the last write winning. */
  readonly patches: ReadonlyMap<string, Record<string, unknown>>;
  /** The outbox items and debounced patches this was made of. */
  readonly from: ReadonlySet<unknown>;
}

const NOTHING_QUEUED: QueuedPatches = { patches: new Map(), from: new Set() };

/** What {@link landChunk} puts over the bodies of `ids`. Empty when nothing was queued since `known`. */
function* queuedPatches(env: SagaEnv, ids: string[], known: QueuedPatches = NOTHING_QUEUED): Saga<QueuedPatches> {
  const [outbox, debounced] = (yield fx.state.read((s) => [s.outbox, s.pendingWrites])) as [ClientState['outbox'], ClientState['pendingWrites']];
  if (outbox.length === 0 && debounced.size === 0) return NOTHING_QUEUED;
  const wanted = new Set(ids);
  const updates = outbox.filter((i) => i.type === 'update' && i.status === 'pending' && wanted.has(i.recordId));
  const merging = [...debounced.values()].filter((w) => wanted.has(w.recordId));
  const from = new Set<unknown>([...updates.map((i) => i.id), ...merging.map((w) => w.data)]);
  if ([...from].every((key) => known.from.has(key))) return NOTHING_QUEUED;
  const patches = new Map<string, Record<string, unknown>>();
  const put = (id: string, data: Readonly<Record<string, unknown>>) => patches.set(id, { ...patches.get(id), ...data });
  if (updates.length > 0) {
    try {
      const [rows] = (yield fx.local.query(sql.bodySelect(), { ids: updates.map((i) => parseRecordIdString(i.id)) })) as unknown[][];
      const byId = new Map((rows ?? []).map(parsePendingRow).flatMap((row) => (row ? [[row.id, row] as const] : [])));
      // Oldest first, as they are pushed.
      for (const item of updates) {
        const row = byId.get(item.id);
        const columns = env.schema.tables.find((t) => t.name === item.table)?.columns ?? null;
        const data = row && hydrateRowData(row, columns).data;
        if (data) put(item.recordId, data);
      }
    } catch (error) {
      yield fx.emit({ type: 'log', level: 'warn', message: 'queued writes not read; a landed body may show without them', data: { error } });
    }
  }
  for (const write of merging) put(write.recordId, write.data);
  return { patches, from };
}
