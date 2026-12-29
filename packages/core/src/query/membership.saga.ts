import type { EdgeDelta, QueryHash, RecordVersionArray, ServerViewMeta } from '../types';
import type { Saga } from '../kernel/saga';
import type { Settled, StatementResult } from '../kernel/effects';
import { fx } from '../kernel/effects';
import {
  MATERIALIZING_REREAD_LADDER_MS,
  MEMBERSHIP_COALESCE_MS,
  MEMBERSHIP_DUE_STALE_MS,
  MEMBERSHIP_LEADING_MS,
  VIEW_LOST_RETRY_BASE_MS,
  VIEW_LOST_RETRY_MAX_MS,
  backoffMs,
} from '../kernel/constants';
import type { ClientState, QueryEntry } from '../state/client-state';
import * as R from '../state/reducers';
import { encodeRecordId } from '../utils/index';
import { departedIds } from '../state/selectors';
import { forgetDeparted } from './lifecycle.saga';
import { planListRefPollChunks, recordVersionArraysEqual } from '../sync/policy';
import type { SagaEnv } from './env';
import { listRefTable } from './env';
import * as sql from './sql';
import {
  FAILED,
  decideMembershipOutcome,
  rebaseRead,
  withDeltas,
  snapshotFromSingle,
  snapshotsFromBatch,
  suspectHashes,
  type ListRefSnapshot,
} from './membership';

type MembershipOutcome = 'applied' | 'ignored' | 'view-lost';

/**
 * Accept (or refuse) a server id-set for one query. The only writer of
 * `remoteArray`, the `_00_view` row and the cold -> live transition.
 */
export function* applyMembership(
  hash: QueryHash,
  remoteArray: RecordVersionArray,
  meta?: ServerViewMeta,
  verifiedRemoval?: boolean
): Saga<MembershipOutcome> {
  const entry = (yield fx.state.read((s) => s.queries.get(hash))) as QueryEntry | undefined;
  if (!entry) return 'ignored';
  if (meta) yield fx.state.update(R.setServerState(hash, meta.present ? meta.state : null));
  // The row is there: whatever made it read as gone has passed.
  if (meta?.present && (entry.viewLostCount > 0 || entry.viewLostRetryAt !== null)) {
    yield fx.state.update(R.setViewLost(hash, 0, null));
  }
  const outcome = decideMembershipOutcome({
    phase: entry.lifecycle.phase,
    held: entry.remoteArray.length,
    remoteArray,
    meta,
    verifiedRemoval,
    registered: meta !== undefined && entry.lifecycle.remote === 'registered',
  });
  if (outcome === 'ignored') return outcome;
  if (outcome === 'view-lost') {
    // A cold query keeps its phase: it has no rows to keep, only a view to
    // get back.
    if (entry.lifecycle.phase !== 'view-lost' && entry.lifecycle.phase !== 'cold') {
      yield fx.state.update(R.applyLifecycle(hash, { type: 'row-missing' }));
      yield fx.emit({ type: 'query:view-lost', hash });
    }
    // A recovery is already scheduled: every read in the meantime would
    // otherwise re-register again.
    if (entry.viewLostRetryAt !== null) return outcome;
    if (entry.viewLostCount === 0) {
      yield fx.state.update(R.setViewLost(hash, 1, null));
      if (entry.lifecycle.remote !== 'unregistered') {
        yield fx.state.update(R.applyLifecycle(hash, { type: 'remote-dropped' }));
      }
      yield fx.dispatch({ type: 'EnsureRegistered' });
      return outcome;
    }
    // Re-registered already and the row still reads as gone. Under load that
    // repeated every read, each one costing the server a registration while it
    // was still publishing the last, so from here on it is paced.
    const delay = backoffMs(entry.viewLostCount - 1, VIEW_LOST_RETRY_BASE_MS, VIEW_LOST_RETRY_MAX_MS);
    const now = (yield fx.now()) as number;
    yield fx.state.update(R.setViewLost(hash, entry.viewLostCount + 1, now + delay));
    yield fx.emit({
      type: 'log',
      level: 'debug',
      message: 'view still lost; re-registering after a delay',
      data: { hash, attempt: entry.viewLostCount + 1, delayMs: delay },
    });
    yield fx.timer.set(`view-lost:${hash}`, delay, { type: 'RecoverLostView', hash });
    return outcome;
  }
  yield fx.state.update(R.commitMembership(hash, remoteArray, meta?.present ?? true));
  yield* forgetDeparted(hash, departedIds(entry.remoteArray, remoteArray));
  // No authority flip here: the set is known but its rows are not painted
  // yet (bodies may still be on their way). `materialize` flips it once they are.
  const now = (yield fx.now()) as number;
  try {
    yield fx.local.upsert(
      sql.VIEW_TABLE,
      sql.viewRecordId(entry.def.viewKey),
      sql.viewRow(remoteArray, entry.subqueryRemoteArray, true, now),
      'replace'
    );
  } catch (err) {
    yield fx.emit({ type: 'log', level: 'debug', message: 'view row write failed', data: { hash, err } });
  }
  yield fx.dispatch({ type: 'FetchRows' });
  return outcome;
}

/**
 * The paced view-lost re-registration. A no-op when the row has been seen
 * since (the pacing was reset) or the query recovered or went away.
 */
export function* recoverLostView(hash: QueryHash): Saga<void> {
  const entry = (yield fx.state.read((s) => s.queries.get(hash))) as QueryEntry | undefined;
  if (!entry || entry.viewLostRetryAt === null) return;
  yield fx.state.update(R.setViewLost(hash, entry.viewLostCount, null));
  if (entry.lifecycle.phase !== 'view-lost' && entry.lifecycle.phase !== 'cold') return;
  if (entry.lifecycle.remote !== 'unregistered') {
    yield fx.state.update(R.applyLifecycle(hash, { type: 'remote-dropped' }));
  }
  yield fx.dispatch({ type: 'RegisterRemote', hash });
}

/**
 * Replace the subquery child set; bodies follow through the fetch plan. A
 * query with a `_00_view` row (past `cold`) records the children there too,
 * so the GC keeps their bodies and a cold scan may paint them.
 */
export function* applySubqueryChildren(hash: QueryHash, children: RecordVersionArray): Saga<void> {
  const entry = (yield fx.state.read((s) => s.queries.get(hash))) as QueryEntry | undefined;
  if (!entry || recordVersionArraysEqual(entry.subqueryRemoteArray, children)) return;
  yield fx.state.update(R.setSubqueryRemoteArray(hash, children));
  yield* forgetDeparted(hash, departedIds(entry.subqueryRemoteArray, children));
  if (entry.lifecycle.phase !== 'cold') {
    try {
      yield fx.local.upsert(sql.VIEW_TABLE, sql.viewRecordId(entry.def.viewKey), { children }, 'merge');
    } catch (err) {
      yield fx.emit({ type: 'log', level: 'debug', message: 'view row write failed', data: { hash, err } });
    }
  }
  yield fx.dispatch({ type: 'FetchRows' });
}

const ok = (r: Settled): r is { ok: true; value: unknown } => r.ok;
/** One statement's result, or `FAILED` when it did not answer (see `FAILED`). */
const stmt = (results: unknown, i: number): unknown => {
  if (!Array.isArray(results)) return FAILED;
  const r = (results as StatementResult[])[i];
  return r && r.status === 'OK' ? r.result : FAILED;
};

/**
 * Commit LIVE edge deltas (rows joining a view, or moving to a newer
 * version) straight to membership, without re-reading the edges: the
 * notification already says what the read would. Returns the hashes it
 * settled; any other change still goes through {@link readMembership}.
 *
 * Only for a query whose membership is known and current (`live`, not
 * materializing, no view-lost recovery pending): before that the read decides
 * what the set is. Removals are never applied here, so a view whose edges
 * are being rewritten never loses (and garbage-collects) bodies mid-rewrite.
 * A query with a `LIMIT` takes it only when every delta is a version bump of
 * a row it already holds. A row JOINING it pushes another out, and rendering
 * the joiner before the read removes the leaver would show one row too many
 * (the id-set render drops the `LIMIT`); a bump cannot change the count. A row
 * that an edit moves out of the window arrives as its own `DELETE`, which still
 * marks the query dirty. Windowed lists are most lists, so this spares the
 * coalesce window and a full round trip on the common case of an edit to a
 * row already on screen.
 */
export function* applyEdgeDeltas(deltas: EdgeDelta[]): Saga<Set<QueryHash>> {
  const settled = new Set<QueryHash>();
  const byHash = new Map<QueryHash, EdgeDelta[]>();
  for (const d of deltas) byHash.set(d.hash, [...(byHash.get(d.hash) ?? []), d]);
  for (const [hash, list] of byHash) {
    const entry = (yield fx.state.read((s) => s.queries.get(hash))) as QueryEntry | undefined;
    if (!entry || entry.lifecycle.phase !== 'live' || entry.serverState === 'materializing' || entry.viewLostRetryAt !== null) continue;
    const limited = entry.def.plan ? entry.def.plan.limit != null : /\bLIMIT\b/i.test(entry.def.surql);
    if (limited) {
      const held = new Set(entry.remoteArray.map(([id]) => id));
      if (!list.every((d) => held.has(d.id))) continue;
    }
    const next = withDeltas(entry.remoteArray, list);
    // Never empty, so always applied.
    if (next !== entry.remoteArray) yield* applyMembership(hash, next);
    settled.add(hash);
  }
  return settled;
}

/**
 * Read the server membership of many queries in as few round trips as the
 * row budget allows, then apply each changed set. Every server id-set enters
 * state here, except the rows LIVE reports joining (see
 * {@link applyEdgeDeltas}): registration, the poll, LIVE dirt and view-lost
 * recovery all come through here.
 */
export function* readMembership(
  env: SagaEnv,
  hashes: QueryHash[],
  opts: { force?: boolean } = {}
): Saga<{ changed: boolean; failed: boolean }> {
  const { changed, failed, ladderDelay } = yield* readMembershipInternal(env, hashes, opts);
  if (ladderDelay !== null) yield* armMembershipRead(ladderDelay);
  return { changed, failed };
}

interface MembershipReadOutcome {
  changed: boolean;
  failed: boolean;
  /** Shortest ladder step due across the views still `materializing`, if any. */
  ladderDelay: number | null;
  /** The hashes that are dirty again only because their ladder re-marked them. */
  ladderHashes: ReadonlySet<QueryHash>;
}

function* readMembershipInternal(
  env: SagaEnv,
  hashes: QueryHash[],
  opts: { force?: boolean } = {}
): Saga<MembershipReadOutcome> {
  const state = (yield fx.state.read((s) => s)) as ClientState;
  const entries = hashes.map((h) => state.queries.get(h)).filter((e): e is QueryEntry => !!e);
  if (entries.length === 0) return { changed: false, failed: false, ladderDelay: null, ladderHashes: new Set() };
  const table = listRefTable(env, state);
  const now = (yield fx.now()) as number;
  const chunks = planListRefPollChunks(
    entries.map((e) => ({ hash: e.def.hash, rows: e.remoteArray.length, lastPolledAt: opts.force ? 0 : (e.lastPolledAt ?? 0) })),
    { now }
  );
  const byHash = new Map(entries.map((e) => [e.def.hash, e]));
  const priority = opts.force ? 'normal' : 'low';
  const single = (e: QueryEntry) =>
    fx.remote.query(sql.singleSnapshotSelect(table), { in: e.def.id }, env.remoteTimeoutMs, priority);
  const requests = chunks.map((chunk) =>
    chunk.length === 1
      ? single(byHash.get(chunk[0])!)
      : fx.remote.query(sql.batchSnapshotSelect(table), { ins: chunk.map((h) => byHash.get(h)!.def.id) }, env.remoteTimeoutMs, priority)
  );
  const results = (yield fx.all(requests)) as Settled[];

  const snapshots = new Map<QueryHash, ListRefSnapshot>();
  let failed = false;
  const rereads: QueryEntry[] = [];
  chunks.forEach((chunk, i) => {
    const r = results[i];
    if (!ok(r)) {
      failed = true;
      return;
    }
    if (chunk.length === 1) {
      const snap = snapshotFromSingle(stmt(r.value, 0) as never, stmt(r.value, 1) as never, stmt(r.value, 2) as never);
      if (snap) snapshots.set(chunk[0], snap);
      else failed = true;
      return;
    }
    const hashById = new Map(chunk.map((h) => [encodeRecordId(byHash.get(h)!.def.id), h]));
    const edges = stmt(r.value, 0) as never[] | null;
    const counts = stmt(r.value, 1);
    if (!Array.isArray(edges) || counts === FAILED) {
      failed = true;
      return;
    }
    const batch = snapshotsFromBatch(edges, counts as never, hashById);
    // Two queries can share an id (`queriesOfRemoteIds`): each gets its answer.
    // The one left out read as a view with no rows and never changed again.
    for (const h of chunk) if (!batch.has(h)) batch.set(h, batch.get(hashById.get(encodeRecordId(byHash.get(h)!.def.id))!)!);
    const held = new Map(chunk.map((h) => [h, byHash.get(h)!.remoteArray.length]));
    const suspect = new Set(suspectHashes(batch, held, edges.length));
    for (const [h, snap] of batch) {
      if (suspect.has(h)) rereads.push(byHash.get(h)!);
      else snapshots.set(h, snap);
    }
  });
  if (rereads.length > 0) {
    const again = (yield fx.all(rereads.map(single))) as Settled[];
    again.forEach((r, i) => {
      if (!ok(r)) {
        failed = true;
        return;
      }
      const snap = snapshotFromSingle(stmt(r.value, 0) as never, stmt(r.value, 1) as never, stmt(r.value, 2) as never);
      if (snap) snapshots.set(rereads[i].def.hash, snap);
      else failed = true;
    });
  }

  let changed = false;
  const stillMaterializing: QueryHash[] = [];
  for (const [hash, snap] of snapshots) {
    const current = (yield fx.state.read((s) => s.queries.get(hash))) as QueryEntry | undefined;
    if (!current) continue;
    const primary = rebaseRead(snap.primary, byHash.get(hash)!.remoteArray, current.remoteArray);
    const metaChanged = current.serverState !== (snap.meta.present ? snap.meta.state : null);
    if (!recordVersionArraysEqual(primary, current.remoteArray) || metaChanged || current.lifecycle.phase === 'cold' || current.lifecycle.phase === 'cached') {
      const outcome = yield* applyMembership(hash, primary, snap.meta);
      if (outcome === 'applied') changed = true;
      if (outcome === 'ignored' && snap.meta.present && snap.meta.state === 'materializing') stillMaterializing.push(hash);
    }
    yield* applySubqueryChildren(hash, snap.subquery);
  }
  yield fx.state.update(R.compose(R.clearMembershipDirty([...snapshots.keys()]), R.stampPolled(snapshots.keys(), now)));

  // A view whose edges are still in flight: re-read on a short ladder rather
  // than waiting for a backed-off poll tick. The caller arms the shortest step
  // due across all still-materializing views.
  let ladderDelay: number | null = null;
  const ladderHashes = new Set<QueryHash>();
  for (const hash of stillMaterializing) {
    const attempt = (yield fx.state.read((s) => s.membershipReread.get(hash) ?? 0)) as number;
    if (attempt >= MATERIALIZING_REREAD_LADDER_MS.length) {
      yield fx.state.update(R.setMembershipReread(hash, null));
      continue;
    }
    const delay = MATERIALIZING_REREAD_LADDER_MS[attempt];
    ladderDelay = ladderDelay === null ? delay : Math.min(ladderDelay, delay);
    ladderHashes.add(hash);
    yield fx.state.update(R.compose(R.setMembershipReread(hash, attempt + 1), R.markMembershipDirty([hash])));
  }
  for (const hash of snapshots.keys()) {
    if (!stillMaterializing.includes(hash)) yield fx.state.update(R.setMembershipReread(hash, null));
  }
  yield fx.dispatch({ type: 'SyncOutcome', ok: !failed, error: failed ? 'membership read failed' : undefined });
  return { changed, failed, ladderDelay, ladderHashes };
}

/**
 * Arm the batched membership read `delayMs` from now, unless one is already
 * due sooner. Every arm goes through here, so the `'membership'` timer only
 * ever moves earlier.
 *
 * `timer.set` replaces a pending timer. Arming blindly let a burst of events
 * push the read out for as long as the burst lasted (on a busy `_00_list_ref`
 * table the read never ran). Arming only on the dirty set's empty -> non-empty
 * edge fixed that but let a long `materializing` ladder step (up to 1.5 s) hold
 * up every later arm, including the LIVE event saying that view's edges had
 * landed. Keeping the deadline in state gives both: never later, never longer
 * than needed.
 *
 * While a read runs, its deadline is in the past and every arm is skipped. Each
 * arm site leaves its hash in `membershipDirty` first, so the read's tail in
 * {@link readDirtyMembership} picks it up: one read per window still holds.
 */
export function* armMembershipRead(delayMs: number): Saga<void> {
  const dueAt = (yield fx.state.read((s) => s.membershipDueAt)) as number | null;
  const now = (yield fx.now()) as number;
  const target = now + delayMs;
  if (dueAt !== null && dueAt <= target && now - dueAt < MEMBERSHIP_DUE_STALE_MS) return;
  yield fx.state.update(R.setMembershipDueAt(target));
  yield fx.timer.set('membership', delayMs, { type: 'ReadDirtyMembership' });
}

/**
 * LIVE handler: mark dirty and coalesce into one batched re-read.
 *
 * Leading edge: when none of these queries was read within the last
 * {@link MEMBERSHIP_COALESCE_MS}, the read goes out after the short
 * {@link MEMBERSHIP_LEADING_MS} instead of waiting the whole window. A lone
 * remote edit is the common case, and the full window sat in front of every
 * one of them. A burst never pushes the read out: see {@link armMembershipRead}.
 */
export function* markMembershipDirty(hashes: QueryHash[]): Saga<void> {
  const lastRead = (yield fx.state.read((s) =>
    hashes.reduce((at, h) => Math.max(at, s.queries.get(h)?.lastPolledAt ?? 0), 0)
  )) as number;
  yield fx.state.update(R.markMembershipDirty(hashes));
  const now = (yield fx.now()) as number;
  yield* armMembershipRead(Math.max(MEMBERSHIP_LEADING_MS, lastRead + MEMBERSHIP_COALESCE_MS - now));
}

export function* readDirtyMembership(env: SagaEnv): Saga<void> {
  // The timer fired, so `membershipDueAt` is in the past and holds every other
  // arm off until the tail below. `finally`: a read that throws must not leave
  // it behind, or nothing would arm again until it went stale.
  let outcome: MembershipReadOutcome | null = null;
  try {
    const dirty = (yield fx.state.read((s) => [...s.membershipDirty])) as QueryHash[];
    if (dirty.length === 0) return;
    outcome = yield* readMembershipInternal(env, dirty, { force: true });
  } finally {
    yield fx.state.update(R.setMembershipDueAt(null));
  }
  const { ladderDelay, ladderHashes } = outcome;
  // Dirt that arrived while the read was in flight, or a hash the read could
  // not answer, holds the set non-empty and gets the coalesce window. A hash
  // dirty only because its ladder re-marked it waits for its ladder step: the
  // window would burn the whole ladder in ~250 ms and strand a slow publish on
  // the backed-off poll.
  const otherDirt = (yield fx.state.read((s) => [...s.membershipDirty].some((h) => !ladderHashes.has(h)))) as boolean;
  const delay = otherDirt ? Math.min(ladderDelay ?? MEMBERSHIP_COALESCE_MS, MEMBERSHIP_COALESCE_MS) : ladderDelay;
  if (delay !== null) yield* armMembershipRead(delay);
}
