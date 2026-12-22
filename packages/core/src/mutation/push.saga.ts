import type { Saga } from '../kernel/saga';
import type { StatementResult } from '../kernel/effects';
import { fx } from '../kernel/effects';
import { ACK_GRACE_MS, backoffMs } from '../kernel/constants';
import { NO_BASE, type ClientState, type OutboxItem } from '../state/client-state';
import * as R from '../state/reducers';
import { hasPendingWrite, isNamedAbove } from '../state/selectors';
import { classifySyncError } from '../utils/error-classification';
import type { SagaEnv } from '../query/env';
import { columnsFor } from '../query/env';
import { parseRecordIdString } from '../utils/index';
import { surql } from '../utils/surql';
import { mutationOwnerTabId } from './mutation-id';
import {
  buildFailedRow,
  deletePendingRow,
  hydrateRowData,
  isClientAckError,
  isSpliced,
  loadPendingRows,
  moveToFailedTx,
  parsePendingRow,
  parseStoredRecordId,
  planRevert,
  remoteBatch,
  toOutboxItem,
  updateProbes,
  BATCH_SKIPPED,
  FAILED_TABLE,
  type PendingMutationRow,
  type UpdateProbe,
} from './rows';
import { SPLICE_BASE } from './text-splice';

/**
 * Boot / bucket switch / leader takeover: mirror the outbox table into state.
 * Rows that can never be replayed (a create without its payload) go straight
 * to the tray. Debounced patches a dead page left in `_00_pending_writes` are
 * adopted next.
 *
 * Every row is in doubt (`toOutboxItem`): another session may have sent it.
 * Not so with `reload`, a leader picking up what a follower queued: only the
 * leader sends, so a row it already holds keeps its flag and a row it has not
 * seen was never sent. Marked in doubt, such a row would have no trusted base
 * (`settleUpdateVersion`) and every follower UPDATE would cost a refetch.
 */
export function* loadOutbox(env: SagaEnv, opts: { reload?: boolean } = {}): Saga<void> {
  const res = (yield fx.local.query(loadPendingRows())) as unknown[];
  const raw = Array.isArray(res?.[0]) ? (res[0] as unknown[]) : [];
  const items: OutboxItem[] = [];
  const unreplayable: Array<Record<string, unknown>> = [];
  for (const row of raw) {
    const parsed = parsePendingRow(row);
    if (parsed) items.push(toOutboxItem(parsed));
    else if (row && typeof row === 'object') unreplayable.push(row as Record<string, unknown>);
  }
  // The flags are read in the same step that replaces the outbox, so a drain
  // marking rows in doubt meanwhile is never undone.
  yield fx.state.update((s) => {
    if (!opts.reload) return R.outboxReplace(items)(s);
    const inDoubt = new Set(s.outbox.filter((i) => i.inDoubt).map((i) => i.id));
    return R.outboxReplace(items.map(({ inDoubt: _loaded, ...item }) => (inDoubt.has(item.id) ? { ...item, inDoubt: true } : item)))(s);
  });
  for (const row of unreplayable) {
    const stub: PendingMutationRow = {
      id: String(row.id ?? ''),
      mutationType: (row.mutationType as PendingMutationRow['mutationType']) ?? 'create',
      recordId: String(row.recordId ?? ''),
      tableName: String(row.tableName ?? String(row.recordId ?? '').split(':')[0]),
      createdAt: 0,
      v: 1,
    };
    yield* rollback(env, stub, { message: 'pending mutation is not replayable', kind: 'unreplayable' });
  }
  yield* refreshFailedCount();
  if (items.length > 0) yield fx.dispatch({ type: 'Drain' });
  yield fx.dispatch({ type: 'AdoptPendingWrites' });
}

export function* refreshFailedCount(): Saga<void> {
  try {
    const res = (yield fx.local.query(`SELECT count() FROM ${FAILED_TABLE} GROUP ALL`)) as unknown[];
    const row = Array.isArray(res?.[0]) ? (res[0] as Array<{ count?: number }>)[0] : undefined;
    yield fx.state.update(R.setFailedCount(typeof row?.count === 'number' ? row.count : 0));
  } catch {
    // The tray table may not exist yet on a fresh store; the count stays as is.
  }
}

const ERR = (r: StatementResult | undefined): string | null => (r && r.status === 'ERR' ? r.error : null);

/**
 * A CRDT edit-log row (`<table>__crdt_log`) is written once and never changes,
 * so a CREATE retried after its first attempt committed (and only the answer
 * was lost) finds it already there: that is a success, not a rejection.
 * `remoteBatch` already makes such a CREATE a no-op on the server; this covers
 * a row the user may create but not read back, where that check cannot see it.
 */
const isRepeatedLogCreate = (row: { mutationType: string; tableName: string }, err: string): boolean =>
  row.mutationType === 'create' && row.tableName.endsWith('__crdt_log') && /already exists/i.test(err);

/**
 * Drain the outbox: one serial lane, FIFO, up to `outboxBatchSize` statements
 * per request, per-statement outcome. Accepted rows are acked (they stay in
 * the overlay until membership names them), rejected rows are rolled back,
 * a transport failure leaves the unsent tail queued behind a backoff timer.
 * The server stops a batch at its first failed statement (`remoteBatch`), so
 * the rows after a rejection are sent again at once, and a re-sent row behind
 * a retryable failure never ran before, so it cannot read "already exists".
 *
 * A request that throws a transport error (the push timeout, a dropped
 * socket) may still have committed on the server, and so may one sent by a
 * session that died before its answer. Those rows are marked in doubt
 * (`OutboxItem.inDoubt`, every row loaded from the store is), and their
 * re-sent CREATE accepts the row already on the server when it holds what the
 * CREATE would write, instead of failing "already exists" and rolling back a
 * write the server kept.
 */
export function* drain(env: SagaEnv): Saga<void> {
  /** Rows whose splice the server refused, for its base (`SPLICE_BASE`) or anything else: they go again whole. */
  const whole = new Set<string>();
  for (;;) {
    const state = (yield fx.state.read((s) => s)) as ClientState;
    if (state.tabRole === 'follower') return;
    const batch = state.outbox.filter((i) => i.status === 'pending').slice(0, env.outboxBatchSize);
    if (batch.length === 0) return;
    const rowsRes = (yield fx.local.query('SELECT * FROM $ids', { ids: batch.map((i) => parseStoredRecordId(i.id)) })) as unknown[];
    const rawRows = Array.isArray(rowsRes?.[0]) ? (rowsRes[0] as unknown[]) : [];
    const byId = new Map<string, PendingMutationRow>();
    for (const raw of rawRows) {
      const parsed = parsePendingRow(raw);
      if (parsed) byId.set(parsed.id, parsed);
    }
    const rows: PendingMutationRow[] = [];
    for (const item of batch) {
      const row = byId.get(item.id);
      if (row) rows.push(hydrateRowData(row, columnsFor(env, row.tableName)));
      else yield fx.state.update(R.outboxRemove(item.id)); // row already gone from the store
    }
    if (rows.length === 0) continue;

    const inDoubt = new Set(batch.filter((i) => i.inDoubt).map((i) => i.id));
    const acks = state.userId !== null && !state.clientAcksUnsupported;
    const req = remoteBatch(rows, inDoubt, acks, whole);
    let results: StatementResult[];
    try {
      const raw = (yield fx.remote.query(req.sql, req.vars, env.pushTimeoutMs, 'high')) as unknown;
      // A response without statement results is a transport fault: every
      // row stays queued, in doubt (handled as `!r` below).
      results = Array.isArray(raw) ? (raw as StatementResult[]) : [];
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (acks && isClientAckError(message)) {
        // Nothing ran; the next round sends the batch again without acks.
        yield* acksUnsupported(message);
        continue;
      }
      if (classifySyncError(error) === 'application') {
        // Before anything else the splices are taken out: they are a way to
        // say the write, not the write.
        const spliced = rows.filter((_, i) => isSpliced(req, i));
        if (spliced.length > 0) {
          for (const row of spliced) whole.add(row.id);
          continue;
        }
        // The whole request was rejected before any statement ran: treat the
        // head as rejected, keep the rest for the next round.
        yield* rollback(env, rows[0], { message: error instanceof Error ? error.message : String(error), kind: 'application' });
        yield fx.dispatch({ type: 'SyncOutcome', ok: false, error });
        continue;
      }
      // No answer: the server may have committed any prefix of the batch.
      const attempts = batch.find((i) => i.id === rows[0].id)!.attempts;
      yield fx.state.update(R.compose(R.outboxMarkInDoubt(rows.map((row) => row.id)), R.outboxBumpAttempts(rows[0].id)));
      yield fx.dispatch({ type: 'SyncOutcome', ok: false, error });
      yield fx.timer.set('outbox', backoffMs(attempts), { type: 'Drain' });
      return;
    }

    const now = (yield fx.now()) as number;
    const probes = updateProbes(results, rows.length);
    let refetch = false;
    let cutAt: number | null = null;
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i];
      const r = results[i];
      if (!r) {
        // Statements after a transport-level cut: no answer says whether
        // they ran, so they are in doubt.
        yield fx.state.update(R.outboxMarkInDoubt(rows.slice(i).map((unanswered) => unanswered.id)));
        cutAt = i;
        break;
      }
      const err = ERR(r);
      if (err === null || isRepeatedLogCreate(row, err)) {
        const del = deletePendingRow(row.id);
        try {
          yield fx.local.query(del.sql, del.vars);
        } catch (error) {
          yield fx.emit({ type: 'log', level: 'error', message: 'outbox row delete failed after a successful push', data: { id: row.id, error } });
        }
        const probe = probes[i];
        yield fx.state.update(R.outboxAck(row.id, now, probe?.after ?? null));
        const uncontested = yield* wasUncontested(row, probe, inDoubt.has(row.id));
        const outcome = { mutationId: row.id, recordId: row.recordId, eventType: row.mutationType, ...(uncontested ? { uncontested } : {}) };
        yield fx.emit({ type: 'mutation:settled', ...outcome });
        yield fx.emit({ type: 'tabs:broadcast', message: { type: 'mutation-settled', ...outcome } });
        if (probe) {
          if (yield* settleUpdateVersion(row, probe, inDoubt.has(row.id))) refetch = true;
        } else {
          // A CREATE or DELETE starts the record over: no UPDATE after it is
          // built on what an earlier one left. An UPDATE whose probe never
          // came leaves no trusted base.
          const keep = row.mutationType === 'update' && ((yield fx.state.read((s) => hasPendingWrite(s, row.recordId))) as boolean);
          yield fx.state.update(R.setUpdateBase(row.recordId, keep ? NO_BASE : null));
        }
        continue;
      }
      // An earlier statement in this batch was rejected (or was a repeated
      // log row), so this one never ran: the next round sends it again.
      if (err.includes(BATCH_SKIPPED)) break;
      // The server holds another text than this edit was made on. Nothing of
      // the row ran, and the next round sends it whole.
      if (err.includes(SPLICE_BASE) && !whole.has(row.id)) {
        whole.add(row.id);
        break;
      }
      // The server has no `_00_client`: nothing of this row ran, and the next
      // round sends it again without acks.
      if (acks && isClientAckError(err)) {
        yield* acksUnsupported(err);
        break;
      }
      if (classifySyncError(new Error(err)) === 'network') {
        cutAt = i;
        break;
      }
      // Refused for a reason that may lie in the splice alone (a limit, a
      // function the server was told not to run): the whole text decides.
      if (isSpliced(req, i)) {
        whole.add(row.id);
        break;
      }
      yield* rollback(env, row, { message: err, kind: 'application' });
    }
    if (refetch) yield fx.dispatch({ type: 'FetchRows' });
    yield fx.timer.set('ack-prune', ACK_GRACE_MS, { type: 'AckPrune' });
    yield fx.dispatch({ type: 'SyncOutcome', ok: cutAt === null, error: cutAt === null ? undefined : 'push interrupted' });
    if (cutAt !== null) {
      const cut = rows[cutAt];
      const attempts = batch.find((i) => i.id === cut.id)!.attempts;
      yield fx.state.update(R.outboxBumpAttempts(cut.id));
      yield fx.timer.set('outbox', backoffMs(attempts), { type: 'Drain' });
      return;
    }
  }
}

/** Push without `_00_client` acks from now on (see `remoteBatch`). */
function* acksUnsupported(message: string): Saga<void> {
  yield fx.state.update(R.markClientAcksUnsupported());
  yield fx.emit({
    type: 'log',
    level: 'warn',
    message: 'the server has no _00_client; pushing without acks (migrate the server schema)',
    data: { error: message },
  });
}

/** The version an UPDATE was built on, as {@link settleUpdateVersion} explains it. */
const baseOf = (row: PendingMutationRow, known: number | undefined): number | undefined => {
  const stored = row.beforeRecord?._00_rv;
  return known ?? (Number.isInteger(stored) ? (stored as number) : undefined);
};

/**
 * Whether the server is known to have built an acknowledged UPDATE on the very
 * version it was made on: nobody else's write of the row came in between, so
 * one that was made before it is still on its way.
 */
function* wasUncontested(row: PendingMutationRow, probe: UpdateProbe | null | undefined, inDoubt: boolean): Saga<boolean> {
  if (!probe || inDoubt || probe.exists === false || probe.before === null) return false;
  return baseOf(row, (yield fx.state.read((s) => s.updateBases.get(row.recordId))) as number | undefined) === probe.before;
}

/**
 * Settle what the client holds for a row after the server acknowledged an
 * UPDATE of it, from what the UPDATE read in its transaction (see
 * `UpdateProbe`). Answers whether a fetch is due.
 *
 * The write was built on `base`: the version the last acknowledged UPDATE of
 * the row left while writes of it stayed pending (`ClientState.updateBases`,
 * which outlives one drain), else the local row's `_00_rv` when the write was
 * made. An in-doubt row has no trusted base: an earlier attempt may have
 * committed, and a row loaded at boot carries the guesses of a run whose
 * bases are gone.
 * - The row was not there after the UPDATE (another client deleted it): the
 *   write changed nothing, and the guessed version may be the one a later
 *   re-create of the id gets. The row's `_00_rv` is reset to 0 and its held
 *   version dropped. No fetch: no membership names a missing row.
 * - The row was in doubt: an earlier attempt may have committed (with acks
 *   the server skipped this one and read no versions), or it was loaded at
 *   boot with a guess whose base is gone. Reset as above, and fetch.
 * - The server held another version (`before !== base`): another client
 *   wrote in between. The local body is not the server's at any version:
 *   reset as above, and fetch. A later write of the row, built on 0, lands
 *   here again until a fetch has brought the server's body.
 * - A body newer than the write landed under it before this answer came
 *   (`held > after`): the write was put over that body (`landChunk`) although
 *   the server has it the other way round. The held version comes down to
 *   `after`, and a fetch is due where membership names a higher one.
 * - The server built on `base`: the local body is the server's at `after`.
 *   Once no other write of the row is pending, the held version and the
 *   row's `_00_rv` come down to `after` where the client guessed higher: an
 *   UPDATE that changed nothing on the server left the ledger where it was,
 *   and a debounced write bumped the local row once per merge.
 *
 * Versions only ever come down here. A low one costs at most a fetch; a high
 * one hides a newer body for good. A leader relays the outcome so its
 * followers, which took the same guess from the write's `ingest`, settle
 * their own held version (the store, and so `_00_rv`, is shared).
 */
function* settleUpdateVersion(row: PendingMutationRow, probe: UpdateProbe, inDoubt: boolean): Saga<boolean> {
  const id = row.recordId;
  const [pending, known] = (yield fx.state.read((s) => [hasPendingWrite(s, id), s.updateBases.get(id)])) as [boolean, number | undefined];
  // What the next UPDATE of the row is built on, while one is pending.
  const setBase = (base: number) => fx.state.update(R.setUpdateBase(id, pending ? base : null));
  if (probe.exists === false) {
    yield setBase(NO_BASE);
    yield* dropGuess(id);
    return false;
  }
  if (inDoubt) {
    // A skipped in-doubt UPDATE (`remoteBatch` with acks) answers no versions.
    yield setBase(probe.after ?? NO_BASE);
    yield* dropGuess(id);
    return true;
  }
  const { before, after } = probe;
  if (before === null || after === null) {
    yield setBase(NO_BASE);
    return false;
  }
  const base = baseOf(row, known);
  yield setBase(after);
  if (base !== undefined && base !== before) {
    yield* dropGuess(id);
    return true;
  }
  // While another write is pending, that one's answer settles it.
  if (pending) return false;
  const [held, role] = (yield fx.state.read((s) => [s.versions.get(id), s.tabRole])) as [number | undefined, ClientState['tabRole']];
  const over = held !== undefined && held > after;
  if (base === undefined) {
    if (over) yield* dropGuess(id);
    return over;
  }
  const localRv = yield* readLocalRv(id);
  if (localRv !== null && localRv > after) yield* setLocalRv(id, after);
  if (over) yield fx.state.update(R.setVersions([[id, after]]));
  if (role === 'leader') yield fx.emit({ type: 'tabs:broadcast', message: { type: 'version-settled', recordId: id, version: after } });
  // Only a guess that was too high, or a newer body under the write? The
  // membership of that body is known already and will not say it again.
  return over && ((yield fx.state.read((s) => isNamedAbove(s, id, after))) as boolean);
}

/**
 * The local body is not the server's at any version: reset the row's `_00_rv`
 * to 0, drop the held version, and have a leader's followers drop theirs.
 */
function* dropGuess(id: string): Saga<void> {
  const localRv = yield* readLocalRv(id);
  if (localRv !== null && localRv !== 0) yield* setLocalRv(id, 0);
  const role = (yield fx.state.read((s) => s.tabRole)) as ClientState['tabRole'];
  yield fx.state.update(R.deleteVersions([id]));
  if (role === 'leader') yield fx.emit({ type: 'tabs:broadcast', message: { type: 'version-settled', recordId: id, version: null } });
}

/** The stored row's `_00_rv` (0 when it carries none), or null when the row is not stored. */
function* readLocalRv(id: string): Saga<number | null> {
  const res = (yield fx.local.query('SELECT * FROM ONLY $id', { id: parseRecordIdString(id) })) as Array<{ _00_rv?: unknown } | null | undefined>;
  const row = res[0];
  if (!row) return null;
  return typeof row._00_rv === 'number' ? row._00_rv : 0;
}

/** Correct the stored row's `_00_rv`; a failure is logged, the push already stands. */
function* setLocalRv(id: string, rv: number): Saga<void> {
  try {
    const tx = surql.seal<unknown>(surql.tx([surql.updateMerge('id', 'patch')]));
    yield fx.local.execute(tx, { id: parseRecordIdString(id), patch: { _00_rv: rv } });
  } catch (error) {
    yield fx.emit({ type: 'log', level: 'warn', message: "could not correct a row's version after a push", data: { id, error } });
  }
}

/**
 * Undo one rejected mutation. Order matters: the tray row is written and the
 * pending row deleted in ONE transaction before any local revert, so a crash
 * mid-way leaves the mutation in the tray, never silently re-applied.
 */
export function* rollback(
  env: SagaEnv,
  row: PendingMutationRow,
  error: { message: string; kind: 'application' | 'unreplayable' }
): Saga<void> {
  const attempts = ((yield fx.state.read((s) => s.outbox.find((i) => i.id === row.id)?.attempts)) as number | undefined) ?? 0;
  const now = (yield fx.now()) as number;
  let before: Record<string, unknown> | null = row.beforeRecord ?? null;
  if (row.beforeRecord === undefined && row.mutationType !== 'create') {
    // Legacy row: nothing captured locally, ask the server for the row.
    try {
      const res = (yield fx.remote.query('SELECT * FROM ONLY $id', { id: parseStoredRecordId(row.recordId) }, env.remoteTimeoutMs)) as StatementResult[];
      const r = res?.[0];
      before = r && r.status === 'OK' && r.result && typeof r.result === 'object' ? (r.result as Record<string, unknown>) : null;
    } catch {
      before = null;
    }
  }
  const plan = planRevert(row, before);
  const failed = buildFailedRow(row, error, before, attempts, now, plan.revert);
  const move = moveToFailedTx(failed);
  try {
    yield fx.local.execute(move.query, move.vars);
  } catch (err) {
    yield fx.emit({ type: 'log', level: 'error', message: 'failed to move a rejected mutation to the tray', data: { id: row.id, err } });
  }
  yield fx.state.update(R.compose(R.outboxRemove(row.id), R.setFailedCount((yield fx.state.read((s) => s.failedCount)) as number + 1)));
  if (plan.tx) {
    try {
      yield fx.local.execute(plan.tx.query, plan.tx.vars);
    } catch (err) {
      yield fx.emit({ type: 'log', level: 'error', message: 'local revert failed', data: { id: row.id, err } });
    }
  }
  try {
    yield fx.ssp.ingest([plan.circuit]);
  } catch (err) {
    yield fx.emit({ type: 'log', level: 'warn', message: 'circuit revert failed', data: { id: row.id, err } });
  }
  const roleNow = (yield fx.state.read((s) => s.tabRole)) as ClientState['tabRole'];
  if (roleNow !== 'solo') yield fx.emit({ type: 'tabs:broadcast', message: { type: 'ingest', records: [plan.circuit] } });
  if (plan.circuit.op === 'DELETE') yield fx.state.update(R.deleteVersions([row.recordId]));
  else if (before && typeof before._00_rv === 'number') yield fx.state.update(R.setVersions([[row.recordId, before._00_rv]]));
  yield fx.state.update(R.markTableDirty(row.tableName));
  // The revert can leave a stale body, or none, under an id the server holds
  // (a rejected create of an id another client won): with the version
  // dropped or lowered, the fetcher pulls the server's row.
  yield fx.dispatch({ type: 'FetchRows' });
  const rolledBack = { type: 'mutation-rolled-back', mutationId: row.id, recordId: row.recordId, eventType: row.mutationType, error: error.message };
  yield fx.emit({ type: 'mutation:rolled-back', mutationId: row.id, recordId: row.recordId, eventType: row.mutationType, error: error.message });
  const [tabId, role] = (yield fx.state.read((s) => [s.tabId, s.tabRole])) as [string, ClientState['tabRole']];
  const owner = mutationOwnerTabId(row.id);
  if (role === 'leader' && owner && owner !== tabId) yield fx.emit({ type: 'tabs:sendTo', tabId: owner, message: rolledBack });
  const count = (yield fx.state.read((s) => s.failedCount)) as number;
  yield fx.emit({ type: 'tray:changed', count });
  if (role === 'leader') yield fx.emit({ type: 'tabs:broadcast', message: { type: 'failed-mutations-changed', count } });
}
