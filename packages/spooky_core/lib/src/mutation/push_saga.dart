import '../kernel/constants.dart';
import '../kernel/effects.dart';
import '../kernel/events.dart';
import '../kernel/saga.dart';
import '../query/env.dart';
import '../state/client_state.dart';
import '../state/reducers.dart' as r;
import '../state/selectors.dart' show isNamedAbove;
import '../types.dart';
import '../utils/error_classification.dart';
import '../utils/record_id_utils.dart';
import 'mutation_id.dart' show pendingTable;
import 'rows.dart';
import 'text_splice.dart' show spliceBase;

/// Boot or bucket switch: mirror the outbox table into state. Rows that can
/// never be replayed (a create without its payload) go straight to the tray.
Future<void> loadOutbox(Ctx ctx, SagaEnv env) async {
  final raw = await ctx(Fx.localGetAll(pendingTable));
  final replayable = <PendingMutationRow>[];
  final unreplayable = <Map<String, dynamic>>[];
  for (final row in raw) {
    final parsed = parsePendingRow(row);
    if (parsed != null) {
      replayable.add(parsed);
    } else {
      unreplayable.add(row);
    }
  }
  // Drain order is id order, which is mint order.
  final items = [for (final row in sortPendingRows(replayable)) toOutboxItem(row)];
  await ctx(Fx.stateUpdate(r.outboxReplace(items)));
  for (final row in unreplayable) {
    final recordId = (row['recordId'] ?? '').toString();
    await rollback(
      ctx,
      env,
      PendingMutationRow(
        id: (row['id'] ?? '').toString(),
        mutationType: MutationEventType.create,
        recordId: recordId,
        tableName: (row['tableName'] ?? extractTablePart(recordId)).toString(),
        createdAt: 0,
        v: 1,
      ),
      const FailedMutationError(
        message: 'pending mutation is not replayable',
        kind: FailedErrorKind.unreplayable,
      ),
    );
  }
  await refreshFailedCount(ctx);
  if (items.isNotEmpty) await ctx(Fx.dispatch(const Drain()));
}

Future<void> refreshFailedCount(Ctx ctx) async {
  try {
    final rows = await ctx(Fx.localGetAll(failedTable));
    await ctx(Fx.stateUpdate(r.setFailedCount(rows.length)));
  } catch (_) {
    // The tray table may not exist yet on a fresh store; the count stays as is.
  }
}

/// Drain the outbox: one serial lane, FIFO, up to [SagaEnv.outboxBatchSize]
/// statements per request, per-statement outcome. Accepted rows are acked (they
/// stay in the overlay until membership names them), rejected rows are rolled
/// back, a transport failure leaves the unsent tail queued behind a backoff
/// timer. The server stops a batch at its first failed statement
/// ([remoteBatch]), so the rows after a rejection are sent again at once, and
/// a re-sent row behind a retryable failure never ran before, so it cannot
/// read "already exists".
///
/// A request that throws a transport error (the push timeout, a dropped
/// socket) may still have committed on the server, and so may one sent by a
/// run that died before its answer. Those rows are marked in doubt
/// ([OutboxItem.inDoubt], every row loaded from the store is), and their
/// re-sent CREATE accepts the row already on the server when it holds what
/// the CREATE would write, instead of failing "already exists" and rolling
/// back a write the server kept.
Future<void> drain(Ctx ctx, SagaEnv env) async {
  // A client with no endpoint has nothing to push to. Draining anyway would
  // fail every statement in a way the classifier reads as a rejection, and a
  // rejection rolls the write back: the local-first write would delete itself.
  if (!env.hasRemote) return;
  // Rows whose splice the server refused, for its base ([spliceBase]) or
  // anything else: they go again whole.
  final whole = <String>{};
  for (;;) {
    final state = await ctx(Fx.stateRead((s) => s));
    final pending =
        state.outbox.where((i) => i.status == OutboxStatus.pending).toList();
    final batch = pending.take(env.outboxBatchSize).toList();
    if (batch.isEmpty) return;

    final rows = <PendingMutationRow>[];
    for (final item in batch) {
      final raw = await ctx(Fx.localGet(pendingTable, item.id));
      final parsed = raw == null ? null : parsePendingRow(raw);
      if (parsed == null) {
        // The row is already gone from the store.
        await ctx(Fx.stateUpdate(r.outboxRemove(item.id)));
        continue;
      }
      rows.add(hydrateRowData(parsed, columnsFor(env, parsed.tableName)));
    }
    if (rows.isEmpty) continue;

    final inDoubt = {
      for (final i in batch)
        if (i.inDoubt) i.id
    };
    final acks = state.userId != null && !state.clientAcksUnsupported;
    final req = remoteBatch(rows,
        inDoubt: inDoubt, acks: acks, whole: whole);
    List<StatementResult> results;
    try {
      results = await ctx(Fx.remoteWrite(req.sql,
          vars: req.vars, timeoutMs: env.pushTimeoutMs));
    } catch (error) {
      if (acks && isClientAckError(error.toString())) {
        await _acksUnsupported(ctx, error.toString());
        continue;
      }
      if (classifySyncError(error) == 'application') {
        // Before anything else the splices are taken out: they are a way to
        // say the write, not the write.
        final spliced = [
          for (var i = 0; i < rows.length; i++)
            if (isSpliced(req.vars, i)) rows[i].id
        ];
        if (spliced.isNotEmpty) {
          whole.addAll(spliced);
          continue;
        }
        // The whole request was rejected before any statement ran: treat the
        // head as rejected and keep the rest for the next round.
        await rollback(
          ctx,
          env,
          rows.first,
          FailedMutationError(
              message: error.toString(), kind: FailedErrorKind.application),
        );
        await ctx(Fx.dispatch(SyncOutcome(false, error)));
        continue;
      }
      // No answer: the server may have committed any prefix of the batch.
      final attempts =
          batch.firstWhere((i) => i.id == rows.first.id).attempts;
      await ctx(Fx.stateUpdate(r.compose([
        r.outboxMarkInDoubt(rows.map((row) => row.id)),
        r.outboxBumpAttempts(rows.first.id),
      ])));
      await ctx(Fx.dispatch(SyncOutcome(false, error)));
      await ctx(Fx.timerSet('outbox', backoffMs(attempts), const Drain()));
      return;
    }

    final now = await ctx(Fx.now());
    final probes = updateProbes(results, rows.length);
    var refetch = false;
    int? cutAt;
    for (var i = 0; i < rows.length; i++) {
      final row = rows[i];
      final res = i < results.length ? results[i] : null;
      if (res == null) {
        // Statements after a transport-level cut: no answer says whether
        // they ran, so they are in doubt.
        await ctx(Fx.stateUpdate(r.outboxMarkInDoubt(
            rows.skip(i).map((unanswered) => unanswered.id))));
        cutAt = i;
        break;
      }
      if (res.isOk) {
        try {
          await ctx(Fx.localTx([deletePendingRow(row.id)]));
        } catch (error) {
          await ctx(Fx.log(
              LogLevel.error,
              'outbox row delete failed after a successful push',
              {'id': row.id, 'error': error}));
        }
        final probe = probes[i];
        await ctx(Fx.stateUpdate(r.outboxAck(row.id, now, probe?.after)));
        await ctx(Fx.emit(MutationSettledEvent(
          mutationId: row.id,
          recordId: row.recordId,
          eventType: row.mutationType,
          uncontested:
              await _wasUncontested(ctx, row, probe, inDoubt.contains(row.id)),
        )));
        if (probe != null) {
          if (await _settleUpdateVersion(
              ctx, row, probe, inDoubt.contains(row.id))) {
            refetch = true;
          }
        } else {
          // A CREATE or DELETE starts the record over: no UPDATE after it is
          // built on what an earlier one left. An UPDATE whose probe never
          // came leaves no trusted base.
          await ctx(Fx.stateUpdate((s) => r.setUpdateBase(
              row.recordId,
              row.mutationType == MutationEventType.update &&
                      _hasPendingWrite(s, row.recordId)
                  ? noBase
                  : null)(s)));
        }
        continue;
      }
      // An earlier statement in this batch was rejected, so this one never
      // ran: the next round sends it again.
      if (res.error?.contains(batchSkipped) ?? false) break;
      // The server holds another text than this edit was made on. Nothing of
      // the row ran, and the next round sends it whole.
      if ((res.error?.contains(spliceBase) ?? false) && whole.add(row.id)) {
        break;
      }
      // The server has no `_00_client`: nothing of this row ran, and the next
      // round sends it again without acks.
      if (acks && isClientAckError(res.error ?? '')) {
        await _acksUnsupported(ctx, res.error!);
        break;
      }
      if (classifySyncError(res.error) == 'network') {
        cutAt = i;
        break;
      }
      // Refused for a reason that may lie in the splice alone (a limit, a
      // function the server was told not to run): the whole text decides.
      if (isSpliced(req.vars, i)) {
        whole.add(row.id);
        break;
      }
      await rollback(
        ctx,
        env,
        row,
        FailedMutationError(
            message: res.error ?? 'unknown', kind: FailedErrorKind.application),
      );
    }
    if (refetch) await ctx(Fx.dispatch(const FetchRows()));
    await ctx(Fx.timerSet('ack-prune', ackGraceMs, const AckPrune()));
    await ctx(Fx.dispatch(
        SyncOutcome(cutAt == null, cutAt == null ? null : 'push interrupted')));
    if (cutAt != null) {
      final cut = rows[cutAt];
      final attempts = batch.firstWhere((i) => i.id == cut.id).attempts;
      await ctx(Fx.stateUpdate(r.outboxBumpAttempts(cut.id)));
      await ctx(Fx.timerSet('outbox', backoffMs(attempts), const Drain()));
      return;
    }
  }
}

/// Push without `_00_client` acks from now on (see [remoteBatch]).
Future<void> _acksUnsupported(Ctx ctx, String message) async {
  await ctx(Fx.stateUpdate(r.markClientAcksUnsupported()));
  await ctx(Fx.log(
      LogLevel.warn,
      'the server has no _00_client; pushing without acks '
      '(migrate the server schema)',
      {'error': message}));
}

/// Whether a write of [id] is still to reach the server: a pending outbox item
/// or a debounced patch not flushed yet.
bool _hasPendingWrite(ClientState s, String id) =>
    s.outbox.any((o) => o.status == OutboxStatus.pending && o.recordId == id) ||
    s.pendingWrites.values.any((w) => w.recordId == id);

/// The version an UPDATE was built on, as [_settleUpdateVersion] explains it.
Future<int?> _baseOf(Ctx ctx, PendingMutationRow row) async =>
    await ctx(Fx.stateRead((s) => s.updateBases[row.recordId])) ??
    numInt(row.beforeRecord?['_00_rv']);

/// Whether the server is known to have built an acknowledged UPDATE on the
/// very version it was made on: nobody else's write of the row came in
/// between, so one that was made before it is still on its way.
Future<bool> _wasUncontested(Ctx ctx, PendingMutationRow row,
    UpdateProbe? probe, bool inDoubt) async {
  if (probe == null || inDoubt || probe.exists == false) return false;
  return probe.before != null && await _baseOf(ctx, row) == probe.before;
}

/// Settle what the client holds for a row after the server acknowledged an
/// UPDATE of it, from what the UPDATE read in its transaction (see
/// [UpdateProbe]). Answers whether a fetch is due.
///
/// The write was built on `base`: the version the last acknowledged UPDATE of
/// the row left while writes of it stayed pending ([ClientState.updateBases]),
/// else the local row's `_00_rv` when the write was made. An in-doubt row has
/// no trusted base: an earlier attempt may have committed, and a row loaded at
/// boot carries the guesses of a run whose bases are gone.
/// - The row was not there after the UPDATE (another client deleted it): the
///   write changed nothing, and the guessed version may be the one a later
///   re-create of the id gets. The row's `_00_rv` is reset to 0 and its held
///   version dropped. No fetch: no membership names a missing row.
/// - The server held another version (`before != base`): another client wrote
///   in between, or an earlier attempt of this one already committed. The
///   local body is not the server's at any version: reset as above, and fetch.
///   A later write of the row, built on 0, lands here again until a fetch has
///   brought the server's body.
/// - A body newer than the write landed under it before this answer came
///   (`held > after`): the write was put over that body (`landChunk`) although
///   the server has it the other way round. The held version comes down to
///   `after`, and a fetch is due where membership names a higher one.
/// - The server built on `base`: the local body is the server's at `after`.
///   Once no other write of the row is pending, the held version and the
///   row's `_00_rv` come down to `after` where the client guessed higher: an
///   UPDATE that changed nothing on the server left the ledger where it was,
///   and a debounced write bumped the local row once per merge.
///
/// Versions only ever come down here. A low one costs at most a fetch; a high
/// one hides a newer body for good.
Future<bool> _settleUpdateVersion(
  Ctx ctx,
  PendingMutationRow row,
  UpdateProbe probe,
  bool inDoubt,
) async {
  final id = row.recordId;
  final table = row.tableName;
  final pending = await ctx(Fx.stateRead((s) => _hasPendingWrite(s, id)));
  // What the next UPDATE of the row is built on, while one is pending.
  Future<void> setBase(int? base) async {
    await ctx(Fx.stateUpdate(r.setUpdateBase(id, pending ? base : null)));
  }

  Future<int?> localRv() async {
    final local = await ctx(Fx.localGet(table, id));
    return local == null ? null : (numInt(local['_00_rv']) ?? 0);
  }

  Future<void> setRv(int rv) async {
    try {
      await ctx(Fx.localTx(
          [PutOp(table, id, {'_00_rv': rv}, mode: WriteMode.merge)]));
    } catch (error) {
      await ctx(Fx.log(
          LogLevel.warn,
          "could not correct a row's version after a push",
          {'id': id, 'error': error}));
    }
  }

  Future<void> forget() async {
    final rv = await localRv();
    if (rv != null && rv != 0) await setRv(0);
    await ctx(Fx.stateUpdate(r.deleteVersions([id])));
  }

  if (probe.exists == false) {
    await setBase(noBase);
    await forget();
    return false;
  }
  // An in-doubt row has no trusted base, and one the server skipped as
  // already applied answers no versions at all.
  if (inDoubt) {
    await setBase(probe.after ?? noBase);
    await forget();
    return true;
  }
  final before = probe.before;
  final after = probe.after;
  if (before == null || after == null) {
    await setBase(noBase);
    return false;
  }
  final base = await _baseOf(ctx, row);
  await setBase(after);
  if (base != null && base != before) {
    await forget();
    return true;
  }
  // While another write is pending, that one's answer settles it.
  if (pending) return false;
  final held = await ctx(Fx.stateRead((s) => s.versions[id]));
  final over = held != null && held > after;
  if (base == null) {
    if (over) await forget();
    return over;
  }
  final rv = await localRv();
  if (rv != null && rv > after) await setRv(after);
  if (!over) return false;
  await ctx(Fx.stateUpdate(r.setVersions([(id, after)])));
  // Only a guess that was too high, or a newer body under the write? The
  // membership of that body is known already and will not say it again.
  return ctx(Fx.stateRead((s) => isNamedAbove(s, id, after)));
}

/// Undo one rejected mutation. Order matters: the tray row is written and the
/// pending row deleted in ONE transaction before any local revert, so a crash
/// mid-way leaves the mutation in the tray, never silently re-applied.
Future<void> rollback(
  Ctx ctx,
  SagaEnv env,
  PendingMutationRow row,
  FailedMutationError error,
) async {
  final attempts = await ctx(Fx.stateRead((s) {
    for (final i in s.outbox) {
      if (i.id == row.id) return i.attempts;
    }
    return 0;
  }));
  final now = await ctx(Fx.now());
  var before = row.beforeRecord;
  if (before == null && row.mutationType != MutationEventType.create) {
    // Legacy row: nothing captured locally, so ask the server for it.
    try {
      final res = await ctx(Fx.remoteQuery('SELECT * FROM ONLY \$id',
          vars: {'id': parseRecordIdString(row.recordId)},
          timeoutMs: env.remoteTimeoutMs));
      final first = res.isEmpty ? null : res.first;
      before = first != null && first.isOk && first.result is Map
          ? Map<String, dynamic>.from(first.result as Map)
          : null;
    } catch (_) {
      before = null;
    }
  }
  final plan = planRevert(row, before);
  final failed =
      buildFailedRow(row, error, before, attempts, now, plan.revert);
  try {
    await ctx(Fx.localTx(moveToFailedTx(failed)));
  } catch (e) {
    await ctx(Fx.log(LogLevel.error,
        'failed to move a rejected mutation to the tray', {'id': row.id, 'error': e}));
  }
  final failedCount = await ctx(Fx.stateRead((s) => s.failedCount));
  await ctx(Fx.stateUpdate(r.compose([
    r.outboxRemove(row.id),
    r.setFailedCount(failedCount + 1),
  ])));
  if (plan.ops.isNotEmpty) {
    try {
      await ctx(Fx.localTx(plan.ops));
    } catch (e) {
      await ctx(Fx.log(
          LogLevel.error, 'local revert failed', {'id': row.id, 'error': e}));
    }
  }
  try {
    await ctx(Fx.sspIngest([plan.circuit]));
  } catch (e) {
    await ctx(Fx.log(
        LogLevel.warn, 'circuit revert failed', {'id': row.id, 'error': e}));
  }
  if (plan.circuit.op.name == 'delete') {
    await ctx(Fx.stateUpdate(r.deleteVersions([row.recordId])));
  } else if (before?['_00_rv'] is num) {
    await ctx(Fx.stateUpdate(r.setVersions(
        [(row.recordId, (before!['_00_rv'] as num).toInt())])));
  }
  await ctx(Fx.stateUpdate(r.markTableDirty(row.tableName)));
  // The revert can leave a stale body, or none, under an id the server holds
  // (a rejected create of an id another client won): with the version
  // dropped or lowered, the fetcher pulls the server's row.
  await ctx(Fx.dispatch(const FetchRows()));
  await ctx(Fx.emit(MutationRolledBackEvent(
    mutationId: row.id,
    recordId: row.recordId,
    eventType: row.mutationType,
    error: error.message,
  )));
  final count = await ctx(Fx.stateRead((s) => s.failedCount));
  await ctx(Fx.emit(TrayChangedEvent(count)));
}
