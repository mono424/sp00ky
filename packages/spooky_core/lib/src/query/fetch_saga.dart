import '../kernel/constants.dart';
import '../kernel/effects.dart';
import '../kernel/events.dart';
import '../kernel/saga.dart';
import '../mutation/mutation_id.dart' show pendingTable;
import '../mutation/rows.dart' show PendingMutationRow, parsePendingRow;
import '../services/stream_processor/stream_processor_service.dart'
    show IngestOp, IngestRecord;
import '../state/client_state.dart';
import '../state/lifecycle.dart';
import '../state/reducers.dart' as r;
import '../state/selectors.dart';
import '../types.dart' show MutationEventType;
import '../utils/parser.dart';
import '../utils/record_id_utils.dart';
import 'env.dart';
import 'sql.dart' as sql;

/// The unified row fetcher. Runs on the serial `fetch` lane: computes the
/// cross-query set of bodies missing or stale locally, pulls them in parallel
/// chunks, writes and ingests them, and loops until the plan is empty. A row
/// shared by N queries is fetched once. Bodies are never deleted here; ids that
/// left membership simply stop rendering.
Future<void> fetchRows(Ctx ctx, SagaEnv env) async {
  await ctx(Fx.stateWait((s) => s.primed));
  for (;;) {
    final state = await ctx(Fx.stateRead((s) => s));
    final plan = planFetch(state);
    if (plan.chunks.isEmpty) {
      if (state.sync.fetchAttempts != 0) {
        await ctx(Fx.stateUpdate(r.patchSync(fetchAttempts: 0)));
      }
      return;
    }
    // The store's epoch, not a mirrored counter: it also moves on a bucket
    // switch, and a stale value makes the store drop every body write.
    final epoch = await ctx(Fx.localEpoch());
    await ctx(Fx.stateUpdate(r.compose([
      for (final h in plan.hashes) r.applyLifecycle(h, const FetchBeginEvent())
    ])));
    var failed = 0;
    try {
      final results = await ctx(Fx.all([
        for (final ids in plan.chunks)
          Fx.remoteBodies(
            sql.bodySelect(),
            vars: {'ids': [for (final id in ids) parseRecordIdString(id)]},
            timeoutMs: env.remoteTimeoutMs,
          )
      ]));
      for (var i = 0; i < results.length; i++) {
        final res = results[i];
        final statements = res.ok ? res.value as List<StatementResult> : null;
        final first = statements == null || statements.isEmpty
            ? null
            : statements.first;
        if (first == null || !first.isOk || first.result is! List) {
          failed++;
          continue;
        }
        final rows = [
          for (final row in first.result as List)
            if (row is Map) Map<String, dynamic>.from(row)
        ];
        final landed = await landChunk(
            ctx, env, plan.chunks[i], rows, plan.versions, state, epoch);
        if (!landed) failed++;
      }
    } finally {
      await ctx(Fx.stateUpdate(r.compose([
        for (final h in plan.hashes) r.applyLifecycle(h, const FetchEndEvent())
      ])));
    }
    await ctx(Fx.dispatch(
        SyncOutcome(failed == 0, failed > 0 ? 'body fetch failed' : null)));
    if (failed > 0) {
      final attempt = await ctx(Fx.stateRead((s) => s.sync.fetchAttempts));
      await ctx(Fx.stateUpdate(r.patchSync(fetchAttempts: attempt + 1)));
      await ctx(Fx.timerSet('fetch', backoffMs(attempt), const FetchRows()));
      return;
    }
  }
}

/// Write one chunk's bodies to the store and the circuit; record their
/// versions.
///
/// Shared with the LIVE path: a body that arrives on a notification is landed
/// through here so it is indistinguishable from a fetched one, which is what
/// makes `planFetch` stop asking for it.
///
/// A body read before an own write reached the server lacks that write, so the
/// updates still queued for a row go on top of what lands: without them the
/// value the user just set went back to the old one until the push was
/// through. One acknowledged while the body was on its way has left the queue,
/// so such a body is not landed at all ([isOvertaken]): the row held here is
/// newer.
Future<bool> landChunk(
  Ctx ctx,
  SagaEnv env,
  List<String> requested,
  List<Map<String, dynamic>> rows,
  Map<String, int> versions,
  ClientState state,
  int epoch,
) async {
  final ops = <LocalOp>[];
  final ingest = <IngestRecord>[];
  final own = await _queuedPatches(ctx, requested);
  final overtaken = await ctx(Fx.stateRead((s) => {
        for (final id in requested)
          if (isOvertaken(s, id, versions[id] ?? 0)) id
      }));
  for (final row in rows) {
    final rawId = row['id'];
    if (rawId == null) continue;
    final id = rawId.toString();
    if (overtaken.contains(id)) continue;
    final table = extractTablePart(id);
    final version = versions[id] ?? 0;
    final columns = columnsFor(env, table);
    final cleaned = columns == null || columns.isEmpty
        ? row
        : cleanRecord(columns, row);
    final patch = own.patches[id];
    final body = {...cleaned, ...?patch, 'id': id, '_00_rv': version};
    // The row is the server's whole body, so an optional column it lacks was
    // cleared upstream: the merge removes the local copy instead of keeping
    // it. Named on the op, not as nulls in `body`, which doubles as the
    // circuit record (CREATE/UPDATE replace the circuit's row outright).
    ops.add(PutOp(table, id, body, mode: WriteMode.merge, clear: [
      for (final key in absentOptionalColumns(columns, row))
        if (patch == null || !patch.containsKey(key)) key
    ]));
    ingest.add(IngestRecord(
      table: table,
      op: state.versions.containsKey(id) ? IngestOp.update : IngestOp.create,
      id: id,
      record: body,
    ));
  }
  if (ops.isNotEmpty) {
    try {
      await ctx(Fx.localTx(ops, epoch: epoch));
    } catch (e) {
      await ctx(Fx.log(LogLevel.warn, 'body write failed', {'error': e}));
      return false;
    }
    // A write made while the body was on its way into the store is under it
    // now.
    final later = await _queuedPatches(ctx, requested, known: own);
    if (later.patches.isNotEmpty) {
      final over = <LocalOp>[];
      for (var i = 0; i < ingest.length; i++) {
        final landed = ingest[i];
        final patch = later.patches[landed.id];
        if (patch == null) continue;
        over.add(
            PutOp(landed.table, landed.id, patch, mode: WriteMode.merge));
        ingest[i] = IngestRecord(
          table: landed.table,
          op: landed.op,
          id: landed.id,
          record: {...landed.record, ...patch},
        );
      }
      try {
        if (over.isNotEmpty) await ctx(Fx.localTx(over, epoch: epoch));
      } catch (e) {
        await ctx(Fx.log(LogLevel.warn,
            'own write not put back over a landed body', {'error': e}));
      }
    }
    try {
      await ctx(Fx.sspIngest(ingest));
    } catch (e) {
      await ctx(Fx.log(LogLevel.warn, 'circuit ingest failed', {'error': e}));
    }
  }
  // Ids the server did not return (deleted or unreadable upstream) count as
  // known at the requested version, so the plan stops asking for them; their
  // absence from the store is what the render shows.
  await ctx(Fx.stateUpdate(r.setVersions([
    for (final id in requested)
      if (!overtaken.contains(id)) (id, versions[id] ?? 0)
  ])));
  return true;
}

/// The own updates of some rows still to reach the server: by record id the
/// fields to put over a server body, the last write winning, and the outbox
/// items and debounced patches they were made of.
typedef _QueuedPatches = ({
  Map<String, Map<String, dynamic>> patches,
  Set<Object> from,
});

const _QueuedPatches _nothingQueued = (patches: {}, from: {});

/// What [landChunk] puts over the bodies of [ids]. Empty when nothing was
/// queued since [known].
Future<_QueuedPatches> _queuedPatches(Ctx ctx, List<String> ids,
    {_QueuedPatches known = _nothingQueued}) async {
  final (outbox, debounced) =
      await ctx(Fx.stateRead((s) => (s.outbox, s.pendingWrites)));
  if (outbox.isEmpty && debounced.isEmpty) return _nothingQueued;
  final wanted = ids.toSet();
  final updates = [
    for (final i in outbox)
      if (i.type == MutationEventType.update &&
          i.status == OutboxStatus.pending &&
          wanted.contains(i.recordId))
        i
  ];
  final merging = [
    for (final w in debounced.values)
      if (wanted.contains(w.recordId)) w
  ];
  final from = <Object>{
    for (final i in updates) i.id,
    for (final w in merging) w.data,
  };
  if (from.every(known.from.contains)) return _nothingQueued;
  final patches = <String, Map<String, dynamic>>{};
  if (updates.isNotEmpty) {
    try {
      final rows = await ctx(
          Fx.localGetMany(pendingTable, [for (final i in updates) i.id]));
      final byId = <String, PendingMutationRow>{};
      for (final row in rows.map(parsePendingRow)) {
        if (row != null) byId[row.id] = row;
      }
      // Oldest first, as they are pushed.
      for (final item in updates) {
        final data = byId[item.id]?.data;
        if (data != null) (patches[item.recordId] ??= {}).addAll(data);
      }
    } catch (e) {
      await ctx(Fx.log(
          LogLevel.warn,
          'queued writes not read; a landed body may show without them',
          {'error': e}));
    }
  }
  for (final write in merging) {
    (patches[write.recordId] ??= {}).addAll(write.data);
  }
  return (patches: patches, from: from);
}
