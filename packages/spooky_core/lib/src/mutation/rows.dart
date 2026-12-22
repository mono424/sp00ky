import '../kernel/effects.dart';
import '../services/stream_processor/stream_processor_service.dart'
    show IngestOp, IngestRecord;
import '../state/client_state.dart';
import '../surreal/value.dart';
import '../types.dart';
import '../utils/parser.dart';
import '../utils/record_id_utils.dart';
import 'mutation_id.dart' show mutationOwnerClientId, pendingTable;
import 'text_splice.dart';

const String failedTable = '_00_failed_mutations';
const int pendingRowVersion = 2;

/// How much of a rejected mutation could be undone locally.
enum RevertKind { full, partial, none }

enum FailedErrorKind { application, unreplayable }

/// One `_00_pending_mutations` row as this client writes it (v2).
class PendingMutationRow {
  const PendingMutationRow({
    required this.id,
    required this.mutationType,
    required this.recordId,
    required this.tableName,
    this.data,
    this.beforeRecord,
    required this.createdAt,
    required this.v,
  });

  final String id;
  final MutationEventType mutationType;
  final String recordId;
  final String tableName;
  final Map<String, dynamic>? data;
  final Map<String, dynamic>? beforeRecord;
  final int createdAt;
  final int v;

  Map<String, dynamic> toJson() => {
        'mutationType': mutationType.name,
        'recordId': recordId,
        'tableName': tableName,
        if (data != null) 'data': data,
        if (beforeRecord != null) 'beforeRecord': beforeRecord,
        'createdAt': createdAt,
        'v': v,
      };

  PendingMutationRow withData(Map<String, dynamic>? next) => PendingMutationRow(
        id: id,
        mutationType: mutationType,
        recordId: recordId,
        tableName: tableName,
        data: next,
        beforeRecord: beforeRecord,
        createdAt: createdAt,
        v: v,
      );
}

class FailedMutationError {
  const FailedMutationError({required this.message, required this.kind});
  final String message;
  final FailedErrorKind kind;

  Map<String, dynamic> toJson() => {'message': message, 'kind': kind.name};
}

class FailedMutationRow {
  const FailedMutationRow({
    required this.id,
    required this.mutationType,
    required this.recordId,
    required this.tableName,
    this.data,
    this.beforeRecord,
    required this.error,
    required this.attempts,
    required this.createdAt,
    required this.failedAt,
    required this.revert,
  });

  final String id;
  final MutationEventType mutationType;
  final String recordId;
  final String tableName;
  final Map<String, dynamic>? data;
  final Map<String, dynamic>? beforeRecord;
  final FailedMutationError error;
  final int attempts;
  final int createdAt;
  final int failedAt;
  final RevertKind revert;

  Map<String, dynamic> toJson() => {
        'mutationType': mutationType.name,
        'recordId': recordId,
        'tableName': tableName,
        if (data != null) 'data': data,
        'beforeRecord': beforeRecord,
        'error': error.toJson(),
        'attempts': attempts,
        'createdAt': createdAt,
        'failedAt': failedAt,
        'revert': revert.name,
      };

  /// The pending row this tray entry can be replayed as.
  PendingMutationRow toPending() => PendingMutationRow(
        id: id,
        mutationType: mutationType,
        recordId: recordId,
        tableName: tableName,
        data: data,
        beforeRecord: beforeRecord,
        createdAt: createdAt,
        v: pendingRowVersion,
      );
}

MutationEventType? _parseType(Object? raw) => switch (raw) {
      'create' => MutationEventType.create,
      'update' => MutationEventType.update,
      'delete' => MutationEventType.delete,
      _ => null,
    };

/// Stable `table:id` string for an id read from the store, SurrealDB's `⟨⟩`
/// escaping removed (outbox ids contain `_`, so a SurrealDB-written row comes
/// back escaped).
String storedIdString(Object? id) {
  if (id is RecordId) return '${id.table}:${id.id}';
  final raw = id.toString();
  final colon = raw.indexOf(':');
  if (colon < 0) return raw;
  var rest = raw.substring(colon + 1);
  if (rest.startsWith('⟨') && rest.endsWith('⟩')) {
    rest = rest.substring(1, rest.length - 1);
  }
  return '${raw.substring(0, colon)}:$rest';
}

final _tsPrefix = RegExp(r'^⟨?(\d{13})');

/// Timestamp prefix of a v1/v2 mutation id, or null for a legacy numeric id.
int? createdAtFromId(String id) {
  final colon = id.indexOf(':');
  final raw = colon >= 0 ? id.substring(colon + 1) : id;
  final m = _tsPrefix.firstMatch(raw);
  return m == null ? null : int.tryParse(m.group(1)!);
}

/// Read any row shape this table ever had. Legacy rows (`v` missing) lack
/// `tableName`, `createdAt` and `beforeRecord`. A create without `data` is not
/// replayable and returns null.
PendingMutationRow? parsePendingRow(Object? row) {
  if (row is! Map) return null;
  final type = _parseType(row['mutationType']);
  if (type == null) return null;
  final rawRecordId = row['recordId'];
  if (rawRecordId is! String && rawRecordId is! RecordId) return null;
  final id = storedIdString(row['id']);
  final recordId =
      rawRecordId is String ? rawRecordId : storedIdString(rawRecordId);
  final data = row['data'] is Map
      ? Map<String, dynamic>.from(row['data'] as Map)
      : null;
  if (type == MutationEventType.create && data == null) return null;
  return PendingMutationRow(
    id: id,
    mutationType: type,
    recordId: recordId,
    tableName: row['tableName'] is String
        ? row['tableName'] as String
        : extractTablePart(recordId),
    data: data,
    beforeRecord: row['beforeRecord'] is Map
        ? Map<String, dynamic>.from(row['beforeRecord'] as Map)
        : null,
    createdAt: row['createdAt'] is num
        ? (row['createdAt'] as num).toInt()
        : (createdAtFromId(id) ?? 0),
    v: row['v'] is num ? (row['v'] as num).toInt() : 1,
  );
}

FailedMutationRow? parseFailedRow(Object? row) {
  if (row is! Map) return null;
  final type = _parseType(row['mutationType']);
  if (type == null) return null;
  final recordId = row['recordId'];
  if (recordId is! String) return null;
  final err = row['error'] is Map ? row['error'] as Map : const {};
  return FailedMutationRow(
    id: storedIdString(row['id']).replaceFirst('$failedTable:', '$pendingTable:'),
    mutationType: type,
    recordId: recordId,
    tableName: row['tableName'] is String
        ? row['tableName'] as String
        : extractTablePart(recordId),
    data: row['data'] is Map
        ? Map<String, dynamic>.from(row['data'] as Map)
        : null,
    beforeRecord: row['beforeRecord'] is Map
        ? Map<String, dynamic>.from(row['beforeRecord'] as Map)
        : null,
    error: FailedMutationError(
      message: err['message'] is String ? err['message'] as String : 'unknown',
      kind: err['kind'] == 'unreplayable'
          ? FailedErrorKind.unreplayable
          : FailedErrorKind.application,
    ),
    attempts: row['attempts'] is num ? (row['attempts'] as num).toInt() : 0,
    createdAt: row['createdAt'] is num ? (row['createdAt'] as num).toInt() : 0,
    failedAt: row['failedAt'] is num ? (row['failedAt'] as num).toInt() : 0,
    revert: switch (row['revert']) {
      'partial' => RevertKind.partial,
      'none' => RevertKind.none,
      _ => RevertKind.full,
    },
  );
}

/// Re-type a stored row's payload from the schema before it is pushed. The
/// store keeps JSON, so a `record<user>` field comes back as `'user:x'` and a
/// datetime as a string; the server coerces neither. A payload the schema
/// rejects is sent raw, so the server's answer decides its fate rather than a
/// local throw.
PendingMutationRow hydrateRowData(
    PendingMutationRow row, Map<String, ColumnSchema>? columns) {
  if (row.data == null || columns == null) return row;
  try {
    return row.withData(parseQueryParams(columns, row.data!));
  } catch (_) {
    return row;
  }
}

/// A row read back from the store at boot or bucket switch. The run that
/// queued it may have sent it and died before the answer (a killed app), so
/// its outcome is in doubt.
OutboxItem toOutboxItem(PendingMutationRow row) => OutboxItem(
      id: row.id,
      type: row.mutationType,
      recordId: row.recordId,
      table: row.tableName,
      status: OutboxStatus.pending,
      ackedAt: null,
      attempts: 0,
      inDoubt: true,
    );

/// Outbox rows in drain order. Lexicographic id order is chronological order.
List<PendingMutationRow> sortPendingRows(List<PendingMutationRow> rows) =>
    [...rows]..sort((a, b) => a.id.compareTo(b.id));

List<FailedMutationRow> sortFailedRows(List<FailedMutationRow> rows) =>
    [...rows]..sort((a, b) => a.failedAt.compareTo(b.failedAt));

// ---- local write transactions ------------------------------------------------

class WritePlanInput {
  const WritePlanInput({
    required this.recordId,
    required this.mutationId,
    required this.table,
    this.data,
    this.before,
    required this.now,
  });

  final String recordId;
  final String mutationId;
  final String table;
  final Map<String, dynamic>? data;
  final Map<String, dynamic>? before;
  final int now;
}

PendingMutationRow _pendingRow(
  WritePlanInput input,
  MutationEventType type, {
  bool withData = false,
  bool withBefore = false,
}) =>
    PendingMutationRow(
      id: input.mutationId,
      mutationType: type,
      recordId: input.recordId,
      tableName: input.table,
      data: withData ? (input.data ?? const {}) : null,
      beforeRecord: withBefore ? input.before : null,
      createdAt: input.now,
      v: pendingRowVersion,
    );

PutOp _outboxOp(PendingMutationRow row) =>
    PutOp(pendingTable, row.id, row.toJson());

/// CREATE the row and its outbox entry in one transaction.
///
/// `_00_rv` is seeded to 1 because the local schema's DEFAULT does not apply to
/// a document write, so a later update's `_00_rv += 1` reaches 2.
List<LocalOp> planCreateTx(WritePlanInput input) => [
      PutOp(input.table, input.recordId, {
        ...?input.data,
        'id': input.recordId,
        '_00_rv': 1,
      }),
      _outboxOp(_pendingRow(input, MutationEventType.create, withData: true)),
    ];

/// Bump `_00_rv`, merge the patch, write the outbox row with its `beforeRecord`.
List<LocalOp> planUpdateTx(WritePlanInput input) => [
      BumpRvOp(input.table, input.recordId),
      PutOp(input.table, input.recordId, input.data ?? const {},
          mode: WriteMode.merge),
      _outboxOp(_pendingRow(input, MutationEventType.update,
          withData: true, withBefore: true)),
    ];

/// DELETE the row and write the outbox entry with its `beforeRecord`.
List<LocalOp> planDeleteTx(WritePlanInput input) => [
      DeleteOp(input.table, input.recordId),
      _outboxOp(
          _pendingRow(input, MutationEventType.delete, withBefore: true)),
    ];

/// A channel peer's create: the row alone, no outbox entry (the peer's own
/// client pushes it). `_00_rv` stays unset, so the server's body (with its
/// computed fields) still downloads and replaces this one.
List<LocalOp> planPeerCreateTx(
        String table, String recordId, Map<String, dynamic> data) =>
    [
      PutOp(table, recordId, {...data, 'id': recordId}),
    ];

/// Undo a peer's create the server never confirmed: the row alone, no outbox
/// entry.
List<LocalOp> planPeerUndoTx(String table, String recordId) =>
    [DeleteOp(table, recordId)];

/// Debounced update: bump `_00_rv` and merge now; the outbox row is
/// [planDeferredOutboxRowTx], queued only when the delay ends.
List<LocalOp> planLocalOnlyUpdateTx(
        String table, String recordId, Map<String, dynamic> data) =>
    [
      BumpRvOp(table, recordId),
      PutOp(table, recordId, data, mode: WriteMode.merge),
    ];

/// The outbox row of a debounced update, with its whole merged patch: written
/// (and rewritten on every merge) in the local apply's transaction.
List<LocalOp> planDeferredOutboxRowTx(WritePlanInput input) => [
      _outboxOp(_pendingRow(input, MutationEventType.update,
          withData: true, withBefore: true)),
    ];

// ---- remote push -------------------------------------------------------------

/// What a statement of a [remoteBatch] throws instead of running, because an
/// earlier statement in the same request failed.
const batchSkipped =
    'sp00ky: not run, an earlier statement in this batch failed';

/// Which fields of the row already on the server must equal the payload of
/// the CREATE at [i] for that row to count as this CREATE's own earlier
/// commit, or `null` when the CREATE must not tolerate an existing row.
///
/// Only a CREATE whose outcome is in doubt tolerates one: elsewhere "already
/// exists" means someone else holds the id, a rejection as before. The check
/// is every payload field except those a later in-doubt row of the same
/// record, which may have committed in the same lost round, could have
/// changed since; those rows run again after it and set them anyway. A later
/// in-doubt DELETE or CREATE of the record may have replaced the row, so then
/// existence is all that is checked. Rows that are not in doubt never ran.
List<String>? _matchFields(
    List<PendingMutationRow> rows, int i, Set<String> inDoubt) {
  final row = rows[i];
  if (!inDoubt.contains(row.id)) return null;
  final changed = <String>{};
  for (final later in rows.skip(i + 1)) {
    if (later.recordId != row.recordId || !inDoubt.contains(later.id)) {
      continue;
    }
    if (later.mutationType != MutationEventType.update) return const [];
    changed.addAll(later.data?.keys ?? const <String>[]);
  }
  return [
    for (final key in (row.data ?? const <String, dynamic>{}).keys)
      if (!changed.contains(key)) key
  ];
}

/// Row [i]'s statement as its body and the value its block answers (see
/// [remoteBatch]): `true`, or an UPDATE's [UpdateProbe].
({String body, String value}) _remoteStatement(List<PendingMutationRow> rows,
    int i, Map<String, dynamic> vars, Set<String> inDoubt, Set<String> whole) {
  const done = 'true';
  final row = rows[i];
  vars['id$i'] = parseRecordIdString(row.recordId);
  switch (row.mutationType) {
    case MutationEventType.create:
      final data = row.data ?? const <String, dynamic>{};
      final sets = <String>[];
      for (final key in data.keys) {
        vars['d${i}_$key'] = data[key];
        sets.add('$key = \$d${i}_$key');
      }
      final create = 'CREATE ONLY \$id$i SET ${sets.join(', ')}';
      final match = _matchFields(rows, i, inDoubt);
      if (match == null) return (body: create, value: done);
      // The CREATE runs unless the row is there and matches; on a mismatch it
      // fails with SurrealDB's own "already exists", a rejection as before.
      final differs = [
        '(\$was$i = NONE)',
        for (final key in match) '(\$was$i.$key != \$d${i}_$key)',
      ];
      return (
        body: 'LET \$was$i = (SELECT * FROM ONLY \$id$i); '
            'IF ${differs.join(' OR ')} { $create }',
        value: done,
      );
    case MutationEventType.update:
      final (:checks, :patch) = _updatePatch(row, i, vars, whole);
      // The ledger version on either side of the write, and whether the row
      // is there after it, read in its transaction: see [UpdateProbe].
      // Guarded, as a database without the `_00_version` table throws on
      // reading it, which would fail the block before the UPDATE ran and roll
      // the write back as rejected.
      const version = r'IF record::exists($vk) { $vk.version }';
      return (
        body: "LET \$vk = type::record('_00_version', [\$id$i]); "
            'LET \$vb = $version; '
            '${checks}UPDATE \$id$i MERGE $patch RETURN NONE',
        value: '{ ok: true, vb: \$vb, va: $version, '
            'ex: record::exists(\$id$i) }',
      );
    case MutationEventType.delete:
      return (body: 'DELETE \$id$i', value: done);
  }
}

/// What the UPDATE of row [i] merges: its data as it is, except for a long
/// text that differs from the one the write was made on in one stretch only.
/// That goes as the stretch ([spliceOf]), and the server builds the text from
/// the one it holds, once `checks` made sure that it is the same one. Not for
/// a row named in [whole]: its splice was refused before.
({String checks, String patch}) _updatePatch(PendingMutationRow row, int i,
    Map<String, dynamic> vars, Set<String> whole) {
  final before = whole.contains(row.id) ? null : row.beforeRecord;
  final data = <String, dynamic>{};
  final fields = <String>[];
  final checks = StringBuffer();
  for (final MapEntry(:key, :value)
      in (row.data ?? const <String, dynamic>{}).entries) {
    final splice = before == null ? null : spliceOf(before[key], value);
    if (splice == null) {
      data[key] = value;
      fields.add('$key: \$data$i.$key');
      continue;
    }
    vars['s${i}_$key'] = splice.toJson();
    final s = '\$s${i}_$key';
    final was = '\$was_$key';
    // The field is read once, it is long. A row that is gone, or a field the
    // user may not read, has none.
    checks.write('LET $was = \$id$i.$key; '
        'IF $was = NONE OR $was = NULL { THROW "$spliceBase" }; '
        'IF string::len($was) != $s.length OR '
        'crypto::joaat($was) != $s.hash { THROW "$spliceBase" }; ');
    fields.add('$key: string::concat(string::slice($was, 0, $s.head), '
        '$s.text, string::slice($was, $s.tail))');
  }
  vars['data$i'] = data;
  return (
    checks: '$checks',
    patch: checks.isEmpty ? '\$data$i' : '{ ${fields.join(', ')} }',
  );
}

/// A number read from a store or server value as an int, or null.
int? numInt(Object? v) => switch (v) {
      final int i => i,
      final double d when d.isFinite => d.toInt(),
      _ => null,
    };

/// What the server's `_00_version` ledger read around one UPDATE of a
/// [remoteBatch], in the UPDATE's own transaction: the version it found
/// ([before]) and the one it left ([after]). Null where the ledger had no
/// keyed row the caller may read.
///
/// [exists] is whether the row is there after the UPDATE (null when not
/// known): an UPDATE of a row another client deleted changes nothing, and
/// whatever version the client guessed for it may be the one a later
/// re-create of the id gets.
///
/// The client takes `held + 1` as the version its write will produce, and
/// stops fetching once membership reaches it. That guess is wrong when the
/// write was built on an older body than the server's (another client wrote
/// in between) or changed nothing (SurrealDB writes no unchanged record, so
/// no event bumps the ledger, and the SSP publishes no content-identical
/// body): the server's version can then reach the guess while holding a body
/// the client never saw. The probe tells the client which happened.
class UpdateProbe {
  const UpdateProbe({this.before, this.after, this.exists});

  final int? before;
  final int? after;
  final bool? exists;

  @override
  bool operator ==(Object other) =>
      other is UpdateProbe &&
      other.before == before &&
      other.after == after &&
      other.exists == exists;

  @override
  int get hashCode => Object.hash(before, after, exists);

  @override
  String toString() =>
      'UpdateProbe(before: $before, after: $after, exists: $exists)';
}

/// The per-row probes from the last statement of a [remoteBatch] answer:
/// `probes[i]` for row `i`, null for a row that is no UPDATE, did not run, or
/// an answer without the statement.
List<UpdateProbe?> updateProbes(List<StatementResult> results, int rows) {
  final last = rows < results.length ? results[rows] : null;
  final items = last != null && last.isOk ? last.result : null;
  if (items is! List) return List<UpdateProbe?>.filled(rows, null);
  return [
    for (var i = 0; i < rows; i++)
      switch (i < items.length ? items[i] : null) {
        final Map o => UpdateProbe(
            before: numInt(o['vb']),
            after: numInt(o['va']),
            exists: switch (o['ex']) { final bool b => b, _ => null },
          ),
        _ => null,
      },
  ];
}

/// Many outbox rows as ONE multi-statement request. Statement `i` answers row
/// `i` and is its own transaction on the server, but the statements are
/// chained: statement `i` binds `$ok<i>` only when it commits, and statement
/// `i + 1` throws [batchSkipped] without touching anything unless `$ok<i>` is
/// bound (a LET lives for one request only). So the server stops at the first
/// failure: everything before it is committed, nothing after it ran.
///
/// Without the chain, statements after a failed one ran anyway. A retryable
/// failure at `i` left the rows after `i` queued although they had committed;
/// the re-sent CREATE then read "already exists", was taken for a rejection
/// and rolled back locally while the server kept the row. Acking them instead
/// would have let a later write land before an earlier one it may depend on.
///
/// The chain cannot help when the answer itself is lost: the request may have
/// committed any prefix of the batch. Rows named in [inDoubt] (mutation ids)
/// are such rows. Applied a second time, any of them can undo what another
/// client wrote since: a CREATE brings back a row that was deleted, an UPDATE
/// puts old values back, a DELETE removes a row created again.
///
/// With [acks] (a signed-in client on a server that has `_00_client`), every
/// row also records its mutation id as the last one applied for the client
/// that minted it, in its own transaction. An in-doubt row then carries the
/// in-doubt ids of that client from itself on, in order; the server skips it
/// when the last applied id is among them, as it already committed. Committed
/// rows always form a prefix, so this needs no order on the ids themselves.
/// Without [acks], an in-doubt CREATE checks the row already there instead
/// (see [_matchFields]) and is a no-op when it is its own, and an in-doubt
/// UPDATE or DELETE runs again.
///
/// An UPDATE of a long text that changed in one stretch carries that stretch
/// alone, and throws [spliceBase] before it writes when the server's text is
/// not the one the edit was made on (see `text_splice.dart`). Such a row goes
/// again with the whole text: its mutation id in [whole]. So does one whose
/// splice failed any other way ([isSpliced]).
///
/// The last statement answers every row's block value: `true`, an UPDATE's
/// [UpdateProbe], or NONE for a row that did not run.
({String sql, Map<String, dynamic> vars}) remoteBatch(
    List<PendingMutationRow> rows,
    {Set<String> inDoubt = const {},
    bool acks = false,
    Set<String> whole = const {}}) {
  final vars = <String, dynamic>{};
  final stmts = <String>[];
  for (var i = 0; i < rows.length; i++) {
    final guard =
        i == 0 ? '' : 'IF !\$ok${i - 1} { THROW "$batchSkipped" }; ';
    final (:body, :value) = _remoteStatement(rows, i, vars, inDoubt, whole);
    final row = rows[i];
    final client = acks ? mutationOwnerClientId(row.id) : null;
    final String statement;
    if (client == null) {
      statement = '$body; $value';
    } else {
      vars['m$i'] = row.id;
      vars['c$i'] = client;
      final acked = _clientAck(i);
      // Checked: on a database without `_00_client`, a record user's UPSERT
      // creates a table it may not write and drops the row without an error,
      // so an empty answer is the refusal.
      final ack = 'IF array::len((UPSERT $acked SET last = \$m$i, '
          'at = time::now() RETURN VALUE id)) = 0 { THROW "$ackRefused" }';
      if (inDoubt.contains(row.id)) {
        vars['a$i'] = [
          for (final later in rows.skip(i))
            if (inDoubt.contains(later.id) &&
                mutationOwnerClientId(later.id) == client)
              later.id,
        ];
        final skipped = row.mutationType == MutationEventType.update
            ? '{ ok: true, applied: true }'
            : 'true';
        statement = 'LET \$last = $acked.last; '
            'IF \$last != NONE AND \$a$i CONTAINS \$last { $skipped } '
            'ELSE { $body; $ack; $value }';
      } else {
        statement = '$body; $ack; $value';
      }
    }
    stmts.add('LET \$ok$i = { $guard$statement }');
  }
  final oks = [for (var i = 0; i < rows.length; i++) '\$ok$i'];
  stmts.add('RETURN [${oks.join(', ')}]');
  return (sql: stmts.join(';\n'), vars: vars);
}

/// Whether row [i] of a [remoteBatch] went out with a splice in place of a
/// whole text, going by the batch's [vars].
bool isSpliced(Map<String, dynamic> vars, int i) =>
    vars.keys.any((key) => key.startsWith('s${i}_'));

/// The server row naming the last mutation applied for the client that minted
/// row [i] (`$c<i>`, the client id its mutation id carries), of the signed-in
/// user.
String _clientAck(int i) =>
    "type::record('_00_client', [\$auth.id, \$c$i])";

/// What a row's `_00_client` ack throws when the server wrote no ack row.
const ackRefused = 'sp00ky: the server refused the _00_client ack';

/// Whether a statement error came from `_00_client` itself (a server whose
/// schema predates it, or one that refuses it): the push goes out again
/// without acks rather than taking the row for rejected.
bool isClientAckError(String message) => message.contains('_00_client');

// ---- rollback ----------------------------------------------------------------

class RevertPlan {
  const RevertPlan({
    required this.ops,
    required this.circuit,
    required this.revert,
  });

  /// Local writes that undo the mutation; empty when nothing can be restored.
  final List<LocalOp> ops;
  final IngestRecord circuit;
  final RevertKind revert;
}

/// How to undo a rejected mutation locally. A create is deleted; an update or
/// delete is restored from `beforeRecord` (replace, so the pre-bump `_00_rv`
/// comes back). Without a `beforeRecord` nothing can be restored.
RevertPlan planRevert(
    PendingMutationRow row, Map<String, dynamic>? before) {
  if (row.mutationType == MutationEventType.create) {
    return RevertPlan(
      ops: [DeleteOp(row.tableName, row.recordId)],
      circuit: IngestRecord(
        table: row.tableName,
        op: IngestOp.delete,
        id: row.recordId,
        record: row.data ?? const {},
      ),
      revert: RevertKind.full,
    );
  }
  if (before == null) {
    return RevertPlan(
      ops: const [],
      circuit: IngestRecord(
        table: row.tableName,
        op: IngestOp.update,
        id: row.recordId,
        record: const {},
      ),
      revert: RevertKind.partial,
    );
  }
  return RevertPlan(
    ops: [
      PutOp(row.tableName, row.recordId, {...before, 'id': row.recordId}),
    ],
    circuit: IngestRecord(
      table: row.tableName,
      op: row.mutationType == MutationEventType.delete
          ? IngestOp.create
          : IngestOp.update,
      id: row.recordId,
      record: {...before, 'id': row.recordId},
    ),
    revert: RevertKind.full,
  );
}

String failedRecordId(String mutationId) =>
    '$failedTable:${mutationId.substring(mutationId.indexOf(':') + 1)}';

FailedMutationRow buildFailedRow(
  PendingMutationRow row,
  FailedMutationError error,
  Map<String, dynamic>? before,
  int attempts,
  int now,
  RevertKind revert,
) =>
    FailedMutationRow(
      id: row.id,
      mutationType: row.mutationType,
      recordId: row.recordId,
      tableName: row.tableName,
      data: row.data,
      beforeRecord: before,
      error: error,
      attempts: attempts,
      createdAt: row.createdAt,
      failedAt: now,
      revert: revert,
    );

/// ONE transaction: write the tray row, delete the pending row.
List<LocalOp> moveToFailedTx(FailedMutationRow failed) => [
      PutOp(failedTable, failedRecordId(failed.id), failed.toJson()),
      DeleteOp(pendingTable, failed.id),
    ];

LocalOp deletePendingRow(String mutationId) =>
    DeleteOp(pendingTable, mutationId);

LocalOp deleteFailedRow(String mutationId) =>
    DeleteOp(failedTable, failedRecordId(mutationId));
