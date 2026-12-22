import 'package:spooky_core/src/kernel/effects.dart';
import 'package:spooky_core/src/mutation/mutation_id.dart';
import 'package:spooky_core/src/mutation/rows.dart';
import 'package:spooky_core/src/mutation/text_splice.dart';
import 'package:spooky_core/src/services/stream_processor/stream_processor_service.dart'
    show IngestOp;
import 'package:spooky_core/src/state/client_state.dart';
import 'package:spooky_core/src/surreal/value.dart';
import 'package:spooky_core/src/utils/parser.dart' show ColumnSchema;
import 'package:spooky_core/src/types.dart';
import 'package:test/test.dart';

void main() {
  group('stored ids', () {
    test('strips the escaping and reads the timestamp prefix', () {
      expect(storedIdString('_00_pending_mutations:⟨1700000000000_0001_ab⟩'),
          '_00_pending_mutations:1700000000000_0001_ab');
      expect(storedIdString(RecordId('_00_pending_mutations', 'x')),
          '_00_pending_mutations:x');
      expect(storedIdString('bare'), 'bare');
      expect(createdAtFromId('_00_pending_mutations:1700000000000_0001_ab'),
          1700000000000);
      expect(createdAtFromId('_00_pending_mutations:⟨1700000000000_0001_ab⟩'),
          1700000000000);
      expect(createdAtFromId('_00_pending_mutations:123'), isNull);
    });

    test('mutation ids sort chronologically and name their client', () {
      final a = mintMutationId('tabA');
      final b = mintMutationId('tabA');
      expect(a.compareTo(b), lessThan(0));
      expect(mutationOwnerClientId(a), 'tabA');
      expect(mutationOwnerClientId('_00_pending_mutations:1700000000000'),
          isNull);
    });
  });

  group('parsePendingRow', () {
    test('reads v2 rows', () {
      final row = parsePendingRow({
        'id': '_00_pending_mutations:1700000000000_0001_ab',
        'mutationType': 'update',
        'recordId': 'thing:1',
        'tableName': 'thing',
        'data': {'a': 1},
        'beforeRecord': {'a': 0},
        'createdAt': 5,
        'v': 2,
      })!;
      expect(row.mutationType, MutationEventType.update);
      expect(row.recordId, 'thing:1');
      expect(row.data, {'a': 1});
      expect(row.beforeRecord, {'a': 0});
      expect(row.createdAt, 5);
      expect(row.v, 2);
      expect(toOutboxItem(row).status, OutboxStatus.pending);
      expect(toOutboxItem(row).table, 'thing');
      expect(toOutboxItem(row).inDoubt, isTrue);
    });

    test('tolerates legacy rows and rejects unreplayable ones', () {
      final legacy = parsePendingRow({
        'id': '_00_pending_mutations:1700000000000_0001_ab',
        'mutationType': 'delete',
        'recordId': 'thing:9',
      })!;
      expect(legacy.tableName, 'thing');
      expect(legacy.v, 1);
      expect(legacy.createdAt, 1700000000000);

      expect(parsePendingRow(null), isNull);
      expect(parsePendingRow({'mutationType': 'nope'}), isNull);
      expect(parsePendingRow({'mutationType': 'create', 'recordId': 1}), isNull);
      // A create with no payload cannot be replayed.
      expect(
          parsePendingRow({
            'id': '_00_pending_mutations:1',
            'mutationType': 'create',
            'recordId': 'thing:1'
          }),
          isNull);
    });

    test('sorts the drain by id, the tray by failure time', () {
      PendingMutationRow p(String id) => PendingMutationRow(
            id: id,
            mutationType: MutationEventType.delete,
            recordId: 'thing:1',
            tableName: 'thing',
            createdAt: 0,
            v: 2,
          );
      expect(sortPendingRows([p('b'), p('a')]).map((r) => r.id), ['a', 'b']);
    });
  });

  group('local write transactions', () {
    const input = WritePlanInput(
      recordId: 'thing:1',
      mutationId: '_00_pending_mutations:m1',
      table: 'thing',
      data: {'a': 1},
      before: {'a': 0},
      now: 42,
    );

    test('create writes the row seeded at rv 1 plus the v2 outbox entry', () {
      final ops = planCreateTx(input);
      expect(ops, hasLength(2));
      final row = ops[0] as PutOp;
      expect(row.table, 'thing');
      expect(row.id, 'thing:1');
      expect(row.data, {'a': 1, 'id': 'thing:1', '_00_rv': 1});
      expect(row.mode, WriteMode.replace);
      final outbox = ops[1] as PutOp;
      expect(outbox.table, pendingTable);
      expect(outbox.data['mutationType'], 'create');
      expect(outbox.data['v'], pendingRowVersion);
      expect(outbox.data['createdAt'], 42);
      expect(outbox.data.containsKey('beforeRecord'), isFalse);
    });

    test('update bumps rv, merges, and records beforeRecord', () {
      final ops = planUpdateTx(input);
      expect(ops[0], isA<BumpRvOp>());
      expect((ops[1] as PutOp).mode, WriteMode.merge);
      expect((ops[2] as PutOp).data['beforeRecord'], {'a': 0});
      expect((ops[2] as PutOp).data['mutationType'], 'update');
    });

    test('delete removes the row and records beforeRecord', () {
      final ops = planDeleteTx(input);
      expect(ops[0], isA<DeleteOp>());
      expect((ops[1] as PutOp).data['mutationType'], 'delete');
      expect((ops[1] as PutOp).data['beforeRecord'], {'a': 0});
      expect((ops[1] as PutOp).data.containsKey('data'), isFalse);
    });

    test('debounced update writes locally now and the outbox row later', () {
      final local = planLocalOnlyUpdateTx('thing', 'thing:1', {'a': 1});
      expect(local, hasLength(2));
      expect(local.whereType<PutOp>().single.mode, WriteMode.merge);
      final deferred = planDeferredOutboxRowTx(input);
      expect(deferred, hasLength(1));
      expect((deferred.single as PutOp).table, pendingTable);
    });
  });

  group('remoteBatch', () {
    test('one statement per row, indexed vars, mixed types', () {
      PendingMutationRow row(MutationEventType type, String id,
              [Map<String, dynamic>? data]) =>
          PendingMutationRow(
            id: '_00_pending_mutations:$id',
            mutationType: type,
            recordId: 'thing:$id',
            tableName: 'thing',
            data: data,
            createdAt: 0,
            v: 2,
          );
      final batch = remoteBatch([
        row(MutationEventType.create, 'a', {'x': 1}),
        row(MutationEventType.update, 'b', {'y': 2}),
        row(MutationEventType.delete, 'c'),
      ]);
      // Chained: each statement runs only if the one before it committed.
      String skip(int prev) => 'IF !\$ok$prev { THROW "$batchSkipped" }; ';
      // An UPDATE also reads the ledger version on either side of it, guarded
      // for a database without the ledger table, and the last statement
      // answers every row's block value.
      expect(batch.sql.split(';\n'), [
        'LET \$ok0 = { CREATE ONLY \$id0 SET x = \$d0_x; true }',
        'LET \$ok1 = { ${skip(0)}'
            "LET \$vk = type::record('_00_version', [\$id1]); "
            'LET \$vb = IF record::exists(\$vk) { \$vk.version }; '
            'UPDATE \$id1 MERGE \$data1 RETURN NONE; '
            '{ ok: true, vb: \$vb, '
            'va: IF record::exists(\$vk) { \$vk.version }, '
            'ex: record::exists(\$id1) } }',
        'LET \$ok2 = { ${skip(1)}DELETE \$id2; true }',
        'RETURN [\$ok0, \$ok1, \$ok2]',
      ]);
      expect(batch.vars['d0_x'], 1);
      expect(batch.vars['data1'], {'y': 2});
      expect((batch.vars['id2'] as RecordId).id, 'c');
    });

    test(
        'an UPDATE of a long text that changed in one stretch carries the '
        'stretch and checks what it goes into', () {
      final text = 'some "scene" ' * 2000;
      final edited = '${text.substring(0, 5000)}XY${text.substring(5000)}';
      PendingMutationRow row(String id, Map<String, dynamic>? before) =>
          PendingMutationRow(
            id: id,
            mutationType: MutationEventType.update,
            recordId: 'thing:1',
            tableName: 'thing',
            data: {'text': edited, 'n': 1},
            beforeRecord: before,
            createdAt: 0,
            v: 2,
          );
      final edit = row('m1', {'id': 'thing:1', 'text': text, 'n': 0});
      final (:sql, :vars) = remoteBatch([edit]);
      expect(vars['data0'], {'n': 1});
      expect(vars['s0_text'], {
        'head': 5000,
        'tail': 5000,
        'text': 'XY',
        'length': text.length,
        'hash': joaat(text),
      });
      const throws = 'THROW "$spliceBase"';
      expect(
          sql,
          contains('LET \$was_text = \$id0.text; '
              'IF \$was_text = NONE OR \$was_text = NULL { $throws }; '
              'IF string::len(\$was_text) != \$s0_text.length OR '
              'crypto::joaat(\$was_text) != \$s0_text.hash { $throws }; '
              'UPDATE \$id0 MERGE { text: string::concat('
              'string::slice(\$was_text, 0, \$s0_text.head), \$s0_text.text, '
              'string::slice(\$was_text, \$s0_text.tail)), n: \$data0.n } '
              'RETURN NONE'));
      // Refused before, no text to compare with, or too much of it new: whole.
      for (final batch in [
        remoteBatch([edit], whole: {'m1'}),
        remoteBatch([row('m2', null)]),
        remoteBatch([
          row('m3', {'id': 'thing:1', 'text': 'z' * 9000, 'n': 0})
        ]),
      ]) {
        expect(batch.sql, contains('UPDATE \$id0 MERGE \$data0 RETURN NONE'));
        expect(batch.vars['data0'], {'text': edited, 'n': 1});
      }
    });

    test(
        'an in-doubt CREATE is a no-op when the server row matches every '
        'field no later in-doubt row of it may have changed', () {
      PendingMutationRow row(String id, MutationEventType type,
              String recordId, [Map<String, dynamic>? data]) =>
          PendingMutationRow(
            id: id,
            mutationType: type,
            recordId: recordId,
            tableName: 'thing',
            data: data,
            createdAt: 0,
            v: 2,
          );
      String was(int i, List<String> keys, [String sets = '']) =>
          'LET \$was$i = (SELECT * FROM ONLY \$id$i); IF ${[
            '(\$was$i = NONE)',
            for (final k in keys) '(\$was$i.$k != \$d${i}_$k)',
          ].join(' OR ')} { CREATE ONLY \$id$i SET '
          '${sets.isEmpty ? 'a = \$d${i}_a, b = \$d${i}_b' : sets} }';
      String statement(String sql, int i) => sql
          .split(';\n')[i]
          .replaceFirst(
              RegExp(r'^LET \$ok\d+ = \{ (IF !\$ok\d+ \{ THROW "[^"]+" \}; )?'),
              '')
          .replaceFirst(RegExp(r'; true \}$'), '');
      final c = MutationEventType.create;
      final u = MutationEventType.update;
      final batch = remoteBatch([
        row('m1', c, 'thing:1', {'a': 1, 'b': 1}),
        row('m2', u, 'thing:1', {'b': 2}),
        row('m3', c, 'thing:2', {'a': 1, 'b': 1}),
        row('m4', u, 'thing:2', {'a': 2}), // not in doubt: it never ran
        row('m5', c, 'thing:3', {'a': 1, 'b': 1}),
        row('m6', MutationEventType.delete, 'thing:3'),
        row('m7', c, 'thing:4', {'a': 1, 'b': 1}),
        row('m8', u, 'thing:9', {'a': 2}), // another record
        row('m9', u, 'thing:1'), // no payload: changes nothing
        row('m10', c, 'thing:5'),
      ], inDoubt: {
        'm1', 'm2', 'm3', 'm5', 'm6', 'm8', 'm9', 'm10'
      });
      expect(statement(batch.sql, 0), was(0, ['a'])); // b may be m2's
      expect(statement(batch.sql, 2), was(2, ['a', 'b']));
      // m6 may have deleted it and something else re-created it.
      expect(statement(batch.sql, 4), was(4, []));
      expect(statement(batch.sql, 6),
          'CREATE ONLY \$id6 SET a = \$d6_a, b = \$d6_b'); // strict
      expect(statement(batch.sql, 9),
          'LET \$was9 = (SELECT * FROM ONLY \$id9); IF (\$was9 = NONE) '
          '{ CREATE ONLY \$id9 SET  }');
    });
  });

  group('remoteBatch with acks', () {
    test(
        'every row records itself, and an in-doubt row skips once its client '
        'applied it or a later one', () {
      String id(String n, String client) =>
          '$pendingTable:1700000000000_000${n}_$client';
      final a = id('1', 'ca');
      final b = id('2', 'ca');
      final c = id('3', 'ca');
      const legacy = '$pendingTable:m9';
      PendingMutationRow row(String id, MutationEventType type,
              String recordId, [Map<String, dynamic>? data]) =>
          PendingMutationRow(
            id: id,
            mutationType: type,
            recordId: recordId,
            tableName: 'thing',
            data: data,
            createdAt: 0,
            v: 2,
          );
      final batch = remoteBatch([
        row(a, MutationEventType.update, 'thing:1', {'x': 1}),
        row(b, MutationEventType.delete, 'thing:2'),
        row(c, MutationEventType.create, 'thing:3', {'x': 1}),
        row(legacy, MutationEventType.delete, 'thing:4'),
      ], inDoubt: {
        a,
        b
      }, acks: true);
      String skip(int prev) => 'IF !\$ok$prev { THROW "$batchSkipped" }; ';
      String acked(int i) => "type::record('_00_client', [\$auth.id, \$c$i])";
      String ack(int i) =>
          'IF array::len((UPSERT ${acked(i)} SET last = \$m$i, '
          'at = time::now() RETURN VALUE id)) = 0 { THROW "$ackRefused" }';
      String inDoubt(int i, String skipped, String run) =>
          'LET \$last = ${acked(i)}.last; '
          'IF \$last != NONE AND \$a$i CONTAINS \$last { $skipped } '
          'ELSE { $run }';
      expect(batch.sql.split(';\n'), [
        // In doubt: skipped when the last applied id is it or a later one of
        // the same client's in-doubt rows.
        'LET \$ok0 = { ${inDoubt(0, '{ ok: true, applied: true }', ''
            "LET \$vk = type::record('_00_version', [\$id0]); "
            'LET \$vb = IF record::exists(\$vk) { \$vk.version }; '
            'UPDATE \$id0 MERGE \$data0 RETURN NONE; ${ack(0)}; '
            '{ ok: true, vb: \$vb, '
            'va: IF record::exists(\$vk) { \$vk.version }, '
            'ex: record::exists(\$id0) }')} }',
        'LET \$ok1 = { ${skip(0)}'
            '${inDoubt(1, 'true', 'DELETE \$id1; ${ack(1)}; true')} }',
        // Not in doubt: it records itself and runs.
        'LET \$ok2 = { ${skip(1)}CREATE ONLY \$id2 SET x = \$d2_x; '
            '${ack(2)}; true }',
        // A legacy id names no client: no ack.
        'LET \$ok3 = { ${skip(2)}DELETE \$id3; true }',
        'RETURN [\$ok0, \$ok1, \$ok2, \$ok3]',
      ]);
      expect(batch.vars['a0'], [a, b]);
      expect(batch.vars['a1'], [b]);
      expect(batch.vars['c0'], 'ca');
      expect(batch.vars['m2'], c);
      expect(batch.vars.containsKey('m3'), isFalse);
      expect(batch.vars.containsKey('a2'), isFalse);
    });

    test('an in-doubt row lists only its own client\'s in-doubt ids', () {
      PendingMutationRow row(String id) => PendingMutationRow(
            id: id,
            mutationType: MutationEventType.delete,
            recordId: 'thing:1',
            tableName: 'thing',
            createdAt: 0,
            v: 2,
          );
      const mine = '$pendingTable:1700000000000_0001_ca';
      const other = '$pendingTable:1700000000000_0002_cb';
      const later = '$pendingTable:1700000000000_0003_ca';
      const notInDoubt = '$pendingTable:1700000000000_0004_ca';
      final batch = remoteBatch(
          [row(mine), row(other), row(later), row(notInDoubt)],
          inDoubt: {mine, other, later},
          acks: true);
      expect(batch.vars['a0'], [mine, later]);
      expect(batch.vars['a1'], [other]);
      expect(batch.vars['a2'], [later]);
    });

    test('without acks nothing names _00_client', () {
      final batch = remoteBatch([
        const PendingMutationRow(
          id: '$pendingTable:1700000000000_0001_ca',
          mutationType: MutationEventType.delete,
          recordId: 'thing:1',
          tableName: 'thing',
          createdAt: 0,
          v: 2,
        ),
      ], inDoubt: {
        '$pendingTable:1700000000000_0001_ca'
      });
      expect(batch.sql, isNot(contains('_00_client')));
      expect(batch.sql.split(';\n').first,
          'LET \$ok0 = { DELETE \$id0; true }');
    });

    test('isClientAckError', () {
      expect(isClientAckError("The table '_00_client' does not exist"), isTrue);
      expect(ackRefused, 'sp00ky: the server refused the _00_client ack');
      expect(isClientAckError('An error occurred: $ackRefused'), isTrue);
      expect(isClientAckError('Database record `thing:1` already exists'),
          isFalse);
    });
  });

  group('updateProbes', () {
    test('read the last statement per row', () {
      Map<String, dynamic> probe(int? vb, int? va) => {
            'ok': true,
            if (vb != null) 'vb': vb,
            if (va != null) 'va': va,
            'ex': vb != null,
          };
      const ok = StatementResult.ok(null);
      final results = [
        ok,
        ok,
        ok,
        StatementResult.ok([true, probe(1, 2), probe(null, null)]),
      ];
      expect(updateProbes(results, 3), [
        null,
        const UpdateProbe(before: 1, after: 2, exists: true),
        const UpdateProbe(exists: false),
      ]);
      // No last statement (a cut answer), or an error in it: nothing known.
      expect(updateProbes(results.sublist(0, 3), 3), [null, null, null]);
      final failed = [
        ...results.sublist(0, 3),
        const StatementResult.err('boom'),
      ];
      expect(updateProbes(failed, 3), [null, null, null]);
    });

    test('a whole float reads as its int, anything else as nothing', () {
      final probes = updateProbes([
        const StatementResult.ok(null),
        const StatementResult.ok(null),
        const StatementResult.ok([
          {'vb': 3.0, 'va': 4},
          {'vb': 'x', 'va': double.nan, 'ex': 'yes'},
        ]),
      ], 2);
      expect(probes, [
        const UpdateProbe(before: 3, after: 4),
        const UpdateProbe(),
      ]);
    });
  });

  group('rollback plans', () {
    PendingMutationRow row(MutationEventType type,
            {Map<String, dynamic>? data}) =>
        PendingMutationRow(
          id: '_00_pending_mutations:m1',
          mutationType: type,
          recordId: 'thing:1',
          tableName: 'thing',
          data: data,
          createdAt: 1,
          v: 2,
        );

    test('a create reverts by delete', () {
      final plan = planRevert(row(MutationEventType.create, data: {'a': 1}), null);
      expect(plan.revert, RevertKind.full);
      expect(plan.ops.single, isA<DeleteOp>());
      expect(plan.circuit.op, IngestOp.delete);
    });

    test('update and delete restore beforeRecord, or are partial without it', () {
      final restored =
          planRevert(row(MutationEventType.update), {'a': 0, 'id': 'thing:1'});
      expect(restored.revert, RevertKind.full);
      expect((restored.ops.single as PutOp).data['a'], 0);
      expect(restored.circuit.op, IngestOp.update);

      final undeleted =
          planRevert(row(MutationEventType.delete), {'a': 0, 'id': 'thing:1'});
      expect(undeleted.circuit.op, IngestOp.create);

      final partial = planRevert(row(MutationEventType.update), null);
      expect(partial.revert, RevertKind.partial);
      expect(partial.ops, isEmpty);
    });

    test('failed rows: build, move, delete, parse', () {
      final pending = row(MutationEventType.update, data: {'a': 1});
      final failed = buildFailedRow(
        pending,
        const FailedMutationError(
            message: 'nope', kind: FailedErrorKind.application),
        {'a': 0},
        2,
        99,
        RevertKind.full,
      );
      expect(failedRecordId(failed.id), '_00_failed_mutations:m1');
      final ops = moveToFailedTx(failed);
      expect((ops[0] as PutOp).table, failedTable);
      expect((ops[1] as DeleteOp).table, pendingTable);

      final parsed = parseFailedRow({
        'id': '_00_failed_mutations:m1',
        ...failed.toJson(),
      })!;
      expect(parsed.id, '_00_pending_mutations:m1');
      expect(parsed.error.message, 'nope');
      expect(parsed.error.kind, FailedErrorKind.application);
      expect(parsed.attempts, 2);
      expect(parsed.failedAt, 99);
      expect(parsed.revert, RevertKind.full);
      expect(parsed.toPending().mutationType, MutationEventType.update);

      expect((deleteFailedRow('_00_pending_mutations:m1') as DeleteOp).id,
          '_00_failed_mutations:m1');
      expect((deletePendingRow('_00_pending_mutations:m1') as DeleteOp).id,
          '_00_pending_mutations:m1');
      expect(parseFailedRow(null), isNull);
      expect(sortFailedRows([parsed]).single.id, parsed.id);
    });
  });

  group('hydrateRowData', () {
    test('re-types record and datetime fields, keeps unknown keys', () {
      final row = PendingMutationRow(
        id: '_00_pending_mutations:m1',
        mutationType: MutationEventType.update,
        recordId: 'thing:1',
        tableName: 'thing',
        data: const {
          'owner': 'user:u1',
          'at': '2026-01-02T03:04:05Z',
          'extra': 7
        },
        createdAt: 0,
        v: 2,
      );
      const columns = <String, ColumnSchema>{
        'owner': ColumnSchema(recordId: true, type: 'record<user>'),
        'at': ColumnSchema(dateTime: true, type: 'datetime'),
      };
      final out = hydrateRowData(row, columns);
      expect(out.data!['owner'], isA<RecordId>());
      expect(out.data!['at'], isA<DateTime>());
      expect(out.data!['extra'], 7);
      // No data or no schema: unchanged.
      expect(identical(hydrateRowData(row, null), row), isTrue);
    });
  });
}
