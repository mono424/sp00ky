import 'package:spooky_core/src/kernel/effects.dart';
import 'package:spooky_core/src/kernel/events.dart';
import 'package:spooky_core/src/mutation/mutation_id.dart' show pendingTable;
import 'package:spooky_core/src/mutation/push_saga.dart';
import 'package:spooky_core/src/mutation/rows.dart';
import 'package:spooky_core/src/mutation/text_splice.dart' show spliceBase;
import 'package:spooky_core/src/state/client_state.dart';
import 'package:spooky_core/src/state/reducers.dart' as r;
import 'package:spooky_core/src/surreal/value.dart';
import 'package:spooky_core/src/testing/build.dart';
import 'package:spooky_core/src/testing/fake_adapters.dart' show FakeLocal;
import 'package:spooky_core/src/testing/run_pure.dart';
import 'package:spooky_core/src/types.dart';
import 'package:test/test.dart';

import '../saga_helpers.dart';

Map<String, dynamic> pendingDoc(
  String id, {
  String type = 'create',
  String recordId = 'thing:1',
  Map<String, dynamic>? data,
  Map<String, dynamic>? before,
}) =>
    {
      'id': '$pendingTable:$id',
      'mutationType': type,
      'recordId': recordId,
      'tableName': 'thing',
      if (data != null || type == 'create') 'data': data ?? {'title': 'x'},
      if (before != null) 'beforeRecord': before,
      'createdAt': 1,
      'v': 2,
    };

EffectHandler storeWith(Map<String, Map<String, dynamic>> docs) =>
    (e, __) => docs[(e as LocalGet).id];

/// The local store effects a drain uses, answered by [store].
Map<String, EffectHandler> onStore(FakeLocal store) => {
      'local.get': (e, __) =>
          store.get((e as LocalGet).table, e.id),
      'local.tx': (e, __) => store.tx((e as LocalTx).ops),
    };

/// An outbox UPDATE of `thing:1` built on [base], the local row at [local]
/// (its `_00_rv`, also the held version), and the server answering the batch
/// with the ledger probe [probe].
Future<(RunPureResult<void>, FakeLocal)> pushUpdateProbed(
    int? base, int local, Map<String, dynamic> probe,
    {int? named}) async {
  final store = FakeLocal((_, __) {}, rows: {
    pendingTable: {
      '$pendingTable:m1': pendingDoc('m1',
          type: 'update',
          data: {'title': 'b'},
          before: {
            'id': 'thing:1',
            'title': 'a',
            if (base != null) '_00_rv': base
          }),
    },
    'thing': {
      'thing:1': {'id': 'thing:1', 'title': 'b', '_00_rv': local},
    },
  });
  final out = await runPure<void>(
    (ctx) => drain(ctx, env()),
    state: buildState([
      if (named != null)
        buildEntry(
            def: buildDefinition(hash: 'q'),
            remoteArray: [('thing:1', named)]),
    ], [
      r.setVersions([('thing:1', local)]),
      r.outboxReplace([
        buildOutboxItem(
            id: '$pendingTable:m1', type: MutationEventType.update),
      ]),
    ]),
    handlers: defaults(over: {
      ...onStore(store),
      'remote.query': (_, __) => [
            const StatementResult.ok(null),
            StatementResult.ok([probe]),
          ],
    }),
  );
  expect(out.state.outbox.single.status, OutboxStatus.acked);
  return (out, store);
}

/// An outbox UPDATE row of `thing:1` built on [base].
Map<String, dynamic> updateDoc(String id, int base) => pendingDoc(id,
    type: 'update',
    data: {'title': 'b'},
    before: {'id': 'thing:1', '_00_rv': base});

Object? localRv(FakeLocal store) =>
    store.tables['thing']?['thing:1']?['_00_rv'];

void main() {
  group('drain', () {
    test('pushes in FIFO order, acks each accepted row, deletes its row',
        () async {
      final docs = {
        '$pendingTable:m1': pendingDoc('m1'),
        '$pendingTable:m2': pendingDoc('m2', recordId: 'thing:2'),
      };
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([
            buildOutboxItem(id: '$pendingTable:m1'),
            buildOutboxItem(id: '$pendingTable:m2', recordId: 'thing:2'),
          ]),
        ]),
        handlers: defaults(over: {
          'local.get': storeWith(docs),
          'remote.query': (_, __) => [
                const StatementResult.ok(null),
                const StatementResult.ok(null),
              ],
        }),
      );
      final sent = out.ofKind('remote.query').single as RemoteQuery;
      // One statement per row, and the last answers every row's block value.
      expect(sent.sql.split(';\n'), hasLength(3));
      expect(sent.write, isTrue,
          reason: 'a push must never overlap another on the socket');
      expect(out.state.outbox.map((i) => i.status),
          everyElement(OutboxStatus.acked));
      expect(out.ofKind('local.tx'), hasLength(2));
      expect(out.emitted.whereType<MutationSettledEvent>(), hasLength(2));
      expect(out.timers['ack-prune']!.ms, 30000);
      expect(out.dispatched.whereType<SyncOutcome>().single.ok, isTrue);
    });

    test(
        'a rejected statement rolls back only that row; the rows the server '
        'skipped after it go out again at once', () async {
      final docs = {
        '$pendingTable:m1': pendingDoc('m1'),
        '$pendingTable:m2': pendingDoc('m2', recordId: 'thing:2'),
      };
      final pushed = <List<String>>[];
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([
            buildOutboxItem(id: '$pendingTable:m1'),
            buildOutboxItem(id: '$pendingTable:m2', recordId: 'thing:2'),
          ]),
        ]),
        handlers: defaults(over: {
          'local.get': storeWith(docs),
          'remote.query': (e, __) {
            final vars = (e as RemoteQuery).vars!;
            pushed.add([
              for (final k in vars.keys)
                if (RegExp(r'^id\d+$').hasMatch(k))
                  '${(vars[k] as RecordId).id}'
            ]);
            return pushed.length == 1
                ? const [
                    StatementResult.err('permission denied'),
                    StatementResult.err('An error occurred: $batchSkipped'),
                  ]
                : const [StatementResult.ok(null)];
          },
        }),
      );
      expect(pushed, [
        ['1', '2'],
        ['2'],
      ]);
      expect(out.state.outbox.map((i) => i.id), ['$pendingTable:m2']);
      expect(out.state.outbox.single.status, OutboxStatus.acked);
      expect(out.state.outbox.single.attempts, 0);
      expect(out.state.failedCount, 1);
      expect(out.emitted.whereType<MutationRolledBackEvent>().single.mutationId,
          '$pendingTable:m1');
      expect(out.timers['outbox'], isNull);
      expect(out.dispatched.whereType<SyncOutcome>().map((o) => o.ok),
          everyElement(isTrue));
    });

    test(
        'an edit of a long text the server holds another version of goes out '
        'again whole, at once, and nothing is rolled back', () async {
      final text = 'some "scene" ' * 2000;
      Map<String, dynamic> doc(int n) => pendingDoc('m$n',
          type: 'update',
          recordId: 'thing:$n',
          data: {'title': '$text$n'},
          before: {'id': 'thing:$n', 'title': text, '_00_rv': 7});
      final pushed = <Map<String, dynamic>>[];
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([
            for (final n in [1, 2])
              buildOutboxItem(
                  id: '$pendingTable:m$n',
                  type: MutationEventType.update,
                  recordId: 'thing:$n'),
          ]),
        ]),
        handlers: defaults(over: {
          'local.get':
              storeWith({for (final n in [1, 2]) '$pendingTable:m$n': doc(n)}),
          'remote.query': (e, __) {
            pushed.add((e as RemoteQuery).vars!);
            return pushed.length == 1
                ? const [
                    StatementResult.err('An error occurred: $spliceBase'),
                    StatementResult.err('An error occurred: $batchSkipped'),
                  ]
                : const [StatementResult.ok(null), StatementResult.ok(null)];
          },
        }),
      );
      expect(pushed, hasLength(2));
      expect(pushed[0]['data0'], isEmpty);
      // The refused one whole, the other as before.
      expect(pushed[1]['data0'], {'title': '${text}1'});
      expect(pushed[1]['data1'], isEmpty);
      expect((pushed[1]['s1_title'] as Map)['text'], '2');
      expect(out.state.outbox.map((i) => i.status),
          everyElement(OutboxStatus.acked));
      expect(out.state.failedCount, 0);
      expect(out.timers['outbox'], isNull);
    });

    for (final thrown in [false, true]) {
      test(
          'a splice refused for any other reason '
          '(${thrown ? 'of the whole request' : 'of the row'}) goes out whole; '
          'only the whole write can be rejected', () async {
        final text = 'some "scene" ' * 2000;
        Future<RunPureResult<void>> run({required bool wholeToo}) async {
          final pushed = <Map<String, dynamic>>[];
          List<StatementResult> refuse(String message) => thrown
              ? throw StateError(message)
              : [StatementResult.err(message)];
          final out = await runPure<void>(
            (ctx) => drain(ctx, env()),
            state: buildState([], [
              r.outboxReplace([
                buildOutboxItem(
                    id: '$pendingTable:m1', type: MutationEventType.update)
              ]),
            ]),
            handlers: defaults(over: {
              'local.get': storeWith({
                '$pendingTable:m1': pendingDoc('m1',
                    type: 'update',
                    data: {'title': '$text!'},
                    before: {'id': 'thing:1', 'title': text, '_00_rv': 7})
              }),
              'remote.query': (e, __) {
                final vars = (e as RemoteQuery).vars!;
                if (!vars.containsKey('data0')) return const <StatementResult>[];
                pushed.add(vars);
                if (pushed.length == 1) {
                  return refuse(
                      'Incorrect arguments for function string::concat(). '
                      'Output must not exceed 1048576 bytes.');
                }
                return wholeToo
                    ? refuse('permission denied')
                    : [
                        const StatementResult.ok(null),
                        const StatementResult.ok([
                          {'ok': true, 'vb': 7, 'va': 8, 'ex': true}
                        ])
                      ];
              },
            }),
          );
          expect(pushed.map((vars) => (vars['data0'] as Map).keys.toList()), [
            <String>[],
            ['title']
          ]);
          return out;
        }

        final landed = await run(wholeToo: false);
        expect(landed.state.outbox.single.status, OutboxStatus.acked);
        final refused = await run(wholeToo: true);
        expect(refused.state.outbox, isEmpty);
        expect(refused.state.failedCount, 1);
      });
    }

    test('a transient server state keeps the tail queued instead of dropping it',
        () async {
      // The 2026-09-08 import loss: these read as application errors before,
      // so every queued CREATE behind a stalled database was rolled back.
      for (final message in const [
        'Transaction conflict: Resource busy',
        'Specify a namespace to use',
        // sp00ky's own ingest event could not post to the scheduler (down,
        // past its TIMEOUT, 5xx): an outage, not the mutation's fault.
        'Error while processing event _00_thing_mutation: There was an error '
            'processing a remote HTTP request: error sending request for url '
            '(http://scheduler:9667/ingest)',
        'Error while processing event _00_thing_mutation: There was an error '
            'processing a remote HTTP request: 503 Service Unavailable',
      ]) {
        final out = await runPure<void>(
          (ctx) => drain(ctx, env()),
          state: buildState([], [
            r.outboxReplace([buildOutboxItem(id: '$pendingTable:m1')]),
          ]),
          handlers: defaults(over: {
            'local.get': storeWith({'$pendingTable:m1': pendingDoc('m1')}),
            'remote.query': (_, __) => [StatementResult.err(message)],
          }),
        );
        expect(out.state.outbox, hasLength(1), reason: message);
        expect(out.state.failedCount, 0, reason: message);
        expect(out.timers['outbox'], isNotNull, reason: message);
      }
    });

    test('a thrown transport failure backs off and stops', () async {
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([buildOutboxItem(id: '$pendingTable:m1')]),
        ]),
        handlers: defaults(over: {
          'local.get': storeWith({'$pendingTable:m1': pendingDoc('m1')}),
          'remote.query': (_, __) => throw StateError('socket closed'),
        }),
      );
      expect(out.state.outbox.single.attempts, 1);
      expect(out.timers['outbox']!.ms, 500);
      expect(out.state.failedCount, 0);
      // No answer: the server may have committed it.
      expect(out.state.outbox.single.inDoubt, isTrue);
    });

    test(
        'a push whose answer was lost goes out again with CREATEs that accept '
        'their own earlier commit', () async {
      final docs = {
        '$pendingTable:m1': pendingDoc('m1'),
        '$pendingTable:m2': pendingDoc('m2', recordId: 'thing:2'),
      };
      final pushed = <String>[];
      Object? push(Effect<Object?> e, PureContext _) {
        pushed.add((e as RemoteQuery).sql);
        // The server ran the batch; the answer never came back.
        if (pushed.length == 1) {
          throw StateError('Remote request timed out after 15000ms');
        }
        return const [StatementResult.ok(null), StatementResult.ok(null)];
      }

      final lost = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([
            buildOutboxItem(id: '$pendingTable:m1'),
            buildOutboxItem(id: '$pendingTable:m2', recordId: 'thing:2'),
          ]),
        ]),
        handlers: defaults(over: {
          'local.get': storeWith(docs),
          'remote.query': push,
        }),
      );
      expect(lost.state.outbox.map((i) => i.inDoubt), [true, true]);
      expect(lost.timers['outbox']!.ms, 500);
      final again = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: lost.state,
        handlers: defaults(over: {
          'local.get': storeWith(docs),
          'remote.query': push,
        }),
      );
      String tolerant(int i) =>
          'LET \$was$i = (SELECT * FROM ONLY \$id$i); '
          'IF (\$was$i = NONE) OR (\$was$i.title != \$d${i}_title) '
          '{ CREATE ONLY \$id$i SET title = \$d${i}_title }';
      expect(pushed.first, isNot(contains(r'$was')));
      expect(pushed.last.split(';\n'), [
        'LET \$ok0 = { ${tolerant(0)}; true }',
        'LET \$ok1 = { IF !\$ok0 { THROW "$batchSkipped" }; '
            '${tolerant(1)}; true }',
        'RETURN [\$ok0, \$ok1]',
      ]);
      expect(again.emitted.whereType<MutationRolledBackEvent>(), isEmpty);
      expect(again.state.outbox.map((i) => i.status),
          everyElement(OutboxStatus.acked));
    });

    test('a short result list is a cut: the rest stays queued', () async {
      final docs = {
        '$pendingTable:m1': pendingDoc('m1'),
        '$pendingTable:m2': pendingDoc('m2', recordId: 'thing:2'),
      };
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([
            buildOutboxItem(id: '$pendingTable:m1'),
            buildOutboxItem(id: '$pendingTable:m2', recordId: 'thing:2'),
          ]),
        ]),
        handlers: defaults(over: {
          'local.get': storeWith(docs),
          'remote.query': (_, __) => [const StatementResult.ok(null)],
        }),
      );
      expect(out.state.outbox.map((i) => i.status),
          [OutboxStatus.acked, OutboxStatus.pending]);
      // No answer says whether the second one ran.
      expect(out.state.outbox.map((i) => i.inDoubt), [false, true]);
      expect(out.timers['outbox'], isNotNull);
      expect(out.dispatched.whereType<SyncOutcome>().single.ok, isFalse);
    });

    test('a request rejected as a whole rolls back the head and continues',
        () async {
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([buildOutboxItem(id: '$pendingTable:m1')]),
        ]),
        handlers: defaults(over: {
          'local.get': storeWith({'$pendingTable:m1': pendingDoc('m1')}),
          'remote.query': (_, __) => throw StateError('parse error in query'),
        }),
      );
      expect(out.state.outbox, isEmpty);
      expect(out.state.failedCount, 1);
    });

    test('a pending row the store no longer has is dropped from the outbox',
        () async {
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([buildOutboxItem(id: '$pendingTable:gone')]),
        ]),
        handlers: defaults(),
      );
      expect(out.state.outbox, isEmpty);
      expect(out.ofKind('remote.query'), isEmpty);
    });

    test('an empty outbox does nothing', () async {
      final out = await runPure<void>((ctx) => drain(ctx, env()),
          handlers: defaults());
      expect(out.log, hasLength(1));
    });

    test('stored payloads are re-typed from the schema before pushing',
        () async {
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([buildOutboxItem(id: '$pendingTable:m1')]),
        ]),
        handlers: defaults(over: {
          'local.get': storeWith({
            '$pendingTable:m1': pendingDoc('m1',
                type: 'update', data: {'owner': 'user:u1'})
          }),
          'remote.query': (_, __) => [const StatementResult.ok(null)],
        }),
      );
      final sent = out.ofKind('remote.query').single as RemoteQuery;
      expect(sent.vars!['data0'], isA<Map>());
      expect((sent.vars!['data0'] as Map)['owner'].runtimeType.toString(),
          'RecordId');
    });
  });

  group('acked UPDATE versions', () {
    Map<String, dynamic> probe(int vb, int va) =>
        {'ok': true, 'vb': vb, 'va': va, 'ex': true};

    test('an update the server built on the same version keeps the guess',
        () async {
      final (out, store) = await pushUpdateProbed(1, 2, probe(1, 2));
      expect(out.state.versions['thing:1'], 2);
      expect(localRv(store), 2);
      expect(out.dispatched.whereType<FetchRows>(), isEmpty);
    });

    test('an update that changed nothing on the server lowers the guess',
        () async {
      // SurrealDB wrote nothing, so the ledger stayed at 1: holding 2 would
      // hide the next client's write (version 2) for good.
      final (out, store) = await pushUpdateProbed(1, 2, probe(1, 1));
      expect(out.state.versions['thing:1'], 1);
      expect(localRv(store), 1);
      expect(out.dispatched.whereType<FetchRows>(), isEmpty);
    });

    test(
        "a debounced write's inflated local version comes down to the "
        "server's", () async {
      // Five merged keystrokes bumped the local row five times; the server saw
      // one UPDATE.
      final (out, store) = await pushUpdateProbed(1, 6, probe(1, 2));
      expect(out.state.versions['thing:1'], 2);
      expect(localRv(store), 2);
    });

    test(
        "an update built on an older version than the server's drops the row "
        'for a fetch', () async {
      // Another client's write (version 2) landed first: the local body lacks
      // it whatever version the server ends at.
      final (out, store) = await pushUpdateProbed(1, 2, probe(2, 2));
      expect(out.state.versions.containsKey('thing:1'), isFalse);
      expect(localRv(store), 0);
      expect(out.dispatched.whereType<FetchRows>(), hasLength(1));
    });

    test(
        'a newer body landed under the write before its answer came: it is '
        'fetched again, the write is not on top of it on the server', () async {
      // Written as 2, then another client wrote 3. That body came first and
      // took the write, still queued here, on top.
      final (out, store) = await pushUpdateProbed(1, 3, probe(1, 2), named: 3);
      expect(out.state.versions['thing:1'], 2);
      expect(localRv(store), 2);
      expect(out.dispatched.whereType<FetchRows>(), hasLength(1));
      // Nothing known of the row before the write: the body is no server
      // version.
      final (unknown, _) =
          await pushUpdateProbed(null, 3, probe(1, 2), named: 3);
      expect(unknown.state.versions.containsKey('thing:1'), isFalse);
      expect(unknown.dispatched.whereType<FetchRows>(), hasLength(1));
    });

    test('tells whether another write came before an acked update', () async {
      Future<bool> said(int? base, Map<String, dynamic> probe) async {
        final (out, _) = await pushUpdateProbed(base, 2, probe);
        return out.emitted
            .whereType<MutationSettledEvent>()
            .single
            .uncontested;
      }

      expect(await said(1, probe(1, 2)), isTrue);
      expect(await said(1, probe(2, 3)), isFalse);
      // Not known: no version of the row then, none in the answer, or the row
      // gone.
      expect(await said(null, probe(1, 2)), isFalse);
      expect(await said(1, {'ok': true}), isFalse);
      expect(await said(1, {'ok': true, 'ex': false}), isFalse);
    });

    test('an update of a row another client deleted drops the guess',
        () async {
      // The guess (3, two optimistic bumps) is what a re-create of the id
      // after the delete (create 1, delete 2, create 3) gets.
      final (out, store) =
          await pushUpdateProbed(2, 3, {'ok': true, 'ex': false});
      expect(out.state.versions.containsKey('thing:1'), isFalse);
      expect(localRv(store), 0);
      expect(out.dispatched.whereType<FetchRows>(), isEmpty);
    });

    test('a probe without ledger versions changes nothing', () async {
      final (out, store) = await pushUpdateProbed(1, 2, {'ok': true});
      expect(out.state.versions['thing:1'], 2);
      expect(localRv(store), 2);
      expect(out.dispatched.whereType<FetchRows>(), isEmpty);
    });

    test('a later write of the row still pending leaves the guess alone',
        () async {
      // m2 will move the row again, so what m1 left is not the final word.
      final store = FakeLocal((_, __) {}, rows: {
        pendingTable: {
          '$pendingTable:m1': pendingDoc('m1',
              type: 'update', data: {'title': 'b'}, before: {'_00_rv': 1}),
          '$pendingTable:m2': pendingDoc('m2',
              type: 'update', data: {'title': 'c'}, before: {'_00_rv': 2}),
        },
        'thing': {
          'thing:1': {'id': 'thing:1', 'title': 'c', '_00_rv': 3},
        },
      });
      final out = await runPure<void>(
        (ctx) => drain(ctx, env(outboxBatchSize: 1)),
        state: buildState([], [
          r.setVersions([('thing:1', 3)]),
          r.outboxReplace([
            buildOutboxItem(
                id: '$pendingTable:m1', type: MutationEventType.update),
            buildOutboxItem(
                id: '$pendingTable:m2', type: MutationEventType.update),
          ]),
        ]),
        handlers: defaults(over: {
          ...onStore(store),
          'remote.query': (e, __) {
            final title = (e as RemoteQuery).vars!['data0']['title'];
            return [
              const StatementResult.ok(null),
              StatementResult.ok([title == 'b' ? probe(1, 1) : probe(1, 2)]),
            ];
          },
        }),
      );
      expect(out.state.outbox.map((i) => i.status),
          everyElement(OutboxStatus.acked));
      // m1 changed nothing (the ledger stayed at 1) and m2 was built on the 1
      // m1 left, not on the 2 its own beforeRecord guessed: no reset, and once
      // nothing is pending the guess comes down to m2's 2.
      expect(out.dispatched.whereType<FetchRows>(), isEmpty);
      expect(out.state.versions['thing:1'], 2);
      expect(localRv(store), 2);
      expect(out.state.updateBases, isEmpty,
          reason: 'nothing of the row is pending any more');
    });

    test('the next update is judged against what the last one left across '
        'drains', () async {
      // m1 changed nothing (the server stayed at 1) while a debounced patch of
      // the row was built on m1's guess (2). Another client then took the
      // server to 2; the patch flushes in a later drain and must not take
      // that 2 for its own base.
      final store = FakeLocal((_, __) {}, rows: {
        pendingTable: {'$pendingTable:m1': updateDoc('m1', 1)},
        'thing': {
          'thing:1': {'id': 'thing:1', '_00_rv': 3},
        },
      });
      final answers = [probe(1, 1), probe(2, 3)];
      final handlers = defaults(over: {
        ...onStore(store),
        'remote.query': (_, __) => [
              const StatementResult.ok(null),
              StatementResult.ok([answers.removeAt(0)]),
            ],
      });
      final first = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.setVersions([('thing:1', 3)]),
          r.outboxReplace([
            buildOutboxItem(
                id: '$pendingTable:m1', type: MutationEventType.update),
          ]),
          r.mergePendingWrite(const PendingWrite(
            key: 'thing:1',
            table: 'thing',
            recordId: 'thing:1',
            data: {'title': 'c'},
            before: {'id': 'thing:1', '_00_rv': 2},
            firstAt: 0,
            mutationId: '$pendingTable:m2',
          )),
        ]),
        handlers: handlers,
      );
      expect(first.state.updateBases['thing:1'], 1);
      // The flush queues the patch's row; the next drain pushes it.
      store.tables[pendingTable]!['$pendingTable:m2'] = updateDoc('m2', 2);
      final second = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: r.compose([
          r.clearPendingWrite('thing:1'),
          r.outboxPush(buildOutboxItem(
              id: '$pendingTable:m2', type: MutationEventType.update)),
        ])(first.state),
        handlers: handlers,
      );
      expect(second.state.versions.containsKey('thing:1'), isFalse);
      expect(second.state.updateBases, isEmpty);
      expect(localRv(store), 0);
      expect(second.dispatched.whereType<FetchRows>(), hasLength(1));
    });

    test('an in-doubt update has no trusted base', () async {
      // A lost answer, or a row loaded at boot: an earlier attempt may have
      // committed, so a matching base proves nothing.
      final store = FakeLocal((_, __) {}, rows: {
        pendingTable: {'$pendingTable:m1': updateDoc('m1', 1)},
        'thing': {
          'thing:1': {'id': 'thing:1', '_00_rv': 2},
        },
      });
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.setVersions([('thing:1', 2)]),
          r.outboxReplace([
            buildOutboxItem(
                id: '$pendingTable:m1',
                type: MutationEventType.update,
                inDoubt: true),
          ]),
        ]),
        handlers: defaults(over: {
          ...onStore(store),
          'remote.query': (_, __) => [
                const StatementResult.ok(null),
                StatementResult.ok([probe(1, 2)]),
              ],
        }),
      );
      expect(out.state.versions.containsKey('thing:1'), isFalse);
      expect(localRv(store), 0);
      expect(out.dispatched.whereType<FetchRows>(), hasLength(1));
    });

    test('an in-doubt update the server skipped as applied asks for a fetch',
        () async {
      // Its earlier attempt committed: the answer carries no versions, and the
      // server may have moved on since.
      final store = FakeLocal((_, __) {}, rows: {
        pendingTable: {'$pendingTable:m1': updateDoc('m1', 1)},
        'thing': {
          'thing:1': {'id': 'thing:1', '_00_rv': 2},
        },
      });
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.setVersions([('thing:1', 2)]),
          r.outboxReplace([
            buildOutboxItem(
                id: '$pendingTable:m1',
                type: MutationEventType.update,
                inDoubt: true),
          ]),
        ]),
        handlers: defaults(over: {
          ...onStore(store),
          'remote.query': (_, __) => [
                const StatementResult.ok(null),
                const StatementResult.ok([
                  {'ok': true, 'applied': true}
                ]),
              ],
        }),
      );
      expect(out.state.outbox.single.status, OutboxStatus.acked);
      expect(out.state.versions.containsKey('thing:1'), isFalse);
      expect(localRv(store), 0);
      expect(out.dispatched.whereType<FetchRows>(), hasLength(1));
    });

    test('an acked write without a probe leaves no trusted base', () async {
      PendingWrite patch() => const PendingWrite(
            key: 'thing:1',
            table: 'thing',
            recordId: 'thing:1',
            data: {'title': 'c'},
            before: null,
            firstAt: 0,
            mutationId: '$pendingTable:m2',
          );
      Future<RunPureResult<void>> ack(String type) => runPure<void>(
            (ctx) => drain(ctx, env()),
            state: buildState([], [
              r.setUpdateBase('thing:1', 1),
              r.outboxReplace([buildOutboxItem(id: '$pendingTable:m1')]),
              r.mergePendingWrite(patch()),
            ]),
            handlers: defaults(over: {
              'local.get': storeWith({
                '$pendingTable:m1':
                    pendingDoc('m1', type: type, data: {'title': 'b'}),
              }),
              // An older server answer: no probe statement.
              'remote.query': (_, __) => [const StatementResult.ok(null)],
            }),
          );
      // An UPDATE with a write of the row still pending: unknown.
      expect((await ack('update')).state.updateBases['thing:1'], noBase);
      // A CREATE or DELETE starts the record over.
      expect((await ack('create')).state.updateBases, isEmpty);
      expect((await ack('delete')).state.updateBases, isEmpty);
    });
  });

  group('client acks', () {
    test('a server without _00_client gets the push again without acks',
        () async {
      const id = '$pendingTable:1700000000000_0001_ca';
      // The refusal as a statement error, then as a whole-request error.
      for (final thrown in [false, true]) {
        final pushed = <String>[];
        final out = await runPure<void>(
          (ctx) => drain(ctx, env()),
          state: buildState([], [
            r.setIdentity(userId: 'user:u1'),
            r.outboxReplace([buildOutboxItem(id: id)]),
          ]),
          handlers: defaults(over: {
            'local.get':
                storeWith({id: pendingDoc('1700000000000_0001_ca')}),
            'remote.query': (e, __) {
              final sql = (e as RemoteQuery).sql;
              pushed.add(sql);
              if (sql.contains('_00_client')) {
                const refused = "The table '_00_client' does not exist";
                if (thrown) throw StateError(refused);
                return const [
                  StatementResult.err(refused),
                  StatementResult.ok([null]),
                ];
              }
              return const [
                StatementResult.ok(null),
                StatementResult.ok([true]),
              ];
            },
          }),
        );
        expect(pushed, hasLength(2), reason: 'thrown: $thrown');
        expect(pushed.first, contains("UPSERT type::record('_00_client'"));
        expect(pushed.last, isNot(contains('_00_client')));
        expect(out.state.clientAcksUnsupported, isTrue);
        expect(out.state.failedCount, 0, reason: 'not a rejection');
        expect(out.emitted.whereType<MutationRolledBackEvent>(), isEmpty);
        expect(out.state.outbox.single.status, OutboxStatus.acked);
        expect(
            out.emitted
                .whereType<LogEvent>()
                .where((l) => l.message.contains('pushing without acks')),
            hasLength(1));
      }
    });

    test('a signed-out client pushes without acks', () async {
      const id = '$pendingTable:1700000000000_0001_ca';
      final out = await runPure<void>(
        (ctx) => drain(ctx, env()),
        state: buildState([], [
          r.outboxReplace([buildOutboxItem(id: id)]),
        ]),
        handlers: defaults(over: {
          'local.get': storeWith({id: pendingDoc('1700000000000_0001_ca')}),
          'remote.query': (_, __) => [const StatementResult.ok(null)],
        }),
      );
      final sent = out.ofKind('remote.query').single as RemoteQuery;
      expect(sent.sql, isNot(contains('_00_client')));
    });
  });

  group('rollback', () {
    PendingMutationRow row(MutationEventType type,
            {Map<String, dynamic>? before}) =>
        PendingMutationRow(
          id: '$pendingTable:m1',
          mutationType: type,
          recordId: 'thing:1',
          tableName: 'thing',
          data: const {'title': 'x'},
          beforeRecord: before,
          createdAt: 1,
          v: 2,
        );

    const err = FailedMutationError(
        message: 'nope', kind: FailedErrorKind.application);

    test('a create: tray move first, then the local delete and circuit DELETE',
        () async {
      final out = await runPure<void>(
        (ctx) => rollback(ctx, env(), row(MutationEventType.create), err),
        state: buildState([
          buildEntry(def: buildDefinition(hash: 'a'))
        ], [
          r.setVersions([('thing:1', 1)]),
          r.outboxReplace([buildOutboxItem(id: '$pendingTable:m1')]),
        ]),
        handlers: defaults(),
      );
      final txs = out.ofKind('local.tx').cast<LocalTx>().toList();
      expect(txs, hasLength(2));
      expect((txs[0].ops[0] as PutOp).table, failedTable,
          reason: 'the tray row is written before anything is undone');
      expect(txs[1].ops.single, isA<DeleteOp>());
      expect(out.state.versions.containsKey('thing:1'), isFalse);
      expect(out.state.outbox, isEmpty);
      expect(out.state.failedCount, 1);
      expect(out.state.dirty, contains('a'));
      expect(out.emitted.whereType<TrayChangedEvent>().single.count, 1);
    });

    test('a rollback asks for the server rows', () async {
      // A rejected create of an id another client won leaves no local row; a
      // reverted update may leave a stale one. The fetch pulls the server's.
      for (final type in MutationEventType.values) {
        final out = await runPure<void>(
          (ctx) => rollback(ctx, env(), row(type, before: {'_00_rv': 1}), err),
          handlers: defaults(),
        );
        expect(out.dispatched.whereType<FetchRows>(), hasLength(1),
            reason: type.name);
      }
    });

    test('an update restores beforeRecord and its version', () async {
      final out = await runPure<void>(
        (ctx) => rollback(
            ctx,
            env(),
            row(MutationEventType.update,
                before: {'id': 'thing:1', 'title': 'old', '_00_rv': 4}),
            err),
        handlers: defaults(),
      );
      final restore = out.ofKind('local.tx').cast<LocalTx>().last;
      expect((restore.ops.single as PutOp).data['title'], 'old');
      expect(out.state.versions['thing:1'], 4);
    });

    test('a legacy row with no beforeRecord asks the server for it', () async {
      final out = await runPure<void>(
        (ctx) => rollback(ctx, env(), row(MutationEventType.update), err),
        handlers: defaults(over: {
          'remote.query': (_, __) => [
                const StatementResult.ok(
                    {'id': 'thing:1', 'title': 'server', '_00_rv': 9})
              ],
        }),
      );
      expect(out.state.versions['thing:1'], 9);
    });

    test('an unreachable server leaves the revert partial, not wrong',
        () async {
      final out = await runPure<void>(
        (ctx) => rollback(ctx, env(), row(MutationEventType.update), err),
        handlers: defaults(over: {
          'remote.query': (_, __) => throw StateError('socket closed'),
        }),
      );
      // Only the tray move ran: nothing can be restored without a before row.
      expect(out.ofKind('local.tx'), hasLength(1));
      expect(out.state.failedCount, 1);
    });

    test('every local step is best-effort', () async {
      final out = await runPure<void>(
        (ctx) => rollback(ctx, env(), row(MutationEventType.create), err),
        handlers: defaults(over: {
          'local.tx': (_, __) => throw StateError('disk full'),
          'ssp.ingest': (_, __) => throw StateError('circuit gone'),
        }),
      );
      expect(out.state.failedCount, 1);
      expect(out.emitted.whereType<LogEvent>(), hasLength(3));
    });
  });

  group('loadOutbox', () {
    test('mirrors pending rows, trays unreplayable ones, starts a drain',
        () async {
      final out = await runPure<void>(
        (ctx) => loadOutbox(ctx, env()),
        handlers: defaults(over: {
          'local.getAll': (e, __) => (e as LocalGetAll).table == pendingTable
              ? [
                  pendingDoc('m2'),
                  pendingDoc('m1'),
                  // A create with no payload can never be replayed.
                  {
                    'id': '$pendingTable:m3',
                    'mutationType': 'create',
                    'recordId': 'thing:3',
                  },
                ]
              : <Map<String, dynamic>>[],
        }),
      );
      expect(out.state.outbox.map((i) => i.id),
          ['$pendingTable:m1', '$pendingTable:m2'],
          reason: 'the drain order is id order');
      expect(out.state.outbox.map((i) => i.inDoubt), everyElement(isTrue),
          reason: 'a run that died mid-push may have sent them');
      expect(out.emitted.whereType<MutationRolledBackEvent>(), hasLength(1));
      expect(out.dispatched.whereType<Drain>(), hasLength(1));
    });

    test('an empty outbox starts no drain', () async {
      final out = await runPure<void>(
        (ctx) => loadOutbox(ctx, env()),
        handlers: defaults(),
      );
      expect(out.dispatched, isEmpty);
    });
  });
}
