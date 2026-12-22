import 'package:spooky_core/src/kernel/effects.dart';
import 'package:spooky_core/src/kernel/events.dart';
import 'package:spooky_core/src/mutation/mutation_id.dart' show pendingTable;
import 'package:spooky_core/src/query/fetch_saga.dart';
import 'package:spooky_core/src/state/client_state.dart';
import 'package:spooky_core/src/state/lifecycle.dart';
import 'package:spooky_core/src/state/reducers.dart' as r;
import 'package:spooky_core/src/testing/build.dart';
import 'package:spooky_core/src/testing/fake_adapters.dart' show FakeLocal;
import 'package:spooky_core/src/testing/run_pure.dart';
import 'package:spooky_core/src/types.dart' show MutationEventType;
import 'package:spooky_core/src/utils/parser.dart' show ColumnSchema;
import 'package:test/test.dart';

import '../saga_helpers.dart';

ClientState primed(List<QueryEntry> entries, [List<r.Reducer> extra = const []]) =>
    r.setIdentity(primed: true)(buildState(entries, extra));

QueryEntry liveQuery(String hash, List<(String, int)> remoteArray) => buildEntry(
      def: buildDefinition(hash: hash),
      lifecycle: const QueryLifecycle(
          phase: QueryPhase.live,
          remote: RemotePhase.registered,
          fetchDepth: 0,
          notified: false),
      remoteArray: remoteArray,
    );

Map<String, dynamic> body(String id, {String title = 't', int extra = 0}) =>
    {'id': id, 'title': title, 'serverOnly': extra};

void main() {
  test('waits for the prime and returns on an empty plan', () async {
    final out = await runPure<void>(
      (ctx) => fetchRows(ctx, env()),
      state: primed([], [r.patchSync(fetchAttempts: 3)]),
      handlers: defaults(),
    );
    expect(out.ofKind('remote.query'), isEmpty);
    expect(out.state.sync.fetchAttempts, 0);
  });

  test('fetches the deduped set once, writes and ingests bodies, balances depth',
      () async {
    final out = await runPure<void>(
      (ctx) => fetchRows(ctx, env()),
      state: primed([
        liveQuery('a', [('thing:1', 1), ('thing:2', 1)]),
        liveQuery('b', [('thing:2', 3)]),
      ]),
      handlers: defaults(over: {
        'remote.query': (_, __) => [
              StatementResult.ok([body('thing:1'), body('thing:2')])
            ],
      }),
    );
    expect(out.ofKind('remote.query'), hasLength(1),
        reason: 'a row shared by two queries is fetched once');
    final tx = out.ofKind('local.tx').single as LocalTx;
    expect(tx.ops, hasLength(2));
    // The highest requested version wins and lands on the body.
    final second = tx.ops[1] as PutOp;
    expect(second.data['_00_rv'], 3);
    expect(second.data.containsKey('serverOnly'), isFalse,
        reason: 'the schema strips fields the client does not declare');
    expect(out.state.versions, {'thing:1': 1, 'thing:2': 3});
    expect(out.ofKind('ssp.ingest'), hasLength(1));
    for (final e in out.state.queries.values) {
      expect(e.lifecycle.fetchDepth, 0);
    }
    expect(out.dispatched.whereType<SyncOutcome>().single.ok, isTrue);
  });

  test('a body the server never returns is remembered at the asked version',
      () async {
    final out = await runPure<void>(
      (ctx) => fetchRows(ctx, env()),
      state: primed([
        liveQuery('a', [('thing:1', 1), ('thing:gone', 4)])
      ]),
      handlers: defaults(over: {
        'remote.query': (_, __) => [
              StatementResult.ok([body('thing:1')])
            ],
      }),
    );
    // Without this the plan would ask for `thing:gone` forever.
    expect(out.state.versions['thing:gone'], 4);
    expect(out.ofKind('remote.query'), hasLength(1));
  });

  test('failures back off and stop the loop', () async {
    Future<RunPureResult<void>> run(EffectHandler answer) => runPure(
          (ctx) => fetchRows(ctx, env()),
          state: primed([
            liveQuery('a', [('thing:1', 1)])
          ]),
          handlers: defaults(over: {'remote.query': answer}),
        );

    for (final answer in <EffectHandler>[
      (_, __) => throw StateError('socket closed'),
      (_, __) => [const StatementResult.err('permission denied')],
      (_, __) => [const StatementResult.ok('not a list')],
      (_, __) => <StatementResult>[],
    ]) {
      final out = await run(answer);
      expect(out.state.sync.fetchAttempts, 1);
      expect(out.timers['fetch']!.ms, 500);
      expect(out.dispatched.whereType<SyncOutcome>().single.ok, isFalse);
      expect(out.state.queries['a']!.lifecycle.fetchDepth, 0);
    }
  });

  test('a failing local write is a failure; a failing ingest is only logged',
      () async {
    final writeFailed = await runPure<void>(
      (ctx) => fetchRows(ctx, env()),
      state: primed([
        liveQuery('a', [('thing:1', 1)])
      ]),
      handlers: defaults(over: {
        'remote.query': (_, __) => [
              StatementResult.ok([body('thing:1')])
            ],
        'local.tx': (_, __) => throw StateError('disk full'),
      }),
    );
    expect(writeFailed.timers['fetch'], isNotNull);
    expect(writeFailed.state.versions, isEmpty);

    final ingestFailed = await runPure<void>(
      (ctx) => fetchRows(ctx, env()),
      state: primed([
        liveQuery('a', [('thing:1', 1)])
      ]),
      handlers: defaults(over: {
        'remote.query': (_, __) => [
              StatementResult.ok([body('thing:1')])
            ],
        'ssp.ingest': (_, __) => throw StateError('circuit busy'),
      }),
    );
    expect(ingestFailed.timers['fetch'], isNull);
    expect(ingestFailed.state.versions['thing:1'], 1);
    expect(ingestFailed.emitted.whereType<LogEvent>().single.level,
        LogLevel.warn);
  });

  test('loops until the plan is empty', () async {
    // The first pass lands thing:1, which leaves thing:2 (added meanwhile).
    var round = 0;
    final out = await runPure<void>(
      (ctx) => fetchRows(ctx, env()),
      state: primed([
        liveQuery('a', [('thing:1', 1), ('thing:2', 1)])
      ]),
      handlers: defaults(over: {
        'remote.query': (_, __) {
          round++;
          return [
            StatementResult.ok([body('thing:1'), body('thing:2')])
          ];
        },
      }),
    );
    expect(round, 1, reason: 'one chunk covers both ids');
    expect(out.state.versions.length, 2);
  });

  group('landChunk clears optional fields the server no longer sends', () {
    const schema = <String, dynamic>{
      'thing': {
        'columns': <String, ColumnSchema>{
          'title': ColumnSchema(type: 'string'),
          'club': ColumnSchema(recordId: true, optional: true),
          'note': ColumnSchema(type: 'string', optional: true),
        }
      },
    };

    test('names absent optional columns on the merge op, not in the body',
        () async {
      final out = await runPure<void>(
        (ctx) => fetchRows(ctx, env(schema: schema)),
        state: primed([
          liveQuery('a', [('thing:1', 2)])
        ]),
        handlers: defaults(over: {
          'remote.query': (_, __) => [
                StatementResult.ok([
                  {'id': 'thing:1', 'title': 't', 'note': 'n'}
                ])
              ],
        }),
      );
      final put =
          (out.ofKind('local.tx').single as LocalTx).ops.single as PutOp;
      expect(put.mode, WriteMode.merge);
      expect(put.clear, ['club']);
      expect(put.data.containsKey('club'), isFalse,
          reason:
              'the body doubles as the circuit record: no null placeholders');
      final ingest =
          (out.ofKind('ssp.ingest').single as SspIngest).records.single;
      expect(ingest.record.containsKey('club'), isFalse);
    });

    test('a landed body removes a field cleared upstream from the store',
        () async {
      final local = FakeLocal((_, __) {}, rows: {
        'thing': {
          'thing:1': {
            'id': 'thing:1',
            'title': 'old',
            'club': 'club:9',
            '_00_rv': 1,
            '_00_crdt': 'blob',
          }
        }
      });
      final out = await runPure<void>(
        (ctx) => fetchRows(ctx, env(schema: schema)),
        state: primed([
          liveQuery('a', [('thing:1', 2)])
        ]),
        handlers: defaults(over: {
          'remote.query': (_, __) => [
                StatementResult.ok([
                  {'id': 'thing:1', 'title': 'new'}
                ])
              ],
        }),
      );
      local.tx((out.ofKind('local.tx').single as LocalTx).ops);
      final row = local.tables['thing']!['thing:1']!;
      expect(row.containsKey('club'), isFalse);
      expect(row['title'], 'new');
      expect(row['_00_rv'], 2);
      expect(row['_00_crdt'], 'blob', reason: 'local bookkeeping survives');
    });
  });

  group('landChunk and the own updates still queued', () {
    Map<String, dynamic> queued(String id, Map<String, dynamic> data) => {
          'id': '$pendingTable:$id',
          'mutationType': 'update',
          'recordId': 'thing:1',
          'tableName': 'thing',
          'data': data,
          'createdAt': 1,
          'v': 2,
        };
    OutboxItem item(String id,
            {String recordId = 'thing:1',
            OutboxStatus status = OutboxStatus.pending}) =>
        buildOutboxItem(
            id: '$pendingTable:$id',
            type: MutationEventType.update,
            recordId: recordId,
            status: status);
    final server = [
      StatementResult.ok([
        {'id': 'thing:1', 'title': 'server', 'note': 'server'}
      ])
    ];
    const schema = <String, dynamic>{
      'thing': {
        'columns': <String, ColumnSchema>{
          'title': ColumnSchema(type: 'string'),
          'club': ColumnSchema(recordId: true, optional: true),
          'note': ColumnSchema(type: 'string', optional: true),
        }
      },
    };

    test('they stay over the body of the server, the last one winning',
        () async {
      final out = await runPure<void>(
        (ctx) => fetchRows(ctx, env(schema: schema)),
        state: primed([
          liveQuery('a', [('thing:1', 4)])
        ], [
          r.outboxReplace([
            item('1'),
            item('2'),
            item('0', status: OutboxStatus.acked),
            item('9', recordId: 'thing:other'),
          ])
        ]),
        handlers: defaults(over: {
          'remote.query': (_, __) => server,
          // Read back in any order; only the queued ones of this row are
          // asked for.
          'local.getMany': (e, __) {
            expect((e as LocalGetMany).ids,
                ['$pendingTable:1', '$pendingTable:2']);
            return [
              queued('2', {'title': 'second'}),
              queued('1', {'title': 'first', 'club': 'club:mine'}),
            ];
          },
        }),
      );
      final put =
          (out.ofKind('local.tx').single as LocalTx).ops.single as PutOp;
      expect(put.data, {
        'id': 'thing:1',
        'title': 'second',
        'club': 'club:mine',
        'note': 'server',
        '_00_rv': 4,
      });
      expect(put.clear, isEmpty, reason: 'the club is set, only not there yet');
      final record =
          (out.ofKind('ssp.ingest').single as SspIngest).records.single.record;
      expect(record, put.data);
      expect(out.state.versions['thing:1'], 4);
    });

    test(
        'a body from before an own write the server has acknowledged since '
        'does not land over it', () async {
      Future<(int, int?)> land(int held, int? ackedAs, int version) async {
        final state = buildState([], [
          r.outboxReplace([
            buildOutboxItem(
                id: '$pendingTable:1',
                type: MutationEventType.update,
                status: OutboxStatus.acked,
                ackedAt: 1,
                ackedAs: ackedAs)
          ]),
          r.setVersions([('thing:1', held)]),
        ]);
        final out = await runPure<bool>(
          (ctx) => landChunk(
              ctx,
              env(schema: schema),
              ['thing:1'],
              [
                {'id': 'thing:1', 'title': 'server'}
              ],
              {'thing:1': version},
              state,
              0),
          state: state,
          handlers: defaults(),
        );
        final ops = [
          for (final tx in out.ofKind('local.tx').cast<LocalTx>()) ...tx.ops
        ];
        return (ops.length, out.state.versions['thing:1']);
      }

      expect(await land(6, 6, 5), (0, 6));
      // The body has the write, or nothing says which version the write got.
      expect(await land(6, 6, 6), (1, 6));
      expect(await land(6, null, 5), (1, 5));
      // The server counts from somewhere else: the plan would ask again
      // forever.
      expect(await land(5000, 4000, 5), (1, 5));
    });

    test('one made while the body landed goes back over it, a debounced one too',
        () async {
      var writes = 0;
      final out = await runPure<void>(
        (ctx) => fetchRows(ctx, env(schema: schema)),
        state: primed([
          liveQuery('a', [('thing:1', 4)])
        ]),
        handlers: defaults(over: {
          'remote.query': (_, __) => server,
          'local.getMany': (_, __) => [
                queued('1', {'title': 'typed'})
              ],
          'local.tx': (_, ctx) {
            if (writes++ > 0) return null;
            ctx.state = r.compose([
              r.outboxReplace([item('1')]),
              r.mergePendingWrite(const PendingWrite(
                key: 'k',
                table: 'thing',
                recordId: 'thing:1',
                data: {'note': 'typing'},
                before: null,
                firstAt: 1,
                mutationId: '$pendingTable:9',
              )),
            ])(ctx.state);
            return null;
          },
        }),
      );
      final puts = out.ofKind('local.tx').cast<LocalTx>().toList();
      expect(puts, hasLength(2));
      expect((puts[1].ops.single as PutOp).data,
          {'title': 'typed', 'note': 'typing'});
      expect(
          (out.ofKind('ssp.ingest').single as SspIngest).records.single.record,
          containsPair('note', 'typing'));
    });
  });
}
