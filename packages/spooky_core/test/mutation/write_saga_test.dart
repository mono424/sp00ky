import 'package:spooky_core/src/kernel/effects.dart';
import 'package:spooky_core/src/kernel/events.dart';
import 'package:spooky_core/src/mutation/mutation_id.dart' show pendingTable;
import 'package:spooky_core/src/mutation/push_saga.dart' show loadOutbox;
import 'package:spooky_core/src/mutation/write_saga.dart';
import 'package:spooky_core/src/state/client_state.dart';
import 'package:spooky_core/src/surreal/value.dart';
import 'package:spooky_core/src/testing/build.dart';
import 'package:spooky_core/src/testing/fake_adapters.dart' show FakeLocal;
import 'package:spooky_core/src/testing/run_pure.dart';
import 'package:spooky_core/src/types.dart';
import 'package:test/test.dart';

import '../saga_helpers.dart';

/// A local store holding `thing:1` as `original`.
FakeLocal seeded() => FakeLocal((_, __) {}, rows: {
      'thing': {
        'thing:1': {'id': 'thing:1', 'title': 'original'},
      },
    });

/// The local store effects a write uses, answered by [store]. A read hands
/// out a copy, as the real store decodes a fresh one: [FakeLocal] bumps
/// `_00_rv` in place, which would reach into a before row read earlier.
Map<String, EffectHandler> onStore(FakeLocal store) => defaults(over: {
      'local.get': (e, __) {
        final row = store.get((e as LocalGet).table, e.id);
        return row == null ? null : {...row};
      },
      // The store hands every row back with its id.
      'local.getAll': (e, __) => [
            for (final MapEntry(:key, :value)
                in (store.tables[(e as LocalGetAll).table] ?? const {})
                    .entries)
              {...value, 'id': key}
          ],
      'local.tx': (e, __) => store.tx((e as LocalTx).ops),
    });

const byRecord =
    UpdateOptions(debounced: DebounceOptions(key: DebounceKey.recordId));

WriteInput titled(String title, [UpdateOptions? options]) => WriteInput(
      kind: MutationEventType.update,
      recordId: 'thing:1',
      data: {'title': title},
      options: options,
    );

void main() {
  test('rejects a table the schema does not know', () async {
    await expectLater(
      runPure<WriteResult>(
        (ctx) => write(
            ctx,
            env(),
            const WriteInput(
                kind: MutationEventType.create, recordId: 'ghost:1', data: {})),
        handlers: defaults(),
      ),
      throwsArgumentError,
    );
  });

  test('create: local tx, outbox item, circuit ingest at version 1, drain',
      () async {
    final out = await runPure<WriteResult>(
      (ctx) => write(
          ctx,
          env(),
          const WriteInput(
            kind: MutationEventType.create,
            recordId: 'thing:1',
            data: {'title': 'hello', 'owner': 'user:u1'},
          )),
      state: buildState([buildEntry(def: buildDefinition(hash: 'a'))]),
      handlers: defaults(over: {
        'local.get': (_, __) => {'id': 'thing:1', 'title': 'hello', '_00_rv': 1},
      }),
    );
    final tx = out.ofKind('local.tx').single as LocalTx;
    final row = tx.ops[0] as PutOp;
    expect(row.data['_00_rv'], 1);
    // The schema re-types the record link before it is stored.
    expect(row.data['owner'], isA<RecordId>());
    final outbox = tx.ops[1] as PutOp;
    expect(outbox.table, pendingTable);
    expect(outbox.data['mutationType'], 'create');

    expect(out.state.outbox.single.id, out.result.mutationId);
    expect(out.state.outbox.single.status, OutboxStatus.pending);
    expect(out.state.versions['thing:1'], 1);
    expect(out.state.dirty, contains('a'),
        reason: 'the overlay changed, so the table re-renders');
    expect(out.emitted.whereType<MutationEmittedEvent>(), hasLength(1));
    expect(out.dispatched.single, isA<Drain>());
  });

  test('update reads the previous row and takes the version off the new one',
      () async {
    final out = await runPure<WriteResult>(
      (ctx) => write(
          ctx,
          env(),
          const WriteInput(
            kind: MutationEventType.update,
            recordId: 'thing:1',
            data: {'title': 'renamed'},
          )),
      handlers: defaults(over: {
        'local.get': (_, __) =>
            {'id': 'thing:1', 'title': 'renamed', '_00_rv': 7},
      }),
    );
    final tx = out.ofKind('local.tx').single as LocalTx;
    expect(tx.ops[0], isA<BumpRvOp>());
    expect((tx.ops[1] as PutOp).mode, WriteMode.merge);
    expect((tx.ops[2] as PutOp).data['beforeRecord'], isNotNull);
    expect(out.state.versions['thing:1'], 7);
  });

  test('delete feeds the circuit with the row as it was', () async {
    final out = await runPure<WriteResult>(
      (ctx) => write(
          ctx,
          env(),
          const WriteInput(
              kind: MutationEventType.delete, recordId: 'thing:1')),
      handlers: defaults(over: {
        'local.get': (_, __) => {'id': 'thing:1', 'title': 'gone', '_00_rv': 3},
      }),
    );
    expect(out.result.record, isNull);
    expect(out.state.versions.containsKey('thing:1'), isFalse);
    final tx = out.ofKind('local.tx').single as LocalTx;
    expect(tx.ops[0], isA<DeleteOp>());
  });

  test('a failing circuit ingest is logged; the local write still stands',
      () async {
    final out = await runPure<WriteResult>(
      (ctx) => write(
          ctx,
          env(),
          const WriteInput(
              kind: MutationEventType.create,
              recordId: 'thing:1',
              data: {'title': 'x'})),
      handlers: defaults(over: {
        'ssp.ingest': (_, __) => throw StateError('circuit busy'),
      }),
    );
    expect(out.state.outbox, hasLength(1));
    expect(out.emitted.whereType<LogEvent>().single.level, LogLevel.error);
  });

  group('debounced update', () {
    test('applies locally, merges the patch per key, arms the flush timer',
        () async {
      const input = WriteInput(
        kind: MutationEventType.update,
        recordId: 'thing:1',
        data: {'title': 'a'},
        options: UpdateOptions(debounced: true),
      );
      final first = await runPure<WriteResult>(
        (ctx) => write(ctx, env(), input),
        handlers: defaults(over: {
          'local.get': (_, __) => {'id': 'thing:1', '_00_rv': 2},
        }),
      );
      expect(first.result.mutationId, '');
      // The outbox row is written now, with the local apply, but only queued
      // on flush.
      expect(first.state.outbox, isEmpty);
      final key = first.state.pendingWrites.keys.single;
      expect(key, 'thing:1::title');
      final tx = first.ofKind('local.tx').single as LocalTx;
      expect(tx.ops[0], isA<BumpRvOp>());
      expect((tx.ops[1] as PutOp).mode, WriteMode.merge);
      final row = tx.ops[2] as PutOp;
      expect(row.table, pendingTable);
      expect(row.id, first.state.pendingWrites[key]!.mutationId);
      expect(row.data['mutationType'], 'update');
      expect(row.data['data'], {'title': 'a'});
      expect(first.timers['debounce:$key']!.ms, 300);
      expect((first.timers['debounce:$key']!.event as FlushWrite).key, key);

      final second = await runPure<WriteResult>(
        (ctx) => write(
            ctx,
            env(),
            const WriteInput(
              kind: MutationEventType.update,
              recordId: 'thing:1',
              data: {'title': 'b'},
              options: UpdateOptions(
                  debounced: DebounceOptions(
                      key: DebounceKey.recordId, delay: 50)),
            )),
        state: first.state,
        handlers: defaults(over: {
          'local.get': (_, __) => {'id': 'thing:1', '_00_rv': 3},
        }),
      );
      expect(second.timers['debounce:thing:1']!.ms, 50);
    });

    test('the first beforeRecord survives the merge', () async {
      final first = await runPure<WriteResult>(
        (ctx) => write(ctx, env(), titled('a', byRecord)),
        handlers: defaults(over: {
          'local.get': (_, __) => {'id': 'thing:1', 'title': 'original'},
        }),
      );
      final second = await runPure<WriteResult>(
        (ctx) => write(ctx, env(), titled('b', byRecord)),
        state: first.state,
        handlers: defaults(over: {
          'local.get': (_, __) => {'id': 'thing:1', 'title': 'b'},
        }),
      );
      final pending = second.state.pendingWrites['thing:1']!;
      expect(pending.before!['title'], 'original');
      expect(pending.data['title'], 'b');
      // The merge rewrote the one outbox row in place, minting no other.
      expect(pending.mutationId,
          first.state.pendingWrites['thing:1']!.mutationId);
      expect(second.ofKind('id'), isEmpty);
      final tx = second.ofKind('local.tx').single as LocalTx;
      final row = tx.ops.last as PutOp;
      expect(row.table, pendingTable);
      expect(row.id, pending.mutationId);
      expect(row.data['data'], {'title': 'b'});
      expect(row.data['beforeRecord'], {'id': 'thing:1', 'title': 'original'});
      // The only read is the post-write read-back: a merged write never
      // re-reads the before row, which is what keeps the original.
      expect(second.ofKind('local.get'), hasLength(1));
      expect(second.log.indexWhere((e) => e.kind == 'local.tx'),
          lessThan(second.log.indexWhere((e) => e.kind == 'local.get')));
    });

    test('flush queues the written row without another tx and drains',
        () async {
      final store = seeded();
      final typed = await runPure<void>(
        (ctx) async {
          await write(ctx, env(), titled('a', byRecord));
          await write(ctx, env(), titled('final', byRecord));
        },
        handlers: onStore(store),
      );
      final id = typed.state.pendingWrites['thing:1']!.mutationId;
      final out = await runPure<void>(
        (ctx) => flushWrite(ctx, env(), 'thing:1'),
        state: typed.state,
        handlers: onStore(store),
      );
      expect(out.state.pendingWrites, isEmpty);
      expect(out.ofKind('local.tx'), isEmpty);
      expect(out.state.outbox.single.id, id);
      expect(out.state.outbox.single.type, MutationEventType.update);
      expect(store.tables[pendingTable]![id]!['data'], {'title': 'final'});
      expect(out.emitted.whereType<MutationEmittedEvent>().single.event.data,
          {'title': 'final'});
      expect(out.dispatched.single, isA<Drain>());
    });

    test('a debounced write survives a restart inside the delay', () async {
      final store = seeded();
      await runPure<WriteResult>(
        (ctx) => write(ctx, env(), titled('typed', byRecord)),
        handlers: onStore(store),
      );
      // A restart drops the in-memory pending write and its timer; boot loads
      // the outbox table.
      final booted = await runPure<void>(
        (ctx) => loadOutbox(ctx, env()),
        handlers: onStore(store),
      );
      final item = booted.state.outbox.single;
      expect(item.recordId, 'thing:1');
      expect(item.type, MutationEventType.update);
      expect(store.tables[pendingTable]![item.id]!['data'], {'title': 'typed'});
      expect(store.tables[pendingTable]![item.id]!['beforeRecord'],
          {'id': 'thing:1', 'title': 'original'});
      expect(booted.dispatched.whereType<Drain>(), hasLength(1));
    });

    test("a plain write flushes the row's pending debounced writes first",
        () async {
      final store = seeded();
      late String debounced;
      final out = await runPure<WriteResult>(
        (ctx) async {
          await write(ctx, env(), titled('debounced', byRecord));
          debounced = (await ctx(
                  Fx.stateRead((s) => s.pendingWrites['thing:1'])))!
              .mutationId;
          return write(ctx, env(), titled('plain'));
        },
        handlers: onStore(store),
      );
      expect(out.state.pendingWrites, isEmpty);
      expect(out.timers.containsKey('debounce:thing:1'), isFalse);
      expect(out.state.outbox.map((o) => o.id),
          [debounced, out.result.mutationId]);
      expect(store.tables['thing']!['thing:1']!['title'], 'plain');
    });

    test('an overlapping debounced write under another key flushes the older '
        'one', () async {
      final store = seeded();
      // Keyed by record id, then by field set: both set `title`.
      final out = await runPure<void>(
        (ctx) async {
          await write(ctx, env(), titled('a', byRecord));
          await write(
              ctx, env(), titled('b', const UpdateOptions(debounced: true)));
        },
        handlers: onStore(store),
      );
      expect(out.state.outbox, hasLength(1));
      expect(out.state.pendingWrites.containsKey('thing:1'), isFalse);
      expect(out.state.pendingWrites.containsKey('thing:1::title'), isTrue);
    });

    test('a debounced write under another key that sets other fields waits',
        () async {
      final store = seeded();
      final out = await runPure<void>(
        (ctx) async {
          await write(ctx, env(), titled('a', byRecord));
          await write(
              ctx,
              env(),
              const WriteInput(
                kind: MutationEventType.update,
                recordId: 'thing:1',
                data: {'owner': 'user:u1'},
                options: UpdateOptions(debounced: true),
              ));
        },
        handlers: onStore(store),
      );
      expect(out.state.outbox, isEmpty);
      expect(out.state.pendingWrites.keys,
          unorderedEquals(['thing:1', 'thing:1::owner']));
    });

    test('flushing an unknown key is a no-op', () async {
      final out = await runPure<void>(
        (ctx) => flushWrite(ctx, env(), 'nope'),
        handlers: defaults(),
      );
      expect(out.ofKind('local.tx'), isEmpty);
    });
  });
}
