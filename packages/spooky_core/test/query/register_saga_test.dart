import 'package:spooky_core/src/kernel/effects.dart';
import 'package:spooky_core/src/kernel/events.dart';
import 'package:spooky_core/src/modules/query_builder.dart' show RelationPlan;
import 'package:spooky_core/src/query/register_saga.dart';
import 'package:spooky_core/src/query/sql.dart' as sql;
import 'package:spooky_core/src/state/client_state.dart';
import 'package:spooky_core/src/state/lifecycle.dart';
import 'package:spooky_core/src/state/reducers.dart' as r;
import 'package:spooky_core/src/testing/build.dart';
import 'package:spooky_core/src/testing/run_pure.dart';
import 'package:test/test.dart';

import '../saga_helpers.dart';

const input = RegisterInput(
  tableName: 'thing',
  surql: 'SELECT * FROM thing',
  params: {},
  ttl: '10m',
);

void main() {
  group('registerLocal', () {
    test('cold: no view row -> a cold entry, an SSP view, EnsureRegistered',
        () async {
      final out = await runPure<String>(
        (ctx) => registerLocal(ctx, env(), input),
        handlers: defaults(sspLocalArray: (_) => [('thing:1', 1)]),
      );
      final entry = out.state.queries[out.result]!;
      expect(entry.lifecycle.phase, QueryPhase.cold);
      expect(entry.localArray, [('thing:1', 1)]);
      expect(entry.remoteArray, isEmpty);
      expect(entry.def.tableName, 'thing');
      expect(entry.def.ttlMs, 600000);
      expect(entry.telemetry.registrationTimings.parseMs, 1);
      expect(out.state.registering, isEmpty);
      expect(out.dispatched.single, isA<EnsureRegistered>());
      // The durable row is read by (table, id), not by a SurrealQL string.
      final read = out.ofKind('local.get').single as LocalGet;
      expect(read.table, sql.viewTable);
    });

    test('cached: a durable view row seeds membership; unconfirmed empty stays cold',
        () async {
      final seeded = await runPure<String>(
        (ctx) => registerLocal(ctx, env(), input),
        handlers: defaults(over: {
          'local.get': (_, __) => {
                'ids': [
                  ['thing:1', 2]
                ],
                'confirmed': true,
              },
        }),
      );
      final entry = seeded.state.queries[seeded.result]!;
      expect(entry.lifecycle.phase, QueryPhase.cached);
      expect(entry.remoteArray, [('thing:1', 2)]);

      final unconfirmed = await runPure<String>(
        (ctx) => registerLocal(ctx, env(), input),
        handlers: defaults(over: {
          'local.get': (_, __) => {'ids': <dynamic>[], 'confirmed': false},
        }),
      );
      expect(
          unconfirmed.state.queries[unconfirmed.result]!.lifecycle.phase,
          QueryPhase.cold);

      final failedRead = await runPure<String>(
        (ctx) => registerLocal(ctx, env(), input),
        handlers: defaults(over: {
          'local.get': (_, __) => throw StateError('store is busy'),
        }),
      );
      expect(failedRead.state.queries[failedRead.result]!.lifecycle.phase,
          QueryPhase.cold);
    });

    test('dedupes: an active query returns immediately without registering',
        () async {
      // Pre-seed the entry under the hash this input produces.
      final first = await runPure<String>(
        (ctx) => registerLocal(ctx, env(), input),
        handlers: defaults(),
      );
      final second = await runPure<String>(
        (ctx) => registerLocal(ctx, env(), input),
        state: first.state,
        handlers: defaults(),
      );
      expect(second.result, first.result);
      expect(second.ofKind('ssp.register'), isEmpty);
    });

    test('a plan-less first registration takes the plan of a later one',
        () async {
      final owner = RelationPlan(
          alias: 'owner',
          table: 'user',
          cardinality: 'one',
          foreignKeyField: 'owner');
      final withPlan = RegisterInput(
        tableName: input.tableName,
        surql: input.surql,
        params: input.params,
        ttl: input.ttl,
        relations: [owner],
      );
      // A preload registers first and carries no plan.
      final preload = await runPure<String>(
        (ctx) => registerLocal(ctx, env(), input),
        handlers: defaults(),
      );
      final hash = preload.result;
      final settledState = preload.state.copyWith(dirty: const {});
      final mounted = await runPure<String>(
        (ctx) => registerLocal(ctx, env(), withPlan),
        state: settledState,
        handlers: defaults(),
      );
      expect(mounted.result, hash);
      expect(mounted.ofKind('ssp.register'), isEmpty);
      expect(mounted.state.queries[hash]!.def.relations, [owner]);
      expect(mounted.state.dirty, contains(hash),
          reason: 're-materialize so the joins appear');

      // A plan already there is never replaced by a plan-less registrant.
      final again = await runPure<String>(
        (ctx) => registerLocal(ctx, env(), input),
        state: mounted.state.copyWith(dirty: const {}),
        handlers: defaults(),
      );
      expect(again.state.queries[hash]!.def.relations, [owner]);
      expect(again.state.dirty, isEmpty);
    });

    test('a failing SSP registration clears the in-flight marker and rethrows',
        () async {
      await expectLater(
        runPure<String>(
          (ctx) => registerLocal(ctx, env(), input),
          handlers: defaults(over: {
            'ssp.register': (_, __) => throw StateError('circuit denied'),
          }),
        ),
        throwsA(isA<StateError>()),
      );
    });
  });

  group('ensureRegistered', () {
    test('dispatches RegisterRemote for unregistered queries only', () async {
      final state = buildState([
        buildEntry(def: buildDefinition(hash: 'a')),
        buildEntry(
            def: buildDefinition(hash: 'b'),
            lifecycle: const QueryLifecycle(
                phase: QueryPhase.live,
                remote: RemotePhase.registered,
                fetchDepth: 0,
                notified: false)),
      ]);
      final out = await runPure<void>(
        (ctx) => ensureRegistered(ctx, env()),
        state: state,
        handlers: defaults(),
      );
      expect(out.dispatched.map((e) => (e as RegisterRemote).hash), ['a']);
    });

    test('waits while queries are moved to their new ids', () async {
      final out = await runPure<void>(
        (ctx) => ensureRegistered(ctx, env()),
        state: r.setIdentity(rekeying: true)(
            buildState([buildEntry(def: buildDefinition(hash: 'a'))])),
        handlers: defaults(),
      );
      expect(out.dispatched, isEmpty);
    });

    test('with requireAuth: probes \$auth.id, retries on a timer, then gives up',
        () async {
      final state = r.setIdentity(userId: 'user:u1')(
          buildState([buildEntry(def: buildDefinition(hash: 'a'))]));

      final blind = await runPure<void>(
        (ctx) => ensureRegistered(ctx, env(), requireAuth: true),
        state: state,
        handlers: defaults(over: {
          'remote.query': (_, __) => [const StatementResult.ok(null)],
        }),
      );
      expect(blind.dispatched, isEmpty);
      expect(blind.timers['ensure-registered']!.ms, 500);
      expect(
          (blind.timers['ensure-registered']!.event as EnsureRegistered).attempt,
          1);

      final exhausted = await runPure<void>(
        (ctx) => ensureRegistered(ctx, env(), requireAuth: true, attempt: 9),
        state: state,
        handlers: defaults(over: {
          'remote.query': (_, __) => throw StateError('offline'),
        }),
      );
      expect(exhausted.timers, isEmpty);
      expect(exhausted.emitted.whereType<LogEvent>().single.level,
          LogLevel.warn);

      final visible = await runPure<void>(
        (ctx) => ensureRegistered(ctx, env(), requireAuth: true),
        state: state,
        handlers: defaults(over: {
          'remote.query': (_, __) => [const StatementResult.ok('user:u1')],
        }),
      );
      expect(visible.dispatched.single, isA<RegisterRemote>());
    });

    test('an anonymous session skips the identity gate', () async {
      final out = await runPure<void>(
        (ctx) => ensureRegistered(ctx, env(), requireAuth: true),
        state: buildState([buildEntry(def: buildDefinition(hash: 'a'))]),
        handlers: defaults(),
      );
      expect(out.ofKind('remote.query'), isEmpty);
      expect(out.dispatched.single, isA<RegisterRemote>());
    });
  });

  group('registerRemote', () {
    ClientState withQuery({
      QueryLifecycle? lifecycle,
      List<(String, int)> remoteArray = const [],
    }) =>
        buildState([
          buildEntry(
            def: buildDefinition(hash: 'a'),
            lifecycle: lifecycle,
            remoteArray: remoteArray,
          )
        ]);

    test('a cold registration is foreground; a cached or live one is background',
        () async {
      for (final (phase, background) in [
        (QueryPhase.cold, 0),
        (QueryPhase.cached, 1),
        (QueryPhase.live, 1),
      ]) {
        final seen = <(int, int)>[];
        final out = await runPure<void>(
          (ctx) => registerRemote(ctx, env(), 'a'),
          state: withQuery(
              lifecycle: seedLifecycle(false).copyWith(phase: phase)),
          handlers: defaults(over: {
            'remote.query': (_, ctx) {
              final l = ctx.state.queries['a']!.lifecycle;
              seen.add((l.fetchDepth, l.backgroundDepth));
              return registerAnswer(
                primary: [('thing:1', 1)],
                meta: readyMeta(1),
              );
            },
          }),
        );
        expect(seen, [(1, background)], reason: phase.name);
        final l = out.state.queries['a']!.lifecycle;
        expect((l.fetchDepth, l.backgroundDepth), (0, 0));
      }
    });

    test("sends the client's owner secret beside params, not inside them",
        () async {
      final out = await runPure<void>(
        (ctx) => registerRemote(ctx, env(), 'a'),
        state: r.setIdentity(ownerSecret: 'owner-k')(withQuery()),
        handlers: defaults(over: {
          'remote.query': (_, __) =>
              registerAnswer(primary: const [], meta: readyMeta(0)),
        }),
      );
      final sent = out.ofKind('remote.query').first as RemoteQuery;
      final config = sent.vars!['config'] as Map;
      expect(config['owner'], 'owner-k');
      expect((config['params'] as Map).containsKey('owner'), isFalse);
    });

    test('registers, applies membership and children, flips registered',
        () async {
      final out = await runPure<void>(
        (ctx) => registerRemote(ctx, env(), 'a'),
        state: withQuery(),
        handlers: defaults(over: {
          'remote.query': (_, __) => registerAnswer(
                primary: [('thing:1', 1)],
                meta: readyMeta(1),
                children: [('child:1', 1)],
              ),
        }),
      );
      final entry = out.state.queries['a']!;
      expect(entry.lifecycle.remote, RemotePhase.registered);
      expect(entry.lifecycle.phase, QueryPhase.live);
      expect(entry.remoteArray, [('thing:1', 1)]);
      expect(entry.subqueryRemoteArray, [('child:1', 1)]);
      expect(entry.lifecycle.fetchDepth, 0, reason: 'begin/end are balanced');
      expect(out.emitted.whereType<QueryAuthorityEvent>().single.known, isTrue);
      expect(out.dispatched.whereType<FetchRows>(), isNotEmpty);
      expect(out.dispatched.whereType<SyncOutcome>().last.ok, isTrue);
      // The durable view row was written, and its last write carries the
      // children so the orphan collector keeps their bodies.
      final put = out.ofKind('local.put').last as LocalPut;
      expect(put.table, sql.viewTable);
      expect(put.data['confirmed'], isTrue);
      expect(put.data['ids'], [
        ['thing:1', 1]
      ]);
      expect(put.data['children'], [
        ['child:1', 1]
      ]);
    });

    test('opens the live subscription a new account could not have before',
        () async {
      Future<RunPureResult<void>> register(ClientState state) => runPure<void>(
            (ctx) => registerRemote(ctx, env(), 'a'),
            state: state,
            handlers: defaults(over: {
              'remote.query': (_, __) => registerAnswer(meta: readyMeta(0)),
            }),
          );
      final signedIn = r.setIdentity(userId: 'user:u1')(withQuery());

      final first = await register(signedIn);
      expect(first.dispatched.whereType<LiveStart>(), hasLength(1));

      final open =
          await register(r.patchSync(liveUuid: 'live-1')(signedIn));
      expect(open.dispatched.whereType<LiveStart>(), isEmpty);

      final signedOut = await register(withQuery());
      expect(signedOut.dispatched.whereType<LiveStart>(), isEmpty,
          reason: 'nothing would ever be delivered to it');
    });

    test('snaps a poll that idled before there was a view back to its base',
        () async {
      Future<RunPureResult<void>> register(ClientState state) => runPure<void>(
            (ctx) => registerRemote(ctx, env(), 'a'),
            state: state,
            handlers: defaults(over: {
              'remote.query': (_, __) => registerAnswer(meta: readyMeta(0)),
            }),
          );

      final idled =
          await register(r.patchSync(pollIdleStreak: 4)(withQuery()));
      expect(idled.state.sync.pollIdleStreak, 0);
      expect(idled.timers['poll']!.ms, 500);
      expect(idled.timers['poll']!.event, isA<PollTick>());

      final fresh = await register(withQuery());
      expect(fresh.timers.containsKey('poll'), isFalse,
          reason: 'a burst of registrations must not push the poll out');
    });

    test('guards: missing entry, already registered, registering without retry',
        () async {
      final missing = await runPure<void>(
        (ctx) => registerRemote(ctx, env(), 'nope'),
        state: withQuery(),
        handlers: defaults(),
      );
      expect(missing.ofKind('remote.query'), isEmpty);

      for (final remote in [RemotePhase.registered, RemotePhase.failed]) {
        final out = await runPure<void>(
          (ctx) => registerRemote(ctx, env(), 'a'),
          state: withQuery(
              lifecycle: QueryLifecycle(
                  phase: QueryPhase.live,
                  remote: remote,
                  fetchDepth: 0,
                  notified: false)),
          handlers: defaults(),
        );
        expect(out.ofKind('remote.query'), isEmpty);
      }

      final inFlight = await runPure<void>(
        (ctx) => registerRemote(ctx, env(), 'a'),
        state: withQuery(
            lifecycle: const QueryLifecycle(
                phase: QueryPhase.cold,
                remote: RemotePhase.registering,
                fetchDepth: 0,
                notified: false)),
        handlers: defaults(),
      );
      expect(inFlight.ofKind('remote.query'), isEmpty);
    });

    test('a materializing answer schedules the re-read ladder', () async {
      final out = await runPure<void>(
        (ctx) => registerRemote(ctx, env(), 'a'),
        state: withQuery(),
        handlers: defaults(over: {
          'remote.query': (_, __) => registerAnswer(
                meta: {'rowCount': 3, 'state': 'materializing'},
              ),
        }),
      );
      expect(out.state.membershipDirty, contains('a'));
      expect(out.state.membershipReread['a'], 1);
      expect(out.timers['membership']!.ms, 150);
    });

    test('a registration whose row is gone when read back backs off', () async {
      final out = await runPure<void>(
        (ctx) => registerRemote(ctx, env(), 'a'),
        state: buildState([buildEntry(def: buildDefinition(hash: 'a'))]),
        handlers: defaults(over: {
          'remote.query': (_, __) => const [
                StatementResult.ok(null),
                StatementResult.ok(<Object?>[]),
                StatementResult.ok(null),
                StatementResult.ok(<Object?>[]),
              ],
        }),
      );
      final e = out.state.queries['a']!;
      expect(e.lifecycle.phase, QueryPhase.cold);
      expect(e.lifecycle.remote, isNot(RemotePhase.registered));
      expect(e.registerAttempts, 1);
      expect(out.timers.keys, contains('register:a'));
    });

    test('errors back off, and the budget exhausts to failed', () async {
      var out = await runPure<void>(
        (ctx) => registerRemote(ctx, env(), 'a'),
        state: withQuery(),
        handlers: defaults(over: {
          'remote.query': (_, __) => throw StateError('socket closed'),
        }),
      );
      expect(out.state.queries['a']!.registerAttempts, 1);
      // The phase stays `registering`: the armed retry passes `retry: true`,
      // which is what gets past the in-flight guard.
      expect(out.state.queries['a']!.lifecycle.remote, RemotePhase.registering);
      expect((out.timers['register:a']!.event as RegisterRemote).retry, isTrue);
      expect(out.timers['register:a']!.ms, 1000);
      expect(out.dispatched.whereType<SyncOutcome>().single.ok, isFalse);

      out = await runPure<void>(
        (ctx) => registerRemote(ctx, env(), 'a'),
        state: r.bumpRegisterAttempts('a')(
            r.bumpRegisterAttempts('a')(withQuery())),
        handlers: defaults(over: {
          'remote.query': (_, __) => throw StateError('socket closed'),
        }),
      );
      expect(out.state.queries['a']!.lifecycle.remote, RemotePhase.failed);
      expect(out.timers.containsKey('register:a'), isFalse);
    });

    test('a failed register statement is an error even with OK edges',
        () async {
      final out = await runPure<void>(
        (ctx) => registerRemote(ctx, env(), 'a'),
        state: withQuery(),
        handlers: defaults(over: {
          'remote.query': (_, __) => [
                const StatementResult.err('permission denied'),
                ...snapshot(),
              ],
        }),
      );
      expect(out.state.queries['a']!.registerAttempts, 1);
      expect(out.state.queries['a']!.remoteArray, isEmpty);
    });

    test(
        'an ERR meta or children statement applies nothing and re-reads, '
        'instead of reading as a lost row', () async {
      for (final readBack in [
        [
          StatementResult.ok(edges([('thing:1', 1)])),
          const StatementResult.err('timeout'),
          const StatementResult.ok(<Object?>[]),
        ],
        [
          StatementResult.ok(edges([('thing:1', 1)])),
          const StatementResult.ok({'rowCount': 1, 'state': 'ready'}),
          const StatementResult.err('no children'),
        ],
      ]) {
        final out = await runPure<void>(
          (ctx) => registerRemote(ctx, env(), 'a'),
          state: withQuery(
            lifecycle: const QueryLifecycle(
                phase: QueryPhase.viewLost,
                remote: RemotePhase.unregistered,
                fetchDepth: 0,
                notified: false),
            remoteArray: const [('thing:1', 1)],
          ),
          handlers: defaults(over: {
            'remote.query': (_, __) =>
                [const StatementResult.ok(null), ...readBack],
          }),
        );
        final e = out.state.queries['a']!;
        expect(e.lifecycle.phase, QueryPhase.viewLost);
        expect(e.lifecycle.remote, RemotePhase.registered);
        expect(e.registerAttempts, 0);
        expect(out.dispatched.whereType<EnsureRegistered>(), isEmpty);
        expect(out.state.membershipDirty, contains('a'));
        expect(out.timers['membership']?.event, isA<ReadDirtyMembership>());
      }
    });
  });
}
