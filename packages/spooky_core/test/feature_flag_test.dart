import 'package:spooky_core/spooky_core.dart';
import 'package:spooky_core/src/modules/feature_flag/feature_flag.dart';
import 'package:spooky_core/src/services/logger/logger.dart';
import 'package:test/test.dart';

import 'fake_query_host.dart';

/// `FeatureFlagModule` fans one shared query out to every open handle. A
/// listener reacting to a flag commonly opens or closes another handle (a
/// widget that mounts or unmounts on it), so that has to be safe while the
/// module is still going through its handles.
void main() {
  late FakeQueryHost host;
  late FakeAuth auth;
  late FeatureFlagModule flags;

  setUp(() {
    host = FakeQueryHost();
    auth = FakeAuth()..userId = 'user:alice';
    flags = FeatureFlagModule(
        host: host, auth: auth, logger: SpookyLogger.root('test'))
      ..init();
  });
  tearDown(() => flags.closeAll());

  Map<String, dynamic> row(String key, String variant) =>
      {'key': key, 'variant': variant};

  test('a listener may open a handle while the rows are applied', () async {
    FeatureFlagHandle? opened;
    final first = flags.feature('first');
    first.subscribe((_) {
      if (first.enabled()) opened ??= flags.feature('opened');
    });
    final last = flags.feature('last');
    await _tick();

    host.emit([row('first', 'on'), row('opened', 'on'), row('last', 'on')]);

    expect(opened?.variant(), 'on', reason: 'seeded from the same rows');
    expect(last.variant(), 'on', reason: 'comes after the listener');
  });

  test('a listener may close a handle while the rows are applied', () async {
    final first = flags.feature('first');
    final closed = flags.feature('closed');
    final last = flags.feature('last');
    first.subscribe((_) {
      if (first.enabled()) closed.close();
    });
    var told = 0;
    closed.subscribe((_) => told++);
    await _tick();
    told = 0;

    host.emit([row('first', 'on'), row('closed', 'on'), row('last', 'on')]);

    expect(closed.variant(), isNull);
    expect(told, 0);
    expect(last.variant(), 'on');
  });

  test('a listener removed by an earlier one on the same handle is not called',
      () async {
    final flag = flags.feature('flag');
    final told = <String>[];
    late void Function() removeSecond;
    flag.subscribe((_) {
      if (flag.enabled()) removeSecond();
    });
    removeSecond = flag.subscribe((s) => told.add('second ${s.variant}'));
    flag.subscribe((s) => told.add('third ${s.variant}'));
    await _tick();
    told.clear();

    host.emit([row('flag', 'on')]);
    expect(told, ['third on']);
  });

  test('a listener that closes its own handle is the last one called',
      () async {
    final flag = flags.feature('flag');
    var told = 0;
    flag.subscribe((_) {
      if (flag.enabled()) flag.close();
    });
    flag.subscribe((_) => told++);
    await _tick();
    told = 0;

    host.emit([row('flag', 'on')]);
    expect(told, 0);
  });

  test('a listener may open and close handles on sign-out', () async {
    final first = flags.feature('first');
    final closed = flags.feature('closed');
    final last = flags.feature('last');
    await _tick();
    host.emit([row('first', 'on'), row('closed', 'on'), row('last', 'on')]);
    FeatureFlagHandle? opened;
    first.subscribe((_) {
      if (first.enabled()) return;
      closed.close();
      opened ??= flags.feature('opened');
    });

    auth.emit(null);

    expect(last.variant(), isNull, reason: 'no flag outlives its user');
    expect(opened?.variant(), isNull);
  });
}

Future<void> _tick() => Future<void>.delayed(Duration.zero);
