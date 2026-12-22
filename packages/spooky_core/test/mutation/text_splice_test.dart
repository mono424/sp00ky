import 'package:spooky_core/src/mutation/text_splice.dart';
import 'package:test/test.dart';

// Port of `packages/core/src/mutation/text-splice.test.ts`.

final long = 'a "scene" é😀 ' * 1200;

/// What the server does with a splice, in characters.
String apply(String before, TextSplice s) {
  final chars = before.runes.toList();
  expect(s.length, chars.length);
  expect(s.hash, joaat(before));
  return String.fromCharCodes(chars.sublist(0, s.head)) +
      s.text +
      String.fromCharCodes(chars.sublist(s.tail));
}

void main() {
  group('spliceOf', () {
    test('is the one stretch that changed, wherever it is', () {
      final at = long.length >> 1;
      final smile = long.indexOf('😀');
      for (final after in [
        'new $long',
        '$long new',
        '${long.substring(0, at)}new${long.substring(at + 5)}',
        long.substring(0, at) + long.substring(at + 700),
        long.replaceFirst('scene', 'Scene'),
        // The emoji's halves: one kept, one changed.
        '${long.substring(0, smile)}😁${long.substring(smile + 2)}',
        '$long😀',
        // The changed text repeats what is around it.
        long + long.substring(0, 26),
      ]) {
        final s = spliceOf(long, after)!;
        expect(apply(long, s), after);
        expect(s.text.length, lessThan(after.length / 2));
      }
    });

    test('agrees with a random edit at a random place', () {
      var x = 42;
      int rnd(int n) => (x = (x * 1103515245 + 12345) & 0x7fffffff) % n;
      final chars = long.runes.toList();
      for (var i = 0; i < 300; i++) {
        final at = rnd(chars.length);
        final del = rnd(40);
        final ins = ['', 'x', '😀', 'é"', '😀😁'][rnd(5)] * rnd(6);
        final after = String.fromCharCodes(chars.sublist(0, at)) +
            ins +
            String.fromCharCodes(
                chars.skip(at + del).toList());
        final s = spliceOf(long, after);
        if (after == long) {
          expect(s, isNull);
        } else {
          expect(apply(long, s!), after);
        }
      }
    });

    test('sends whole what is short, unchanged, mostly new, or was no text',
        () {
      expect(spliceOf(long, long), isNull);
      expect(spliceOf(null, long), isNull);
      expect(spliceOf({'a': 1}, {'a': 2}), isNull);
      expect(spliceOf(long, null), isNull);
      expect(spliceOf(long, 'z' * (spliceMinChars * 2)), isNull);
      expect(spliceOf('ab', 'abc'), isNull);
      expect(spliceOf('', long), isNull);
      // SurrealDB builds no text over 1 MiB: bytes count, not characters.
      final ascii = 'a' * (spliceMaxBytes - 1);
      expect(spliceOf(ascii, '${ascii}b'), isNotNull);
      expect(spliceOf(ascii, '${ascii}bc'), isNull);
      final umlauts = 'ä' * (spliceMaxBytes ~/ 2);
      expect(spliceOf(umlauts, '${umlauts}b'), isNull);
      expect(spliceOf('${umlauts}b', umlauts), isNotNull);
    });
  });

  test("joaat is SurrealDB's crypto::joaat", () {
    // Read from SurrealDB 4.0.1.
    expect(joaat('abc'), 3977453403);
    expect(joaat('héé♟️😀'), 139690926);
  });
}
