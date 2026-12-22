import 'dart:convert';
import 'dart:math' as math;

/// A changed long text as the piece that changed (TS `text-splice.ts`).
///
/// A row can hold a text of hundreds of kilobytes (a scene, a document kept
/// as JSON). Sending all of it for every small edit makes the write as slow
/// as the upload, seconds across an ocean or on a phone, and the outbox is one
/// lane: every later write of the client waits behind it. So an UPDATE whose
/// text differs from the previous one in one stretch is sent as that stretch,
/// and the server puts it into the text it holds (`remoteBatch`). It checks
/// first that its text is the one the edit was made on, by length and hash;
/// where it is not (somebody else wrote in between, an event of the app's
/// schema rewrote the field), the statement throws [spliceBase] before it
/// writes and the row is pushed again with the whole text. So it is after any
/// other refusal of a splice: what the server said of the splice need not
/// hold for the write.

/// Texts shorter than this are always sent whole.
const spliceMinChars = 8 * 1024;

/// Texts longer than this, in bytes of UTF-8, are always sent whole. SurrealDB
/// builds no text over 1 MiB in a function (`GENERATION_ALLOCATION_LIMIT`), so
/// it could not put a longer one together. A little below, for the margin.
const spliceMaxBytes = 1000000;

/// What the server throws when the text a splice was made on is not the one
/// it holds.
const spliceBase =
    'sp00ky: the text on the server is not the one this edit was made on';

/// `after` as `before` with one stretch replaced. Positions and lengths count
/// characters (code points), as SurrealDB's string functions do.
class TextSplice {
  const TextSplice({
    required this.head,
    required this.tail,
    required this.text,
    required this.length,
    required this.hash,
  });

  /// Characters kept from the front.
  final int head;

  /// Where the kept rest starts in `before`.
  final int tail;

  /// What goes between the two.
  final String text;

  /// Length and hash of `before`.
  final int length;
  final int hash;

  Map<String, Object> toJson() => {
        'head': head,
        'tail': tail,
        'text': text,
        'length': length,
        'hash': hash,
      };
}

bool _isHigh(int c) => c >= 0xd800 && c <= 0xdbff;
bool _isLow(int c) => c >= 0xdc00 && c <= 0xdfff;

/// Characters (code points) of [s] between two UTF-16 positions, neither
/// inside a pair.
int _countChars(String s, int from, int to) {
  var n = to - from;
  for (var i = from + 1; i < to; i++) {
    if (_isLow(s.codeUnitAt(i)) && _isHigh(s.codeUnitAt(i - 1))) n--;
  }
  return n;
}

/// The Jenkins one-at-a-time hash of the text's UTF-8 bytes, as SurrealDB's
/// `crypto::joaat`. Not a secret and not meant to resist anybody: it tells
/// two versions of one text apart, next to their length.
int joaat(String text) {
  const mask = 0xffffffff;
  var h = 0;
  for (final byte in utf8.encode(text)) {
    h = (h + byte) & mask;
    h = (h + (h << 10)) & mask;
    h ^= h >> 6;
  }
  h = (h + (h << 3)) & mask;
  h ^= h >> 11;
  return (h + (h << 15)) & mask;
}

/// Whether [text] is too long for the server to put together.
bool _isTooLong(String text) =>
    text.length > spliceMaxBytes ||
    (text.length * 3 > spliceMaxBytes &&
        utf8.encode(text).length > spliceMaxBytes);

/// The splice from [before] to [after], or null when sending [after] whole is
/// the better deal: a short text, no change, or one that replaces more than
/// half of it. And when there is no other way: a text the server cannot build.
TextSplice? spliceOf(Object? before, Object? after) {
  if (before is! String || after is! String) return null;
  if (after.length < spliceMinChars || before == after) return null;
  final most = math.min(before.length, after.length);
  var start = 0;
  while (start < most && before.codeUnitAt(start) == after.codeUnitAt(start)) {
    start++;
  }
  var end = 0;
  while (end < most - start &&
      before.codeUnitAt(before.length - 1 - end) ==
          after.codeUnitAt(after.length - 1 - end)) {
    end++;
  }
  // Never cut a surrogate pair in two: its halves are no characters.
  if (start > 0 && _isHigh(before.codeUnitAt(start - 1))) start--;
  if (end > 0 && _isLow(before.codeUnitAt(before.length - end))) end--;
  final text = after.substring(start, after.length - end);
  if (text.length > after.length / 2 || _isTooLong(after)) return null;
  final head = _countChars(before, 0, start);
  final tail = head + _countChars(before, start, before.length - end);
  final length = tail + _countChars(before, before.length - end, before.length);
  return TextSplice(
      head: head, tail: tail, text: text, length: length, hash: joaat(before));
}
