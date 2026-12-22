import 'dart:convert';
import 'dart:io' show gzip;
import 'dart:typed_data';

/// Messages too big for one frame of the room relay.
///
/// Port of `packages/core/src/modules/channel/wide.ts`, on the same wire
/// format. The relay takes frames of 64 KB and closes a socket that sends a
/// bigger one, without a word. A write can be bigger than that (a scene, a
/// document kept as JSON), and it is exactly the write the normal sync is
/// slowest with. So such a message is compressed and, where that is not
/// enough, sent in parts:
///
///     {"z":"<id>","i":<part>,"n":<parts>,"d":"<base64 of a piece of the gzip>"}
///
/// in place of the message itself. The parts of one message come in order
/// (one socket, one relay), and a receiver that misses one drops the rest:
/// the normal sync brings the write. A client that does not know this frame
/// ignores it, for the same reason.

/// A message up to this many bytes goes as it is. Under the relay's 65536,
/// with room for the envelope.
const wholeMaxBytes = 48 * 1024;

/// Base64 characters per part.
const partChars = 48 * 1024;

/// Parts per message, so about 570 KB compressed: a few MB of JSON. More than
/// that waits for the normal sync.
const maxParts = 16;

/// How long the next big message waits per part of the one before it, so about
/// 25 frames a second. The relay drops frames past 200 a second, which costs a
/// message one of its parts, and a drag that writes a scene on every step
/// would fill an uplink. Updates that wait are replaced by the next one of the
/// same fields ([RoomLink.send] with a key).
const partPace = Duration(milliseconds: 40);

/// What a compressed message may unpack to.
const maxUnpackedBytes = 16 * 1024 * 1024;

/// Unfinished messages kept per sender.
const _maxOpen = 4;

typedef WidePart = ({String z, int i, int n, String d});

/// Whether [text] is longer than [limit] bytes as UTF-8.
bool longerThan(String text, int limit) {
  if (text.length > limit) return true;
  // Three bytes per UTF-16 unit is the most there is.
  if (text.length * 3 <= limit) return false;
  var n = 0;
  for (var i = 0; i < text.length && n <= limit; i++) {
    final c = text.codeUnitAt(i);
    // A surrogate is half of a character of four bytes.
    n += c < 0x80 ? 1 : (c < 0x800 || (c >= 0xd800 && c <= 0xdfff) ? 2 : 3);
  }
  return n > limit;
}

/// The parts of a message as they go over the wire, or null when it is too
/// big for this path.
List<Map<String, Object>>? packWide(String text, String id) {
  final zipped = gzip.encode(utf8.encode(text));
  if (zipped.length > maxParts * partChars * 3 ~/ 4) return null;
  final b64 = base64.encode(zipped);
  final n = (b64.length / partChars).ceil();
  if (n > maxParts) return null;
  return [
    for (var i = 0; i < n; i++)
      {
        'z': id,
        'i': i,
        'n': n,
        'd': b64.substring(
            i * partChars,
            (i + 1) * partChars < b64.length
                ? (i + 1) * partChars
                : b64.length),
      }
  ];
}

/// A frame that claims to be a part, checked, or null.
WidePart? widePart(Map<Object?, Object?> raw) {
  final z = raw['z'];
  final i = raw['i'];
  final n = raw['n'];
  final d = raw['d'];
  if (z is! String || z.isEmpty || z.length > 64) return null;
  if (i is! int || n is! int || d is! String || d.length > partChars) {
    return null;
  }
  return n >= 1 && n <= maxParts && i >= 0 && i < n
      ? (z: z, i: i, n: n, d: d)
      : null;
}

/// Puts the parts of the messages of one sender back together.
class WideInbox {
  final Map<String, List<String>> _open = {};

  /// The whole base64 once [part] was the last one missing, else null.
  String? add(WidePart part) {
    final have = _open[part.z] ?? [];
    // In order or not at all: a gap means a part was lost on the way.
    if (part.i != have.length) {
      _open.remove(part.z);
      return null;
    }
    have.add(part.d);
    if (have.length == part.n) {
      _open.remove(part.z);
      return have.join();
    }
    _open[part.z] = have;
    if (_open.length > _maxOpen) _open.remove(_open.keys.first);
    return null;
  }
}

/// The message a complete base64 holds, or null when it is not one.
Object? unpackWide(String b64) {
  try {
    final out = _Capped(maxUnpackedBytes);
    // Piece by piece, so that a small body that unpacks to a huge one stops
    // at the limit.
    final input = gzip.decoder.startChunkedConversion(out);
    final bytes = base64.decode(b64);
    for (var i = 0; i < bytes.length; i += 16 * 1024) {
      input.add(Uint8List.sublistView(bytes, i,
          i + 16 * 1024 < bytes.length ? i + 16 * 1024 : bytes.length));
    }
    input.close();
    return jsonDecode(utf8.decode(out.bytes.takeBytes()));
  } on Exception {
    return null;
  }
}

class _Capped implements Sink<List<int>> {
  _Capped(this.limit);

  final int limit;
  final BytesBuilder bytes = BytesBuilder(copy: false);

  @override
  void add(List<int> chunk) {
    if (bytes.length + chunk.length > limit) {
      throw const FormatException('a room message unpacks to too much');
    }
    bytes.add(chunk);
  }

  @override
  void close() {}
}
