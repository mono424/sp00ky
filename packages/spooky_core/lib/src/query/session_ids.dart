/// Stands in [SessionIds.list] for sockets whose id it does not have. No
/// session has this id.
const String unknownSocket = 'unknown';

/// More reconnects than that within the life of a view are left to the
/// unfiltered LIVE.
const int maxSessionIds = 128;

/// The `session::id()`s of the sockets a client has had, oldest first.
///
/// An edge of a view names the socket that registered the view, which need not
/// be the one now open, so the LIVE query is filtered to all of them (see
/// `listRefLive`). An id that is missing here would cost the changes of every
/// row whose edge names it: such a list says so ([unknownSocket]), and the LIVE
/// of a user's own table then goes without the filter.
class SessionIds {
  final List<String> _seen = [];

  /// A socket is open that has not said its id.
  bool _silent = false;

  /// An id is missing from [_seen].
  bool _lost = false;

  /// A socket opened.
  void opened() {
    if (_silent) _lost = true;
    _silent = true;
  }

  /// The socket now open said its id.
  void learned(String sid) {
    _silent = false;
    if (_seen.contains(sid)) return;
    _seen.add(sid);
    if (_seen.length <= maxSessionIds) return;
    _seen.removeAt(0);
    _lost = true;
  }

  List<String> get list =>
      List.unmodifiable([if (_lost) unknownSocket, ..._seen]);
}
