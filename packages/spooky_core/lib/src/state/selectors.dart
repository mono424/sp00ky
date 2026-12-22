import 'dart:math' as math;

import '../kernel/constants.dart';
import '../modules/query_builder.dart' show RelationPlan;
import '../types.dart';
import 'client_state.dart';
import 'lifecycle.dart';

/// Pure reads over [ClientState]. Sagas use them through `Fx.stateRead`.

QueryEntry? queryByHash(ClientState s, QueryHash hash) => s.queries[hash];

List<QueryHash> activeHashes(ClientState s) => s.queries.keys.toList();

List<QueryHash> hashesForTable(ClientState s, String table) => [
      for (final e in s.queries.entries)
        if (e.value.def.tableName == table) e.key,
    ];

QueryStatus? queryStatus(ClientState s, QueryHash hash) {
  final e = s.queries[hash];
  return e == null ? null : deriveStatus(e.lifecycle);
}

class Overlay {
  const Overlay({required this.writes, required this.deletes});

  /// Ids with an unsynced or just-acked create/update.
  final Set<String> writes;

  /// Ids with an unsynced or just-acked delete.
  final Set<String> deletes;
}

/// The optimistic overlay, derived from the outbox (pending AND acked items)
/// and the channel peers' unconfirmed creates and deletes.
Overlay overlay(ClientState s) {
  final writes = <String>{};
  final deletes = <String>{};
  for (final item in s.outbox) {
    if (item.type == MutationEventType.delete) {
      deletes.add(item.recordId);
    } else {
      writes.add(item.recordId);
    }
  }
  // Channel peers' writes show exactly like our own until confirmed or undone.
  for (final MapEntry(key: id, value: write) in s.peerWrites.entries) {
    if (write.kind == PeerWriteKind.delete) {
      deletes.add(id);
    } else {
      writes.add(id);
    }
  }
  return Overlay(writes: writes, deletes: deletes);
}

Set<String> pendingDeleteIds(ClientState s) => {
      for (final i in s.outbox)
        if (i.type == MutationEventType.delete) i.recordId,
    };

bool hasAckedWrites(ClientState s) =>
    s.outbox.any((i) => i.status == OutboxStatus.acked);

int pendingMutationCount(ClientState s) =>
    s.outbox.where((i) => i.status == OutboxStatus.pending).length;

/// Record ids with a local write the server has not acknowledged yet: a queued
/// outbox item, or a debounced patch not flushed to the outbox. An acked item
/// is synced, so it does not count.
Set<String> unsyncedRecordIds(ClientState s) => {
      for (final i in s.outbox)
        if (i.status == OutboxStatus.pending) i.recordId,
      for (final w in s.pendingWrites.values) w.recordId,
    };

/// Queries with traffic the user is waiting on. A re-registration of a query
/// that already shows rows (every mounted query after a restart) is left out:
/// it only confirms what the cache painted, and any newer body it finds is
/// fetched by `fetchRows`, which counts.
int fetchingQueryCount(ClientState s) =>
    s.queries.values.where((e) => isForegroundFetching(e.lifecycle)).length;

/// More versions than a row can be ahead of its membership by lag, guesses or
/// merged writes.
const _renumbered = 1000;

/// Whether the held body of [id] is missing or older than version [v] of its
/// membership.
///
/// Also when the held number is far above everything the server names the row
/// with. The number is then from another count: the SSP makes versions up for
/// a row whose own did not advance (its floor is the highest version of any
/// row), and a rebuilt SSP reads them back from the ledger, a million lower.
/// Compared as they are, the held body would win for good and no change of the
/// row would ever show again.
bool _isStale(ClientState s, String id, int v) {
  final held = s.versions[id] ?? -1;
  if (held < v) return true;
  if (held <= v + _renumbered) return false;
  // Another query may still name it in the held count: then that one stands.
  bool names((String, int) rv) => rv.$1 == id && held <= rv.$2 + _renumbered;
  return !s.queries.values.any(
      (e) => e.remoteArray.any(names) || e.subqueryRemoteArray.any(names));
}

/// Whether a body the server read at version [v] lacks an own write it has
/// acknowledged since, while the row held here has it. Such a body was on its
/// way when the acknowledgement came; it would show the value before the write
/// until membership names the write. Never for a row [planFetch] would then ask
/// for again.
bool isOvertaken(ClientState s, String id, int v) {
  final held = s.versions[id];
  if (held == null || held <= v || held > v + _renumbered) return false;
  return s.outbox.any((i) {
    final as = i.ackedAs;
    return i.recordId == id &&
        i.status == OutboxStatus.acked &&
        as != null &&
        as > v &&
        as <= held;
  });
}

/// Whether the membership of some query names [id] at a version above [v].
bool isNamedAbove(ClientState s, String id, int v) {
  bool above((String, int) rv) => rv.$1 == id && rv.$2 > v;
  return s.queries.values.any(
      (e) => e.remoteArray.any(above) || e.subqueryRemoteArray.any(above));
}

/// Membership entries whose body is missing or older locally.
RecordVersionArray needed(ClientState s, QueryHash hash) {
  final e = s.queries[hash];
  if (e == null || !hasServerMembership(e.lifecycle)) return const [];
  final deletes = pendingDeleteIds(s);
  return e.remoteArray
      .where((rv) => !deletes.contains(rv.$1) && _isStale(s, rv.$1, rv.$2))
      .toList();
}

/// Subquery child bodies missing or stale locally (never part of [settled]).
RecordVersionArray neededChildren(ClientState s, QueryHash hash) {
  final e = s.queries[hash];
  if (e == null || e.subqueryRemoteArray.isEmpty) return const [];
  return e.subqueryRemoteArray
      .where((rv) => _isStale(s, rv.$1, rv.$2))
      .toList();
}

class FetchPlan {
  const FetchPlan({
    required this.hashes,
    required this.chunks,
    required this.versions,
  });

  /// Queries whose primary membership needs bodies (they flip to `fetching`).
  final List<QueryHash> hashes;
  final List<List<String>> chunks;

  /// Highest requested version per id, across every query naming it.
  final Map<String, int> versions;
}

/// Cross-query, deduped, chunked list of ids to pull from the server: the next
/// round's worth, smallest need first, so one row that was just requested does
/// not wait for another query's thousands. The loop plans again after a round.
FetchPlan planFetch(ClientState s,
    {int chunkSize = fetchChunk, int maxChunks = fetchRoundChunks}) {
  final versions = <String, int>{};
  final hashes = <QueryHash>[];
  void add(RecordVersionArray pairs) {
    for (final (id, v) in pairs) {
      versions[id] = math.max(v, versions[id] ?? -1);
    }
  }

  final wants = [
    for (final hash in s.queries.keys)
      (hash: hash, missing: needed(s, hash), children: neededChildren(s, hash))
  ];
  // A stable sort: queries needing the same amount keep their registration
  // order.
  final order = List<int>.generate(wants.length, (i) => i)
    ..sort((a, b) {
      final size = wants[a].missing.length + wants[a].children.length;
      final other = wants[b].missing.length + wants[b].children.length;
      return size != other ? size.compareTo(other) : a.compareTo(b);
    });
  for (final i in order) {
    final want = wants[i];
    if (want.missing.isNotEmpty) hashes.add(want.hash);
    add(want.missing);
    add(want.children);
  }
  final all = versions.keys.toList();
  final chunks = <List<String>>[];
  for (var i = 0;
      i < all.length && chunks.length < maxChunks;
      i += chunkSize) {
    chunks.add(all.sublist(i, math.min(i + chunkSize, all.length)));
  }
  return FetchPlan(hashes: hashes, chunks: chunks, versions: versions);
}

/// "This query's rows are authoritative and complete": server membership
/// accepted, every body present at its version, nothing waiting to be
/// re-rendered, subscribers told at least once.
bool settled(ClientState s, QueryHash hash) {
  final e = s.queries[hash];
  if (e == null || e.lifecycle.phase != QueryPhase.live) return false;
  return needed(s, hash).isEmpty &&
      !s.dirty.contains(hash) &&
      e.lifecycle.notified;
}

bool settleFailed(ClientState s, QueryHash hash) {
  final e = s.queries[hash];
  return e == null || e.lifecycle.remote == RemotePhase.failed;
}

List<QueryHash> desiredRegistrations(ClientState s) => [
      for (final e in s.queries.entries)
        if (e.value.lifecycle.remote == RemotePhase.unregistered) e.key,
    ];

/// The bodies the orphan collector must keep: internal rows, what a durable
/// `_00_view` row vouches for ([viewIds], members and subquery children), what
/// any query in state holds as members or children or renders as a joined
/// row, and anything a write is still in flight for.
///
/// The joined rows matter before the server has answered: a view row written
/// before children were recorded names none, and offline nothing fills
/// `subqueryRemoteArray`, yet the list on screen is showing those rows.
bool Function(String id) retained(ClientState s, Set<String> viewIds) {
  final held = <String>{};
  for (final e in s.queries.values) {
    for (final (id, _) in e.remoteArray) {
      held.add(id);
    }
    for (final (id, _) in e.subqueryRemoteArray) {
      held.add(id);
    }
    _joinedIds(e.records, e.def.relations, held);
  }
  for (final item in s.outbox) {
    held.add(item.recordId);
  }
  for (final write in s.pendingWrites.values) {
    held.add(write.recordId);
  }
  return (id) =>
      id.startsWith('_00_') || viewIds.contains(id) || held.contains(id);
}

/// The ids of the rows [relations] attached to [rows], at every level.
void _joinedIds(
    List<Row> rows, List<RelationPlan> relations, Set<String> out) {
  for (final relation in relations) {
    final children = <Row>[];
    for (final row in rows) {
      final value = row[relation.alias];
      if (value is Map<String, dynamic>) {
        children.add(value);
      } else if (value is List) {
        children.addAll(value.whereType<Row>());
      }
    }
    for (final child in children) {
      final id = child['id'];
      if (id != null) out.add(id.toString());
    }
    _joinedIds(children, relation.relations, out);
  }
}

List<QueryHash> evictable(ClientState s, int now) => [
      for (final e in s.queries.entries)
        if (e.value.subscribers == 0 &&
            e.value.lastSubscriberLeftAt != null &&
            now - e.value.lastSubscriberLeftAt! >= e.value.def.ttlMs)
          e.key,
    ];

int? shortestTtlMs(ClientState s) {
  int? min;
  for (final e in s.queries.values) {
    min = min == null ? e.def.ttlMs : math.min(min, e.def.ttlMs);
  }
  return min;
}

PhaseStat phaseStatOf(List<double> samples, double? lastMs) {
  if (samples.isEmpty) {
    return PhaseStat(lastMs: lastMs, count: 0);
  }
  final sorted = [...samples]..sort();
  double pick(double q) =>
      sorted[math.min(sorted.length - 1, (q * sorted.length).floor())];
  return PhaseStat(
    lastMs: lastMs,
    p50: pick(0.5),
    p90: pick(0.9),
    p99: pick(0.99),
    count: samples.length,
  );
}

/// Per-query processing-time breakdown.
QueryTimings phaseTimings(QueryEntry e) {
  final t = e.telemetry;
  PhaseStat stat(String phase) =>
      phaseStatOf(t.phaseSamples[phase] ?? const [], t.phaseLast[phase]);
  return QueryTimings(
    ssp: phaseStatOf(t.materializationSamples, t.lastIngestLatencyMs),
    sspStoreApply: stat(TimingPhase.sspStoreApply),
    sspCircuitStep: stat(TimingPhase.sspCircuitStep),
    sspTransform: stat(TimingPhase.sspTransform),
    localFetch: stat(TimingPhase.localFetch),
    remoteFetch: stat(TimingPhase.remoteFetch),
    frontend: stat(TimingPhase.frontend),
    registration: t.registrationTimings,
    updateCount: t.updateCount,
    errorCount: t.errorCount,
  );
}
