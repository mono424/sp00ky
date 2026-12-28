/// Every timing constant of the saga core in one place. Sagas never create a
/// `Timer`; they yield `timer.set` effects with one of these delays, so a test
/// can pin the schedule by asserting the effect log.
///
/// Values are copied verbatim from `packages/core/src/kernel/constants.ts` so
/// the Dart and TypeScript clients back off identically against the same
/// backend.
library;

/// Minimum gap between two materializations of one query. The first change
/// after a quiet spell materializes on the next tick; changes inside the
/// window fold into one trailing run at its end.
const int materializeDebounceMs = 50;

/// Minimum gap between two batched edge re-reads driven by LIVE dirt. Dirt
/// after a quiet spell is read after [membershipLeadingMs]; dirt inside the
/// window waits for its end.
const int membershipCoalesceMs = 50;

/// Leading wait before the first re-read of a burst. One edge transaction fans
/// out as a run of notifications landing within a few milliseconds; this folds
/// the run into the first read instead of paying a second round trip for it.
const int membershipLeadingMs = 5;

/// Re-read ladder while the server reports a view as `materializing`.
const List<int> materializingRereadLadderMs = [150, 400, 1000];

/// How long an acked outbox item stays in the overlay when membership never
/// names it.
const int ackGraceMs = 30000;

/// Ids per body-fetch statement.
const int fetchChunk = 500;

/// Chunks fetched and landed per round of the fetch loop. Dart only. Rows land
/// between rounds, and each round plans again, so a backlog neither hides what
/// already arrived nor holds back a row that became known meanwhile.
const int fetchRoundChunks = 4;

/// Outbox statements per push request.
const int outboxBatchSize = 50;

/// Push deadline per outbox batch.
const int pushTimeoutMs = 30000;

/// Exponential backoff for outbox / fetch / registration retries.
const int retryBaseMs = 500;
const int retryMaxMs = 15000;

/// Registration attempts before a query is reported as failed to settle.
const int registerMaxRetries = 3;

/// Pacing of repeated view-lost recovery. The first re-registration after a
/// `_00_query` row reads as gone is immediate; each further one for the same
/// query, before the row has been seen again, waits on this backoff.
const int viewLostRetryBaseMs = 1000;
const int viewLostRetryMaxMs = 30000;

/// `_00_list_ref` poll cadence (fallback when LIVE is quiet).
const int listRefPollBaseMs = 500;
const int listRefPollMaxMs = 5000;
const int listRefRowBudget = 1500;
const int listRefLargeViewEdges = 1000;
const int listRefLargeViewPollMs = 15000;

/// Self-heal cadence while sync health is degraded.
const int selfHealBaseMs = 2000;
const int selfHealMaxMs = 30000;

/// Consecutive failed rounds before health flips to degraded.
const int degradeAfterFailures = 3;

/// Burst coalescing of reconnects.
const int reconnectRefetchCooldownMs = 10000;

/// A socket back within this long finds its views where it left them: they
/// outlive it by their TTL. Longer than any blip, well short of the TTL.
const int shortOutageMs = 60000;

/// Waiting for `$auth.id` to be visible after a reconnect.
const int authReadyRetryMs = 500;
const int authReadyMaxAttempts = 10;

/// Heartbeat at this fraction of the shortest ttl in state.
const double ttlHeartbeatFraction = 0.5;

/// Orphan body collection: first sweep this long after boot (the circuit is
/// primed and the first registrations have answered), then every
/// [gcIntervalMs], deleting [gcChunk] bodies per step.
const int gcBootDelayMs = 30000;
const int gcIntervalMs = 60 * 60 * 1000;
const int gcChunk = 200;

/// A `_00_view` row no query has resolved for this long is retired, and the
/// bodies only it vouched for become collectable.
const int viewRetentionMs = 14 * 24 * 60 * 60 * 1000;

/// Rolling telemetry sample window per query.
const int telemetrySampleWindow = 100;

int backoffMs(int attempt, {int base = retryBaseMs, int max = retryMaxMs}) {
  final n = attempt.clamp(0, 30);
  final scaled = base * (1 << n);
  return scaled < max ? scaled : max;
}
