/**
 * Every timing constant of the saga core in one place. Sagas never call
 * `setTimeout`; they yield `timer.set` effects with one of these delays, so a
 * test can pin the schedule by asserting the effect log.
 */

/**
 * Minimum gap between two materializations of one query. The first change
 * after a quiet spell materializes on the next tick; changes inside the window
 * fold into one trailing run at its end.
 */
export const MATERIALIZE_DEBOUNCE_MS = 50;
/**
 * Minimum gap between two batched edge re-reads driven by LIVE dirt. Dirt
 * after a quiet spell is read after {@link MEMBERSHIP_LEADING_MS}; dirt inside
 * the window waits for its end.
 */
export const MEMBERSHIP_COALESCE_MS = 50;
/**
 * Leading wait before the first re-read of a burst. One edge transaction fans
 * out as a run of notifications landing within a few milliseconds; this folds
 * the run into the first read instead of paying a second round trip for it.
 */
export const MEMBERSHIP_LEADING_MS = 5;
/** Re-read ladder while the server reports a view as `materializing`. */
export const MATERIALIZING_REREAD_LADDER_MS: readonly number[] = [50, 100, 200, 400, 800, 1500];
/**
 * A `membershipDueAt` this far in the past belongs to a read that never
 * finished (its saga was dropped): arm a new read instead of waiting on it.
 * Well past the longest read, a timed-out chunk plus a timed-out re-read.
 */
export const MEMBERSHIP_DUE_STALE_MS = 180_000;
/** How long an acked outbox item stays in the overlay when membership never names it. */
export const ACK_GRACE_MS = 30_000;
/** Ids per body-fetch statement. */
export const FETCH_CHUNK = 500;
/** Outbox statements per push request. */
export const OUTBOX_BATCH_SIZE = 50;
/** Push deadline per outbox batch. */
export const PUSH_TIMEOUT_MS = 30_000;
/** Exponential backoff for outbox / fetch / registration retries. */
export const RETRY_BASE_MS = 500;
export const RETRY_MAX_MS = 15_000;
/** Registration attempts before a query is reported as failed to settle. */
export const REGISTER_MAX_RETRIES = 3;
/**
 * Pacing of repeated view-lost recovery. The first re-registration after a
 * `_00_query` row reads as gone is immediate; each further one for the same
 * query, before the row has been seen again, waits on this backoff.
 */
export const VIEW_LOST_RETRY_BASE_MS = 1_000;
export const VIEW_LOST_RETRY_MAX_MS = 30_000;
/** `_00_list_ref` poll cadence (fallback when LIVE is quiet). */
export const LIST_REF_POLL_BASE_MS = 500;
export const LIST_REF_POLL_MAX_MS = 5_000;
export const LIST_REF_ROW_BUDGET = 1_500;
export const LIST_REF_LARGE_VIEW_EDGES = 1_000;
export const LIST_REF_LARGE_VIEW_POLL_MS = 15_000;
/** Self-heal cadence while sync health is degraded. */
export const SELF_HEAL_BASE_MS = 2_000;
export const SELF_HEAL_MAX_MS = 30_000;
/** Consecutive failed rounds before health flips to degraded. */
export const DEGRADE_AFTER_FAILURES = 3;
/** Burst coalescing of reconnects. */
export const RECONNECT_REFETCH_COOLDOWN_MS = 10_000;
/**
 * A socket back within this long finds its views where it left them: they
 * outlive it by their TTL. Longer than any blip, well short of the TTL.
 */
export const SHORT_OUTAGE_MS = 60_000;
/** Waiting for `$auth.id` to be visible after a reconnect. */
export const AUTH_READY_RETRY_MS = 500;
export const AUTH_READY_MAX_ATTEMPTS = 10;
/** Heartbeat at this fraction of the shortest ttl in state. */
export const TTL_HEARTBEAT_FRACTION = 0.5;
/**
 * How long past its due flush another tab's `_00_pending_writes` row may sit
 * before it counts as abandoned (its tab died before the flush) and is moved
 * into the outbox here.
 */
export const PENDING_WRITE_ORPHAN_MS = 3_000;
/**
 * Orphan body garbage collection: the first sweep waits this long after boot
 * (off the first paint and the first sync round), then repeats on the interval.
 */
export const GC_BOOT_DELAY_MS = 30_000;
export const GC_INTERVAL_MS = 60 * 60 * 1000;
/** Ids deleted per GC step. */
export const GC_CHUNK = 200;
/**
 * A `_00_view` row no query has resolved for this long stops vouching for its
 * ids (the sweep deletes it, so its bodies can be collected). Each session
 * that resolves a query rewrites its row, so this only retires query shapes
 * the app no longer runs.
 */
export const VIEW_RETENTION_MS = 14 * 24 * 60 * 60 * 1000;
/** Remote adapter slot limit. */
export const REMOTE_CONCURRENCY = 16;
/**
 * Max concurrent low-priority remote RPCs (preloads, polls, heartbeats) out of
 * the remote slot budget, leaving the rest to traffic a user waits on.
 */
export const REMOTE_LOW_PRIORITY_SLOTS = 2;
/** Default grace period before `deregisterQuery` evicts an unsubscribed view. */
export const DEREGISTER_GRACE_MS = 15_000;
/** Rolling telemetry sample window per query. */
export const TELEMETRY_SAMPLE_WINDOW = 100;

export function backoffMs(attempt: number, base = RETRY_BASE_MS, max = RETRY_MAX_MS): number {
  const n = Math.max(0, Math.min(attempt, 30));
  return Math.min(max, base * 2 ** n);
}
