import type { QueryPlan, RecordId } from '@spooky-sync/query-builder';
import type {
  ConnectionState,
  MutationEventType,
  QueryHash,
  QueryTimeToLive,
  RecordVersionArray,
  RegistrationTimings,
  SyncHealth,
} from '../types';
import type { QueryLifecycle } from './lifecycle';
import type { LaneState } from '../kernel/saga';
import { emptyLanes } from '../kernel/saga';

export type Row = Record<string, unknown>;

/** Everything a query is, minus anything that changes after registration. */
export interface QueryDefinition {
  /** Session-salted `_00_query:<hash>` record id: the remote view id. */
  readonly id: RecordId<string>;
  readonly hash: QueryHash;
  /** Unsalted `sha256({surql, params})`: key of the durable `_00_view` row. */
  readonly viewKey: string;
  readonly surql: string;
  readonly params: Readonly<Record<string, unknown>>;
  readonly plan?: QueryPlan;
  readonly ttl: QueryTimeToLive;
  readonly ttlMs: number;
  readonly tableName: string;
  readonly createdAt: number;
}

export type ServerViewState = 'materializing' | 'ready' | null;

export interface QueryTelemetry {
  readonly updateCount: number;
  readonly errorCount: number;
  readonly lastUpdatedAt: number | null;
  readonly materializationSamples: ReadonlyArray<number>;
  readonly lastIngestLatencyMs: number | null;
  readonly phaseSamples: Readonly<Record<string, ReadonlyArray<number>>>;
  readonly phaseLast: Readonly<Record<string, number | null>>;
  readonly registrationTimings: RegistrationTimings;
}

export interface QueryEntry {
  readonly def: QueryDefinition;
  readonly lifecycle: QueryLifecycle;
  /** Server membership (ids + versions) or the durable seed. */
  readonly remoteArray: RecordVersionArray;
  /** The in-browser SSP view's id-set: local truth for "does this row match". */
  readonly localArray: RecordVersionArray;
  readonly subqueryRemoteArray: RecordVersionArray;
  readonly records: ReadonlyArray<Row>;
  readonly serverState: ServerViewState;
  readonly subscribers: number;
  /**
   * True when this entry was created by `db.preload` and no foreground
   * consumer (`query.run()` / `subscribe()`) has claimed it yet. Preload-only
   * registrations run in the background `low` priority lane; foreground views
   * run at `high` (cold) or `normal` (warm) even before `subscribe()` attaches.
   */
  readonly preloaded: boolean;
  readonly lastSubscriberLeftAt: number | null;
  readonly lastHeartbeatAt: number | null;
  readonly lastPolledAt: number | null;
  readonly registerAttempts: number;
  /**
   * Re-registrations issued because the `_00_query` row read as gone, since
   * the row was last seen. Paces the next one (see `applyMembership`).
   */
  readonly viewLostCount: number;
  /** When the paced re-registration is due; null when none is pending. */
  readonly viewLostRetryAt: number | null;
  readonly telemetry: QueryTelemetry;
}

export type OutboxStatus = 'pending' | 'acked';

/** In-memory mirror of one `_00_pending_mutations` row plus its push progress. */
export interface OutboxItem {
  readonly id: string;
  readonly type: MutationEventType;
  readonly recordId: string;
  readonly table: string;
  readonly status: OutboxStatus;
  readonly ackedAt: number | null;
  /** The version the server gave an UPDATE it acknowledged, where it said so. */
  readonly ackedAs?: number;
  readonly attempts: number;
  /**
   * A request carrying this row may have committed without the answer
   * reaching this client: it threw a transport error, or the row was loaded
   * from the store, so a session that died mid-push may have sent it. Its
   * CREATE then accepts the row already on the server when that row holds
   * what it would write (see `remoteBatch`). Absent means false.
   */
  readonly inDoubt?: boolean;
}

export type TabRole = 'solo' | 'leader' | 'follower';

/** An `updateBases` entry no server version equals. */
export const NO_BASE = Number.NEGATIVE_INFINITY;

/** A debounced update accumulating locally until its flush writes the outbox row. */
export interface PendingWrite {
  readonly key: string;
  readonly table: string;
  readonly recordId: string;
  readonly data: Readonly<Record<string, unknown>>;
  readonly before: Readonly<Record<string, unknown>> | null;
  readonly firstAt: number;
  /** Its durable copy in `_00_pending_writes`; null when `flushOnHide` is off. */
  readonly mirrorId: string | null;
}

/**
 * A create or delete a channel peer sent, applied here before the server has
 * it (see `modules/channel`). Shown like an own optimistic write through the
 * overlay; when `expiresAt` passes it is either confirmed (the server's body
 * landed) or undone.
 */
export interface PeerWrite {
  readonly kind: 'create' | 'delete';
  readonly table: string;
  readonly expiresAt: number;
}

export interface SyncSlice {
  readonly health: SyncHealth;
  readonly consecutiveFailures: number;
  readonly hasSyncedOnce: boolean;
  readonly selfHealAttempts: number;
  readonly pollIdleStreak: number;
  readonly lastReconnectRefetchAt: number | null;
  readonly needsResubscribe: boolean;
  /** When the socket dropped; null while it is up. */
  readonly droppedAt: number | null;
  readonly fetchAttempts: number;
  readonly liveUuid: string | null;
  readonly liveTable: string | null;
  readonly lanes: LaneState;
}

export interface ClientState {
  readonly sessionId: string | null;
  readonly userId: string | null;
  /** The principal the current session salt was minted for. */
  readonly saltUserId: string | null;
  /**
   * This page's secret, sent with every registration (`$config.owner`). An
   * anonymous view answers only to the secret it was registered with, so it
   * lives as long as the page's views: a reconnect keeps it, and a reload
   * that keeps the salt keeps it too.
   */
  readonly ownerSecret: string | null;
  /** Latest bucket-switch target; an older switch that wakes up to a newer target skips. */
  readonly pendingBucket: string | null;
  /**
   * The principal changed and queries are still being moved to their new ids:
   * registrations wait, or each query registers under an id the page gives up
   * a moment later (`authFlip`).
   */
  readonly rekeying: boolean;
  readonly tabId: string;
  readonly tabRole: TabRole;
  readonly bucketId: string | null;
  readonly localReady: boolean;
  readonly primed: boolean;
  readonly queries: ReadonlyMap<QueryHash, QueryEntry>;
  /** Hashes whose local registration is in flight (dedupes concurrent `query()` calls). */
  readonly registering: ReadonlySet<QueryHash>;
  /** Re-read attempts per hash while the server reports a view as `materializing`. */
  readonly membershipReread: ReadonlyMap<QueryHash, number>;
  /** Local body versions (`_00_rv`) by encoded record id. */
  readonly versions: ReadonlyMap<string, number>;
  /**
   * What each durable `_00_view` row vouches for, by view key: its members
   * and subquery children. A body no row names is an orphan: it never paints
   * before the server answers and the GC deletes it.
   */
  readonly views: ReadonlyMap<string, ReadonlyArray<string>>;
  readonly outbox: ReadonlyArray<OutboxItem>;
  readonly pendingWrites: ReadonlyMap<string, PendingWrite>;
  /**
   * Per record with writes still pending: the server version the next UPDATE
   * of it was built on, as the last acknowledged one left it, or `NO_BASE`
   * once that is unknown. See `settleUpdateVersion` (mutation/push.saga).
   */
  readonly updateBases: ReadonlyMap<string, number>;
  /**
   * The server refused `_00_client` (its schema predates it): pushes go out
   * without acks from then on. See `remoteBatch` (mutation/rows).
   */
  readonly clientAcksUnsupported: boolean;
  /** Channel peers' unconfirmed creates and deletes, by record id. */
  readonly peerWrites: ReadonlyMap<string, PeerWrite>;
  readonly failedCount: number;
  /** Queries whose render inputs changed since their last materialization. */
  readonly dirty: ReadonlySet<QueryHash>;
  /** Queries whose server membership must be re-read. */
  readonly membershipDirty: ReadonlySet<QueryHash>;
  /**
   * When the pending `'membership'` timer fires (epoch ms), or `null` when none
   * is pending. Past while its read runs, so an arm in that window waits for
   * the read's own tail instead of queueing a second read. Arms only ever pull
   * it earlier: see `armMembershipRead`.
   */
  readonly membershipDueAt: number | null;
  readonly sync: SyncSlice;
}

export const emptyTelemetry = (): QueryTelemetry => ({
  updateCount: 0,
  errorCount: 0,
  lastUpdatedAt: null,
  materializationSamples: [],
  lastIngestLatencyMs: null,
  phaseSamples: {},
  phaseLast: {},
  registrationTimings: { parseMs: null, planMs: null, snapshotMs: null, wallMs: null },
});

export const initialHealth = (connection: ConnectionState = 'disconnected'): SyncHealth => ({
  status: 'healthy',
  consecutiveFailures: 0,
  everConnected: false,
  connection,
});

export function emptyState(init: { tabId: string }): ClientState {
  return {
    sessionId: null,
    userId: null,
    saltUserId: null,
    ownerSecret: null,
    pendingBucket: null,
    rekeying: false,
    tabId: init.tabId,
    tabRole: 'solo',
    bucketId: null,
    localReady: false,
    primed: false,
    queries: new Map(),
    registering: new Set(),
    membershipReread: new Map(),
    versions: new Map(),
    views: new Map(),
    outbox: [],
    pendingWrites: new Map(),
    updateBases: new Map(),
    clientAcksUnsupported: false,
    peerWrites: new Map(),
    failedCount: 0,
    dirty: new Set(),
    membershipDirty: new Set(),
    membershipDueAt: null,
    sync: {
      health: initialHealth(),
      consecutiveFailures: 0,
      hasSyncedOnce: false,
      selfHealAttempts: 0,
      pollIdleStreak: 0,
      lastReconnectRefetchAt: null,
      needsResubscribe: false,
      droppedAt: null,
      fetchAttempts: 0,
      liveUuid: null,
      liveTable: null,
      lanes: emptyLanes(),
    },
  };
}
