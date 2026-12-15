#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

pub mod admin;
pub mod backend_registry;
pub mod config;
pub mod maintenance_host;
pub mod replica;
pub mod router;

// Backup/restore/backend-health moved to the shared `maintenance` crate so a
// standalone SSP can expose the same plane. These shims keep the historical
// `scheduler::backup::*` / `scheduler::restore::*` paths working.
pub use maintenance::backend_health;
pub mod backup {
    pub use maintenance::backup::*;
    pub use maintenance::routes::{create_backup_router, BackupState};
    pub use maintenance::s3::{ensure_bucket, BackupConfig};
}
pub mod restore {
    pub use maintenance::db::connect_http as connect_remote;
    pub use maintenance::restore::*;
}
pub mod job_scheduler;
pub mod transport;
pub mod messages;
pub mod ingest;
pub mod query;
pub mod metrics;
pub mod ssp_management;
pub mod wal;
pub mod proxy;
pub mod feature_flags;
pub mod heartbeat;
pub mod surreal_watchdog;
pub mod schedule_engine;
pub mod machine_metrics;
pub mod pool_cloud;
pub mod pool_docker;
pub mod pool_engine;
pub mod drift;
pub mod schema;
pub mod changefeed;
pub mod impersonation;
pub mod push;
pub mod handover;
pub mod ssp_handover;

use anyhow::{Context, Result};

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{debug, error, info, trace, warn};

use crate::config::SchedulerConfig;
use crate::messages::BufferedEvent;
use crate::replica::Replica;
use crate::router::SspPool;
use crate::transport::HttpTransport;
use crate::wal::EventWal;

/// Tables a drained batch wrote, i.e. the set whose cached hashes must be
/// recomputed alongside the content.
///
/// The filter is `table_excluded_from_sync`, NOT a raw `_00_` prefix test:
/// `Replica::apply` DOES write the synced meta tables (`_00_user_feature`,
/// `_00_app_release`) into the replica and into `known_tables`. Leaving them
/// out advanced the content while their cached hash stayed behind — exactly
/// the stale-cache drift that makes an SSP's bootstrap integrity check fail,
/// forever and unrecoverably.
fn touched_tables<'a>(events: impl IntoIterator<Item = &'a BufferedEvent>) -> BTreeSet<String> {
    events
        .into_iter()
        .filter(|e| !ssp_protocol::table_excluded_from_sync(&e.update.table))
        .map(|e| e.update.table.clone())
        .collect()
}

/// The drift check's busy source: whatever the event buffer holds at the
/// moment it asks. Read live rather than snapshotted before the check, so an
/// event that lands while the upstream counts run still excludes its table.
struct BufferBusy(Arc<RwLock<VecDeque<BufferedEvent>>>);

#[async_trait::async_trait]
impl crate::drift::BusyTables for BufferBusy {
    async fn busy_tables(&self) -> BTreeSet<String> {
        touched_tables(self.0.read().await.iter())
    }
}

/// Boot-time WAL recovery. Returns the backlog (events past the persisted
/// `snapshot_seq`, in order) and the seq the counter resumes from.
///
/// A backlog is the normal case after a restart: events land in the buffer
/// and the WAL and are only applied at the next drain, so a stop between two
/// drains leaves everything since the last one unapplied. Those fold at the
/// first drain like any other batch. The exception is a process that died
/// inside a drain, after writing some of the batch's rows and before
/// committing (`Replica::interrupted_apply`): re-folding "before out, after
/// in" against rows that already carry the change would leave those tables'
/// hashes wrong for good, so their tables are flagged dirty and the first
/// drain rehashes exactly those from content, and nothing else. This is what
/// replaced the boot-time full rehash of every table.
pub fn recover_wal_backlog(
    replica: &mut Replica,
    wal: &EventWal,
) -> Result<(VecDeque<BufferedEvent>, u64)> {
    let snapshot_seq = replica.snapshot_seq();
    let recovered_events = wal.recover()?;
    let recovered_count = recovered_events.len();

    let max_wal_seq = recovered_events.last().map(|e| e.seq).unwrap_or(0);
    let initial_seq = max_wal_seq.max(snapshot_seq);

    let event_buffer: VecDeque<BufferedEvent> = recovered_events
        .into_iter()
        .filter(|e| e.seq > snapshot_seq)
        .collect();

    if recovered_count > 0 {
        info!(
            recovered_count,
            buffer_size = event_buffer.len(),
            snapshot_seq,
            initial_seq,
            "Recovered events from WAL"
        );
    }
    if !event_buffer.is_empty() {
        let tables = touched_tables(event_buffer.iter());
        if replica.interrupted_apply() {
            warn!(
                tables = ?tables,
                "The previous process died inside a drain; the WAL backlog's tables will be rehashed from content at the first drain"
            );
            replica.mark_tables_dirty(tables);
        } else {
            info!(
                tables = ?tables,
                "WAL backlog was never applied; it folds into the table hashes at the first drain"
            );
        }
    }
    Ok((event_buffer, initial_seq))
}

/// Drain the in-memory event buffer and apply all events to the replica.
/// Also advances `snapshot_seq` and truncates the WAL up to that seq.
/// Returns the number of events applied (may be 0). Does NOT touch `SchedulerStatus`.
pub async fn drain_and_apply(
    event_buffer: &Arc<RwLock<VecDeque<BufferedEvent>>>,
    replica: &Arc<RwLock<Replica>>,
    wal: &Arc<RwLock<EventWal>>,
) -> Result<usize> {
    let events: Vec<BufferedEvent> = {
        let mut buffer = event_buffer.write().await;
        let drained = buffer.drain(..).collect();
        if buffer.capacity() > 1024 {
            buffer.shrink_to(256);
        }
        drained
    };

    // Track which tables this batch touched so the snapshot-state writer
    // only rehashes the affected tables, not the whole replica.
    let touched = touched_tables(&events);
    // And the changefeed position the rows will reflect once applied.
    let max_versionstamp = events.iter().map(|e| e.versionstamp).max().unwrap_or(0);

    // Nothing to apply, and every hash current: done. A dirty table with
    // nothing to apply still needs its from-content rehash below — the
    // persisted hash is wrong until then and a registration would hand it
    // out (the WAL-backlog case at boot, a failed fold, a failed hash).
    let (event_count, max_seq) = if events.is_empty() {
        let rep = replica.read().await;
        if rep.dirty_tables().is_empty() {
            return Ok(0);
        }
        info!(dirty = rep.dirty_tables().len(), "Nothing to apply; rehashing dirty tables from content");
        (0, rep.snapshot_seq())
    } else {
        // Persist the marker before the first row write; if that fails,
        // the touched tables are rehashed from content at this drain's end,
        // which is the same protection by a costlier route.
        let mut rep = replica.write().await;
        if let Err(e) = rep.begin_apply().await {
            warn!(error = %e, "Could not persist the applying marker; rehashing this batch's tables from content");
            rep.mark_tables_dirty(touched.iter().cloned());
        }
        (events.len(), events.last().map(|e| e.seq).unwrap_or(0))
    };

    // Apply in bounded chunks, releasing the write guard between chunks so
    // queued readers (/proxy pages, registration, integrity checks) interleave
    // instead of starving for the whole batch. Safe because `drain_lock`
    // serializes drains and the freeze protocol keeps bootstraps and drains
    // mutually exclusive — nobody hands out hashes mid-batch.
    const DRAIN_APPLY_CHUNK: usize = 256;
    for chunk in events.chunks(DRAIN_APPLY_CHUNK) {
        let mut rep = replica.write().await;
        for event in chunk {
            // Sync-excluded tables were never cloned into the replica, so
            // applying them is guaranteed to fail — `_00_heartbeat`'s probe
            // write logged "table does not exist" every 30s. The SSPs still
            // receive these events via the broadcast; the replica just has no
            // business storing them.
            if ssp_protocol::table_excluded_from_sync(&event.update.table) {
                continue;
            }
            let op = match event.update.operation {
                crate::messages::RecordOp::Create => crate::replica::RecordOp::Create,
                crate::messages::RecordOp::Update => crate::replica::RecordOp::Update,
                crate::messages::RecordOp::Delete => crate::replica::RecordOp::Delete,
            };
            if let Err(e) = rep
                .apply(
                    &event.update.table,
                    op,
                    &event.update.record_id,
                    event.update.data.clone(),
                )
                .await
            {
                error!(seq = event.seq, error = ?e, "Failed to apply event to snapshot");
            }
        }
    }

    // The per-table hashes were folded event by event inside `apply` above,
    // so this rehashes only tables the fold could not keep current (dirty).
    // Under a READ guard: a from-content hash pages a whole table out of
    // RocksDB, and holding the write lock for that starved /proxy for minutes
    // on large tables. The content can't move underneath us: drains are
    // serialized by `drain_lock` and ingest only appends to the buffer.
    let (hashed, failed) = {
        let rep = replica.read().await;
        // An empty explicit set: nothing beyond the dirty tables. `touched`
        // is only kept for the trace below.
        rep.compute_hashes_for(Some(&BTreeSet::new())).await
    };
    debug!(touched = touched.len(), rehashed = hashed.len(), "Drain hashes folded; rehashed only dirty tables");
    {
        let mut rep = replica.write().await;
        rep.set_changefeed_vs(max_versionstamp);
        if let Err(e) = rep.commit_snapshot_state(max_seq, hashed, failed).await {
            error!(error = %e, "Failed to persist snapshot state");
        }
    }

    // Truncation rewrites the whole WAL file synchronously — blocking pool,
    // not a runtime worker (see handle_ingest's append for the same pattern).
    {
        let wal_guard = Arc::clone(wal).write_owned().await;
        let truncate_result = tokio::task::spawn_blocking(move || {
            let mut wal = wal_guard;
            wal.truncate(max_seq)
        })
        .await;
        match truncate_result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => error!(error = %e, "Failed to truncate WAL"),
            Err(e) => error!(error = %e, "WAL truncate task panicked"),
        }
    }

    Ok(event_count)
}

/// What [`Scheduler::boot_prepare`] hands [`Scheduler::boot_finish`].
pub struct BootParts {
    shared_db: Arc<maintenance::db::ReconnectingDb>,
    drift_hook: Arc<crate::drift::DriftHook>,
}

/// How [`Scheduler::boot`] comes up.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BootMode {
    /// A start of its own: cold clone or warm reuse of a persisted replica.
    Normal,
    /// Taking over a replica a predecessor handed over a moment ago (see
    /// `crate::handover`): no `_00_query` wipe, no startup drift pass.
    Handover,
}

/// Scheduler lifecycle status
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SchedulerStatus {
    /// Initial DB clone in progress
    Cloning,
    /// Normal operation, snapshot unfrozen
    Ready,
    /// Snapshot frozen — SSP bootstrapping or catching up
    SnapshotFrozen,
    /// Batch-applying buffered events to snapshot
    SnapshotUpdating,
    /// Restore in progress — ingest, register, proxy are all rejected
    Restoring,
}

/// Main Scheduler service that orchestrates SurrealDB and SSP sidecars
pub struct Scheduler {
    config: SchedulerConfig,
    /// Every long-lived upstream handle, for [`Scheduler::database_moved`].
    db_handles: std::sync::Mutex<Vec<Arc<maintenance::db::ReconnectingDb>>>,
    /// Filled in by `start()` once the shared root handle exists. The admin
    /// plane and ingest observers use this slot because their HTTP handlers
    /// are created before the upstream connection is ready.
    pub db_slot: crate::admin::SharedDbSlot,
    transport: Arc<HttpTransport>,
    pub replica: Arc<RwLock<Replica>>,
    pub ssp_pool: Arc<RwLock<SspPool>>,
    pub status: Arc<RwLock<SchedulerStatus>>,
    pub event_buffer: Arc<RwLock<VecDeque<BufferedEvent>>>,
    pub seq_counter: Arc<AtomicU64>,
    pub wal: Arc<RwLock<EventWal>>,
    /// Serializes every `drain_and_apply` caller (periodic updater, SSP
    /// registration, pre-backup) so none of them ever observes — or hands
    /// out hashes for — a half-applied batch.
    pub drain_lock: Arc<tokio::sync::Mutex<()>>,
    start_time: std::time::Instant,
    /// Upstream SurrealDB server version, queried once on connect and surfaced
    /// via `/info` (`"unknown"` until the bootstrap connect populates it).
    surrealdb_version: Arc<RwLock<String>>,
    /// Shared cap for concurrent schedule-observer tasks (see
    /// `IngestState::observer_permits`).
    observer_permits: Arc<tokio::sync::Semaphore>,
    /// Lock-free mirror of the replica's `snapshot_seq` (see
    /// `IngestState::snapshot_seq`).
    snapshot_seq_cell: Arc<AtomicU64>,
    /// E2E heartbeat probe results, surfaced via `/metrics` and `/health`.
    pub heartbeat: Arc<crate::heartbeat::HeartbeatStats>,
    /// The probe's timing config (also drives `/health` staleness math).
    pub heartbeat_config: crate::heartbeat::Config,
    /// Replica-vs-upstream drift bookkeeping (see `drift`), surfaced via
    /// `/health/snapshot` and `/metrics`.
    pub drift: Arc<RwLock<crate::drift::DriftState>>,
    pub drift_config: crate::drift::DriftConfig,
    /// Serializes replica re-clones (admin, breakers, drift) so two of them
    /// can never reset + re-ingest the shared replica concurrently.
    pub reclone_lock: Arc<tokio::sync::Mutex<()>>,
    /// Serialised SSP fan-out shared by every `ingest_state()` (see
    /// `ingest::Fanout`). One consumer per scheduler, or delivery order and
    /// the `Lagging` bookkeeping would race.
    fanout: Arc<crate::ingest::Fanout>,
    /// Changefeed tail state (cursor, lag, doorbell), surfaced via `/health`
    /// and reset by every re-clone. Idle when the transport is `http`.
    pub changefeed: Arc<maintenance::changefeed::TailerStats>,
    /// Rings the tail: the doorbell, the heartbeat probe after its own write,
    /// an operator.
    pub changefeed_notify: Arc<tokio::sync::Notify>,
    /// The query router's state, attached by `main` before `start()`, so the
    /// tail can tear down views for the `_00_query` deletes it reads.
    query_state_slot: std::sync::OnceLock<crate::query::QueryState>,
    /// The health-checked backend list, attached by `main` before `start()`,
    /// so a restart reads back what the last deploy pushed (see
    /// `crate::backend_registry`).
    backend_registry_slot: std::sync::OnceLock<Arc<crate::backend_registry::BackendRegistry>>,
    /// Upstream's table set as the replica follows it (see `crate::schema`).
    pub schema: Arc<crate::schema::SchemaWatch>,
    /// The Web Push engine, published by `start()` once the root handle
    /// exists (see `crate::push`).
    pub push: crate::push::PushSlot,
    /// Caps concurrent push observers (see `crate::push::observe`).
    push_permits: Arc<tokio::sync::Semaphore>,
    /// Handover: this process released its replica to a successor.
    released: AtomicBool,
    /// Handover: the successor committed; this process only relays now.
    committed: Arc<AtomicBool>,
}

impl Scheduler {
    fn track_db_handle(&self, db: &Arc<maintenance::db::ReconnectingDb>) {
        self.db_handles.lock().expect("db handles lock poisoned").push(Arc::clone(db));
    }

    /// The control plane moved SurrealDB to another container: every handle
    /// reconnects now instead of after minutes of failed probes.
    pub fn database_moved(&self) {
        for db in self.db_handles.lock().expect("db handles lock poisoned").iter() {
            db.database_moved();
        }
    }

    /// Create a new Scheduler instance
    pub async fn new(config: SchedulerConfig, transport: Arc<HttpTransport>) -> Result<Self> {
        let strategy = config.load_balance.clone();

        // Initialize persistent replica with embedded SurrealDB/RocksDB
        let mut replica = Replica::new(
            config.replica_db_path.clone(),
        ).await?;

        // Initialize WAL
        let wal = EventWal::new(config.wal_path.clone())?;

        let (event_buffer, initial_seq) = recover_wal_backlog(&mut replica, &wal)?;

        let max_buffer_per_ssp = config.max_buffer_per_ssp;
        let snapshot_seq_cell = replica.snapshot_seq_cell();
        Ok(Self {
            config,
            db_slot: crate::admin::new_db_slot(),
            db_handles: std::sync::Mutex::new(Vec::new()),
            transport,
            replica: Arc::new(RwLock::new(replica)),
            ssp_pool: Arc::new(RwLock::new(SspPool::new(strategy, max_buffer_per_ssp))),
            status: Arc::new(RwLock::new(SchedulerStatus::Cloning)),
            event_buffer: Arc::new(RwLock::new(event_buffer)),
            seq_counter: Arc::new(AtomicU64::new(initial_seq)),
            wal: Arc::new(RwLock::new(wal)),
            drain_lock: Arc::new(tokio::sync::Mutex::new(())),
            start_time: std::time::Instant::now(),
            surrealdb_version: Arc::new(RwLock::new("unknown".to_string())),
            observer_permits: Arc::new(tokio::sync::Semaphore::new(8)),
            snapshot_seq_cell,
            heartbeat: crate::heartbeat::HeartbeatStats::new(),
            heartbeat_config: crate::heartbeat::Config::from_env(),

            drift: Arc::new(RwLock::new(crate::drift::DriftState::default())),
            drift_config: crate::drift::DriftConfig::from_env(),
            reclone_lock: Arc::new(tokio::sync::Mutex::new(())),
            fanout: crate::ingest::Fanout::start(),
            changefeed: maintenance::changefeed::TailerStats::new(),
            changefeed_notify: Arc::new(tokio::sync::Notify::new()),
            query_state_slot: std::sync::OnceLock::new(),
            backend_registry_slot: std::sync::OnceLock::new(),
            schema: Arc::new(crate::schema::SchemaWatch::new()),
            push: crate::push::new_slot(),
            push_permits: Arc::new(tokio::sync::Semaphore::new(crate::push::OBSERVE_PERMITS)),
            released: AtomicBool::new(false),
            committed: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Hand the tail the query router's tracker. Must run before `start()`
    /// when the transport is `changefeed`; a second call is ignored.
    pub fn attach_query_state(&self, state: crate::query::QueryState) {
        let _ = self.query_state_slot.set(state);
    }

    /// Hand over the backend registry. Must run before `metrics_state()` and
    /// `start()`; a second call is ignored.
    pub fn attach_backend_registry(&self, registry: Arc<crate::backend_registry::BackendRegistry>) {
        let _ = self.backend_registry_slot.set(registry);
    }

    /// Get ingest state for HTTP handlers
    pub fn ingest_state(&self) -> crate::ingest::IngestState {
        crate::ingest::IngestState {
            replica: Arc::clone(&self.replica),
            transport: Arc::clone(&self.transport),
            ssp_pool: Arc::clone(&self.ssp_pool),
            status: Arc::clone(&self.status),
            event_buffer: Arc::clone(&self.event_buffer),
            seq_counter: Arc::clone(&self.seq_counter),
            wal: Arc::clone(&self.wal),
            drain_lock: Arc::clone(&self.drain_lock),
            db_slot: Arc::clone(&self.db_slot),
            job_tables: Arc::new(crate::schedule_engine::job_tables_from_env()),
            observer_permits: Arc::clone(&self.observer_permits),
            snapshot_seq: Arc::clone(&self.snapshot_seq_cell),
            fanout: Arc::clone(&self.fanout),
            schema: Arc::clone(&self.schema.cell),
            push: Arc::clone(&self.push),
            push_permits: Arc::clone(&self.push_permits),
        }
    }

    /// Get query state for HTTP handlers
    pub fn query_state(&self) -> crate::query::QueryState {
        crate::query::QueryState {
            ssp_pool: Arc::clone(&self.ssp_pool),
            transport: Arc::clone(&self.transport),
            query_tracker: Arc::new(crate::query::QueryTracker::new()),
        }
    }

    /// Get job state for HTTP handlers
    pub fn job_state(&self) -> crate::job_scheduler::JobState {
        crate::job_scheduler::JobState {
            ssp_pool: Arc::clone(&self.ssp_pool),
            transport: Arc::clone(&self.transport),
            job_tracker: Arc::new(crate::job_scheduler::JobTracker::new()),
        }
    }

    /// Get metrics state for HTTP handlers
    pub fn metrics_state(
        &self,
        query_tracker: Arc<crate::query::QueryTracker>,
        job_tracker: Arc<crate::job_scheduler::JobTracker>,
        backend_health: crate::backend_health::BackendHealthCache,
        shared_backend_configs: crate::backend_health::SharedBackendConfigs,
    ) -> crate::metrics::MetricsState {
        crate::metrics::MetricsState {
            ssp_pool: Arc::clone(&self.ssp_pool),
            query_tracker,
            job_tracker,
            start_time: self.start_time,
            scheduler_id: self.config.scheduler_id.clone(),
            status: Arc::clone(&self.status),
            backend_health,
            shared_backend_configs,
            ingest: self.ingest_state(),
            replica: Arc::clone(&self.replica),
            surrealdb_version: Arc::clone(&self.surrealdb_version),
            heartbeat: Arc::clone(&self.heartbeat),
            heartbeat_config: self.heartbeat_config.clone(),
            drift: Arc::clone(&self.drift),
            drift_config: self.drift_config.clone(),
            changefeed: Arc::clone(&self.changefeed),
            backend_registry: self.backend_registry_slot.get().cloned(),
        }
    }

    /// The re-clone bound to this scheduler's replica, as the drift check and
    /// the changefeed gap handler use it.
    fn recloner(&self) -> Arc<SchedulerRecloner> {
        Arc::new(SchedulerRecloner {
            config: self.config.clone(),
            replica: Arc::clone(&self.replica),
            seq_counter: Arc::clone(&self.seq_counter),
            reclone_lock: Arc::clone(&self.reclone_lock),
            ssp_pool: Arc::clone(&self.ssp_pool),
            changefeed: Arc::clone(&self.changefeed),
        })
    }

    /// The drift hook the snapshot updater and the startup pass run: upstream
    /// counts through `db`, remediation through the same re-clone the admin
    /// endpoint and the breakers use.
    fn drift_hook(&self, db: Arc<maintenance::db::ReconnectingDb>) -> Arc<crate::drift::DriftHook> {
        Arc::new(crate::drift::DriftHook {
            cfg: self.drift_config.clone(),
            upstream: Arc::new(crate::drift::SurrealUpstream { db: Arc::clone(&db) }),
            state: Arc::clone(&self.drift),
            repair: Arc::new(SchedulerRepairer {
                db,
                stall: self.drift_config.repair_timeout,
                replica: Arc::clone(&self.replica),
                feed: crate::drift::IngestRepairFeed {
                    ingest: self.ingest_state(),
                    changefeed: Arc::clone(&self.changefeed),
                    changefeed_notify: Arc::clone(&self.changefeed_notify),
                },
            }),
            reclone: self.recloner(),
            schema: Some(Arc::clone(&self.schema)),
            running: Default::default(),
        })
    }

    /// Start the changefeed tail: resume from the highest versionstamp the
    /// replica or the WAL knows (both persisted), else from just before now.
    ///
    /// The tail gets a session of its own. The SDK's HTTP engine serialises a
    /// session behind a per-session lock, and a `SHOW CHANGES` that SurrealDB
    /// does not answer (seen on 3.1.5) would otherwise park the heartbeat
    /// write, the feature-flag sweep and the drift count behind it until the
    /// poll deadline replaces the handle. On its own session, an abandoned
    /// poll costs the tail one reconnect and nobody else anything.
    async fn spawn_changefeed_tail(&self) {
        let db = match maintenance::db::ReconnectingDb::connect(&self.config.db).await {
            Ok(db) => db,
            Err(e) => {
                error!(error = %e, "Changefeed transport configured but the tail's database session could not be opened; tail NOT started");
                return;
            }
        };
        maintenance::db::spawn_periodic_resignin(Arc::clone(&db), maintenance::db::RESIGNIN_INTERVAL_SECS);
        self.track_db_handle(&db);
        let Some(query_state) = self.query_state_slot.get().cloned() else {
            error!("Changefeed transport configured but no query state attached; view teardown would be lost, tail NOT started");
            return;
        };
        let persisted = self.replica.read().await.changefeed_vs();
        let wal_vs = match self.wal.read().await.max_versionstamp() {
            Ok(vs) => vs,
            Err(e) => {
                warn!(error = %e, "Could not read the WAL's changefeed stamps; resuming from the replica's cursor");
                0
            }
        };
        let resume = persisted.max(wal_vs);
        if resume > 0 {
            // `SINCE` is inclusive; everything at `resume` is already ours.
            self.changefeed.reset_cursor(resume + 1);
        }
        info!(
            persisted_ms = maintenance::changefeed::stamp_ms(persisted),
            wal_ms = maintenance::changefeed::stamp_ms(wal_vs),
            retention = %self.config.changefeed.retention,
            doorbell = self.config.changefeed.doorbell,
            "Ingest transport: changefeed"
        );
        crate::changefeed::spawn(
            db,
            self.config.db.clone(),
            self.ingest_state(),
            query_state,
            self.recloner(),
            &self.config.changefeed,
            Arc::clone(&self.changefeed),
            Arc::clone(&self.changefeed_notify),
        );
    }

    /// Get proxy state for HTTP handlers
    pub fn proxy_state(&self) -> crate::proxy::ProxyState {
        crate::proxy::ProxyState {
            replica: Arc::clone(&self.replica),
            status: Arc::clone(&self.status),
        }
    }

    /// Host hooks for the shared backup/restore workers.
    pub fn maintenance_host(&self) -> Arc<crate::maintenance_host::SchedulerHost> {
        Arc::new(crate::maintenance_host::SchedulerHost {
            ingest: self.ingest_state(),
        })
    }

    /// The SSP fan-out queue (a promotion waits for it to settle).
    pub fn fanout(&self) -> Arc<crate::ingest::Fanout> {
        Arc::clone(&self.fanout)
    }

    /// Get config
    pub fn config(&self) -> &SchedulerConfig {
        &self.config
    }

    /// Graceful shutdown
    pub async fn shutdown(&self) -> Result<()> {
        info!("Scheduler shutting down gracefully...");

        // Log replica state
        {
            let replica = self.replica.read().await;
            let count = replica.record_count().await.unwrap_or(0);
            info!("Replica has {} records, snapshot_seq={}", count, replica.snapshot_seq());
        }

        info!("Scheduler shutdown complete");
        Ok(())
    }

    /// Start the scheduler service and run until SIGINT.
    pub async fn start(&self) -> Result<()> {
        self.boot(BootMode::Normal).await?;
        tokio::signal::ctrl_c().await?;
        Ok(())
    }

    /// Bring the scheduler to `Ready` and start its background work, then
    /// return.
    pub async fn boot(&self, mode: BootMode) -> Result<()> {
        let parts = self.boot_prepare(mode).await?;
        self.boot_finish(parts).await
    }

    /// Everything [`Self::boot`] does before `Ready`: connect upstream, clone
    /// or reuse the replica, reconcile the schema, the startup drift gate.
    /// None of it acts on the SSPs or runs background work, so a successor
    /// runs it while its predecessor still serves (see `crate::handover`).
    pub async fn boot_prepare(&self, mode: BootMode) -> Result<BootParts> {
        info!(mode = ?mode, "Starting Scheduler service...");

        // Step 1: Connect to remote SurrealDB
        info!(
            url = %self.config.db.url,
            namespace = %self.config.db.namespace,
            database = %self.config.db.database,
            user = %self.config.db.username,
            "Bootstrap target: ns={} db={} url={}",
            self.config.db.namespace,
            self.config.db.database,
            self.config.db.url,
        );
        // HTTP engine (raw: signin only) — the NS/DB self-heal below must run
        // before selecting them on the connection.
        let db = maintenance::db::connect_http_raw(&self.config.db).await?;

        // Self-heal NS/DB so the scheduler can bootstrap against a brand-new
        // SurrealDB instance — Phase 4a (CLI) usually defines these, but the
        // scheduler may be started against an upstream that hasn't run it yet.
        // Idempotent on populated DBs. Backtick-quote identifiers since the
        // configured names can contain hyphens.
        let ns = &self.config.db.namespace;
        let db_name = &self.config.db.database;
        db.query(format!("DEFINE NAMESPACE IF NOT EXISTS `{}`", ns))
            .await
            .with_context(|| format!("DEFINE NAMESPACE `{}` send failed", ns))?
            .check()
            .with_context(|| format!("DEFINE NAMESPACE `{}` returned an error", ns))?;

        db.use_ns(ns).await?;

        db.query(format!("DEFINE DATABASE IF NOT EXISTS `{}`", db_name))
            .await
            .with_context(|| format!("DEFINE DATABASE `{}` send failed", db_name))?
            .check()
            .with_context(|| format!("DEFINE DATABASE `{}` returned an error", db_name))?;

        db.use_db(db_name).await?;

        info!("Connected to SurrealDB");

        // Query the upstream SurrealDB server version once; surfaced via `/info`
        // (mirrors apps/ssp/src/lib.rs).
        match db.version().await {
            Ok(v) => *self.surrealdb_version.write().await = v.to_string(),
            Err(e) => info!(error = %e, "Could not read SurrealDB server version"),
        }

        // Step 2: Clear stale registered views from the remote DB (default).
        // Views are tied to live SSPs/clients, so leftover `_00_query` rows
        // from a prior scheduler run point at SSPs that no longer exist. Wiping
        // them before cloning starts the replica with a clean view registry;
        // clients notice their row is gone and re-register against the fresh
        // scheduler. Note the cost: the `_00_dbsp_cleanup` event on each row
        // reaches `/view/unregister` on THIS scheduler, whose tracker is empty
        // after a restart, so the edges are orphaned rather than deleted (the
        // SSP's next full publish of the same id replaces them).
        //
        // `clear_views_on_start = false` keeps the rows: the replica clones
        // them, the SSPs re-register them at bootstrap, and clients keep their
        // views across the restart with no re-registration at all. Rows nobody
        // heartbeats any more are retired by the SSP's TTL sweep once it is
        // ready, edges included. Single-SSP tenants only for now, see the
        // config field doc.
        if mode == BootMode::Handover {
            // The predecessor handed its SSP pool and view assignments over
            // with the replica: every `_00_query` row is live.
            info!("Taking over from a predecessor; keeping registered views");
        } else if self.config.clear_views_on_start {
            info!("Clearing registered view data from remote SurrealDB...");
            trace!(ns = %self.config.db.namespace, db = %self.config.db.database, "remote query: DELETE _00_query");
            match db.query("DELETE _00_query").await {
                Ok(_) => {}
                Err(e) if crate::replica::is_missing_error(&e) => {
                    debug!("_00_query missing on remote — nothing to clear");
                }
                Err(e) => return Err(anyhow::Error::from(e)
                    .context("Failed to clear _00_query on remote")),
            }
        } else {
            info!("Keeping registered views across the restart (SPKY_CLEAR_VIEWS_ON_START=false); the SSP TTL sweep retires expired ones");
        }

        // Step 3: Clone remote DB into local snapshot replica — only when
        // there's nothing already persisted. A non-zero `snapshot_seq` means
        // `Replica::new` restored a real snapshot (with hashes + known tables)
        // from `_00_metadata:snapshot`, and re-cloning would wipe that state
        // and reset `snapshot_seq` to whatever the in-memory counter says.
        // `spky dev --clean` deletes `.sp00ky/scheduler_data`, which is what
        // forces `snapshot_seq == 0` and triggers a fresh clone here.
        let needs_bootstrap = {
            let replica = self.replica.read().await;
            replica.snapshot_seq() == 0
        };

        if needs_bootstrap {
            info!(
                timeout_secs = self.config.clone_timeout_secs,
                "No persisted snapshot found — cloning remote database...",
            );
            let mut replica = self.replica.write().await;

            // The replica may still hold orphan records from a prior startup
            // that ingested some tables and then crashed before persisting
            // `_00_metadata:snapshot`. Without a wipe, `ingest_all` re-issues
            // `CREATE` on those rows and fails with "record already exists",
            // so reset before re-cloning. Safe because `needs_bootstrap` is
            // gated on `snapshot_seq == 0` — no committed snapshot to lose.
            replica.reset().await.context("Failed to reset replica before bootstrap")?;
            // Where the changefeed tail resumes: just before this clone's cut.
            let clone_cursor = maintenance::changefeed::fresh_cursor(maintenance::changefeed::now_ms());

            trace!(
                ns = %self.config.db.namespace,
                db = %self.config.db.database,
                "starting replica.ingest_all from remote"
            );
            // Bounded, because a clone that hangs is not a slow clone: it is a
            // scheduler that answers 503 to every SSP registration for as long
            // as the process lives, with nothing to restart it and no error to
            // report. That is exactly how whitepawn lost 57h of sync on
            // 2026-08-22 — the embedded RocksDB stalled its writes mid-clone
            // and every thread parked at 0% CPU, forever.
            //
            // A timeout here fails `start()`, which exits the process, which
            // the container restart policy turns into another attempt. A
            // crash-loop is a bad state; it is a strictly better bad state
            // than a silent one.
            match tokio::time::timeout(
                Duration::from_secs(self.config.clone_timeout_secs),
                async {
                    replica.ingest_all(&db).await?;
                    replica.set_changefeed_vs(clone_cursor);
                    // Pass `None` for touched_tables so set_snapshot_state
                    // hashes every table we just ingested — that hash is the
                    // integrity baseline an SSP gets handed at /ssp/register.
                    let current_seq = self.seq_counter.load(Ordering::SeqCst);
                    replica.set_snapshot_state(current_seq, None).await?;
                    anyhow::Ok(())
                },
            )
            .await
            {
                Ok(res) => res?,
                Err(_) => {
                    error!(
                        timeout_secs = self.config.clone_timeout_secs,
                        "Snapshot clone did not finish in time — exiting so the \
                         container restarts instead of serving 503 forever. If this \
                         repeats, the replica's RocksDB is stalling: raise the \
                         scheduler's memory cap (it sizes the write-buffer budget) \
                         or raise SPKY_CLONE_TIMEOUT_SECS for a genuinely slow clone.",
                    );
                    anyhow::bail!(
                        "snapshot clone exceeded {}s",
                        self.config.clone_timeout_secs
                    );
                }
            }

            let hashes = replica.snapshot_hashes();
            info!(
                tables = hashes.len(),
                "Snapshot integrity hashes computed: {:?}",
                hashes
                    .iter()
                    .map(|(t, h)| (t.as_str(), &h[..h.len().min(11)]))
                    .collect::<Vec<_>>(),
            );
            info!("Snapshot clone complete");
        } else {
            let replica = self.replica.read().await;
            info!(
                snapshot_seq = replica.snapshot_seq(),
                tables = replica.snapshot_hashes().len(),
                known_tables = replica.known_tables().len(),
                "Reusing persisted snapshot — skipping bootstrap clone"
            );
        }

        // No boot-time rehash from content. It used to page every table out
        // of RocksDB on every start (two to four minutes on whitepawn, during
        // which no SSP could register and every upstream write was refused).
        // The two ways persisted hashes go stale are covered without it:
        // - a crash between applying and committing: the WAL backlog's tables
        //   were marked dirty in `new()` and are rehashed at the first drain;
        // - content changed underneath (bad backup, manual edit): the first
        //   SSP to bootstrap disputes the table and `handle_bootstrap_verify`
        //   rehashes exactly the disputed tables from content.
        // `startup_integrity_check` stays available for an explicit full check.
        {
            let replica = self.replica.read().await;
            let dirty = replica.dirty_tables().len();
            info!(
                tables = replica.snapshot_hashes().len(),
                dirty,
                "Persisted table hashes reused; stale ones are repaired at the first drain or on dispute"
            );
        }

        // Bootstrap is done with the raw handle; hand it to the long-lived
        // consumers wrapped so a SurrealDB restart (which drops the server-side
        // session this handle is pinned to) is recoverable without restarting
        // the scheduler.
        //
        // One `ReconnectingDb` shared by every consumer, deliberately: each
        // `Surreal::clone()` attaches its OWN server-side session, so the
        // previous `db.clone()` per consumer meant several independent sessions
        // to lose and several to re-establish.
        let shared_db = maintenance::db::ReconnectingDb::new(db, self.config.db.clone());
        self.track_db_handle(&shared_db);
        // Store a list pushed before this point, or restore the one the last
        // deploy pushed (the control plane does not push it after a restart).
        if let Some(registry) = self.backend_registry_slot.get() {
            registry.attach_db(Arc::clone(&shared_db));
        }
        // The admin plane (presence and job samplers, dashboard reads) gets
        // its own session: its scans are the slow readers on this process,
        // and a slow read plus the periodic re-signin's write lock is what
        // parks every other request on a shared SDK session. The heartbeat
        // probe, the feature-flag sweep and the drift check keep `shared_db`.
        // Falls back to the shared handle if a second session cannot be
        // opened, which is strictly what ran before.
        let admin_db = match maintenance::db::ReconnectingDb::connect(&self.config.db).await {
            Ok(db) => {
                maintenance::db::spawn_periodic_resignin(Arc::clone(&db), maintenance::db::RESIGNIN_INTERVAL_SECS);
                db
            }
            Err(e) => {
                warn!(error = %e, "Could not open a dedicated admin database session; sharing the main one");
                Arc::clone(&shared_db)
            }
        };
        self.track_db_handle(&admin_db);
        // Publish it for the admin plane, which came up with the HTTP servers
        // (before this point) and answers 503 until this lands.
        *self.db_slot.write().await = Some(admin_db);
        // Move legacy `_00_version` rows to keyed ids in the background, on a
        // session of its own (see `maintenance::version_ledger`). Until it is
        // done the events move each row on its record's first write, and the
        // row scans keep a fallback for the rest.
        maintenance::version_ledger::spawn_migration(self.config.db.clone());
        // Web Push rides the shared handle: its reads are small and keyed.
        // Built before the tail starts so the first changes it reads can push.
        if let Some(engine) = crate::push::start(Arc::clone(&shared_db)) {
            let _ = self.push.set(engine);
        }
        // Bring the replica in line with upstream's schema before anything
        // reads it: tables added or dropped (or turned `@nosync`) while the
        // scheduler was down, and the opaque fields a persisted snapshot does
        // not carry. From here on the snapshot updater's tick keeps it so.
        self.schema.attach(Arc::clone(&shared_db));
        let schema_step = self.schema.boot(&self.replica).await;
        if !schema_step.is_empty() {
            info!(added = ?schema_step.added, reloaded = schema_step.reload, "Schema reconciled at boot");
        }
        self.drift.write().await.new_tables.extend(schema_step.added);
        let drift_hook = self.drift_hook(Arc::clone(&shared_db));

        // The check the integrity check above cannot do: compare the replica
        // against UPSTREAM. A persisted snapshot that missed writes made while
        // nothing was listening (a bulk migration with the stack down) is
        // internally consistent and serves every SSP an empty table. No SSP
        // can register until `Ready`, so a re-clone here costs nobody a
        // bootstrap.
        //
        // Only the gate runs here: the tables the replica holds no row of,
        // the one shape acted on at first sight. Any other mismatch has to
        // repeat across checks before anything is done about it, so the full
        // count never protected a bootstrap, it only delayed every one: 80 s
        // of serial upstream `count()`s on whitepawn (2026-10-09), during
        // which no SSP could register. The snapshot updater runs the full
        // check first thing after `Ready` (see `spawn_snapshot_updater`).
        //
        // The buffer is NOT empty after a restart: it holds the WAL backlog
        // recovered above, which the first tick applies, so the tables in it
        // are excluded here exactly as on a tick, or every job table reads as
        // drift on every restart (whitepawn 2026-09-16 00:41).
        //
        // Not even the gate on a handover: the replica was serving a second
        // ago, and every request the handover holds would wait for it.
        if mode == BootMode::Handover {
            info!("Taking over a live replica; the startup drift gate is left to the periodic check");
        } else {
            let drift_started = std::time::Instant::now();
            match crate::drift::run_startup_gate(&drift_hook, &self.replica, &BufferBusy(Arc::clone(&self.event_buffer))).await {
                crate::drift::Action::Clean => info!(
                    elapsed_ms = drift_started.elapsed().as_millis() as u64,
                    "Startup drift gate passed"
                ),
                other => warn!(
                    action = ?other,
                    elapsed_ms = drift_started.elapsed().as_millis() as u64,
                    "Startup drift gate acted"
                ),
            }
        }

        Ok(BootParts { shared_db, drift_hook })
    }

    /// The rest of [`Self::boot`]: `Ready`, and every background loop.
    pub async fn boot_finish(&self, parts: BootParts) -> Result<()> {
        let BootParts { shared_db, drift_hook } = parts;
        // Transition to Ready
        *self.status.write().await = SchedulerStatus::Ready;
        info!(
            boot_ms = self.start_time.elapsed().as_millis() as u64,
            "Scheduler is ready and running"
        );

        // Cut the id ranges warm SSPs repair against, for tables that have
        // none (a replica from before ranges, or one a build gave up on).
        spawn_range_builder(Arc::clone(&self.replica), Arc::clone(&self.status));

        // Step 3: Spawn periodic snapshot update task (which also runs the
        // periodic drift check after each drain).
        self.spawn_snapshot_updater(Some(drift_hook));

        // The changefeed tail, when that is how changes arrive. The heartbeat
        // probe pokes it after its own write (the probe row carries no
        // `_00_version`, so the doorbell does not ring for it).
        let changefeed_poke = if self.config.ingest_transport == crate::config::IngestTransport::Changefeed {
            self.spawn_changefeed_tail().await;
            Some(Arc::clone(&self.changefeed_notify))
        } else {
            info!("Ingest transport: http (DB events post to /ingest)");
            None
        };

        // Keep the handle's HTTP auth token fresh, and replace the handle
        // outright if its session dies.
        maintenance::db::spawn_periodic_resignin(
            Arc::clone(&shared_db),
            maintenance::db::RESIGNIN_INTERVAL_SECS,
        );

        // Spawn the feature-flag materialization sweep. The `spky flag` CLI
        // materializes existing users inline on every write; this periodic
        // pass fills in users who signed up since (and self-heals after an
        // interrupted CLI run).
        crate::feature_flags::spawn(
            Arc::clone(&shared_db),
            self.config.feature_flag_sweep_interval_secs,
        );

        // E2E heartbeat probe: writes _00_heartbeat:probe upstream, watches
        // it round-trip through /ingest → broadcast → every ready SSP.
        crate::heartbeat::spawn(
            shared_db,
            Arc::clone(&self.ssp_pool),
            Arc::clone(&self.transport),
            Arc::clone(&self.heartbeat),
            self.heartbeat_config.clone(),
            changefeed_poke,
        );

        Ok(())
    }

    /// Blue side of a one-step handover (`POST /handover/prepare`, see
    /// `crate::handover`): [`Self::release_replica`], wait until the engine
    /// has let go of the directory, then [`Self::commit_handover`]. A
    /// successor that speaks the two-step protocol calls those itself and
    /// opens the replica in between, while this process still serves.
    pub async fn hand_over(
        &self,
        successor: &str,
        successor_ports: crate::handover::RelayPorts,
        query_tracker: &crate::query::QueryTracker,
        backup_restore_lock: &tokio::sync::Mutex<()>,
    ) -> std::result::Result<crate::handover::HandoverState, crate::handover::Refusal> {
        let close_started = std::time::Instant::now();
        self.release_replica(successor, backup_restore_lock).await?;
        // `close` drops the engine's last handle; the engine lets go of the
        // directory lock when its own shutdown is done. Wait for that here,
        // still serving, by opening the directory ourselves: it only opens
        // once the old engine is gone.
        let released = loop {
            match Replica::new(self.config.replica_db_path.clone()).await {
                Ok(probe) => {
                    drop(probe);
                    break true;
                }
                Err(e) if crate::handover::is_lock_error(&e) && close_started.elapsed() < Duration::from_secs(60) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => {
                    warn!(error = %e, "Could not confirm the replica was released; the successor waits for its lock");
                    break false;
                }
            }
        };
        info!(released, close_ms = close_started.elapsed().as_millis() as u64, "Replica released while still serving");
        self.commit_handover(successor, successor_ports, query_tracker).await
    }

    /// Handover step one, still serving: release the replica.
    ///
    /// Closing a large RocksDB flushes its memtables and waits out
    /// compactions, seconds on whitepawn (7.9 s on 2026-10-09, all of it
    /// spent holding every request when the close sat inside the hold).
    /// Nothing on the steady-state path touches the replica: ingest goes to
    /// the WAL and the fan-out, view registrations and heartbeats to the
    /// pool. So it is released with traffic flowing; only drains, re-clones,
    /// drift work and range builds use it, and the drain lock and stopping
    /// those writers keep them off. The changefeed tail and lagging
    /// redelivery run on: they only take events in and pass them on.
    ///
    /// Refuses (retryably) while something that must not be cut short is
    /// running: an SSP bootstrap, a snapshot drain, an SSP promotion, a
    /// backup or restore. Past that there is no way back: if no commit
    /// follows within [`crate::handover::COMMIT_DEADLINE`], the process exits
    /// so its supervisor (or the control plane) brings a whole one back.
    pub async fn release_replica(
        &self,
        successor: &str,
        backup_restore_lock: &tokio::sync::Mutex<()>,
    ) -> std::result::Result<(), crate::handover::Refusal> {
        use crate::handover::{gate, Refusal};
        let gate = gate();
        if gate.role() == "retired" {
            return Err(Refusal::Gone(format!("already handed over to {:?}", gate.status().peer)));
        }
        if self.released.load(Ordering::SeqCst) {
            return Ok(()); // a retried release
        }

        // Wait, briefly, for work that must finish where it started.
        let busy_deadline = std::time::Instant::now() + Duration::from_secs(20);
        let backup_guard = loop {
            let reason = {
                let status = *self.status.read().await;
                if status != SchedulerStatus::Ready {
                    Some(format!("scheduler is {status:?}"))
                } else if self.ssp_pool.read().await.has_active_bootstrap() {
                    Some("an SSP is bootstrapping".to_string())
                } else if crate::ssp_handover::shared().in_progress() {
                    Some("an SSP promotion is running".to_string())
                } else {
                    None
                }
            };
            match (reason, backup_restore_lock.try_lock()) {
                (None, Ok(guard)) => break guard,
                (reason, _) => {
                    let reason = reason.unwrap_or_else(|| "a backup or restore is running".to_string());
                    if std::time::Instant::now() >= busy_deadline {
                        return Err(Refusal::Busy(reason));
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        };
        let drain = match tokio::time::timeout(Duration::from_secs(30), self.drain_lock.lock()).await {
            Ok(guard) => guard,
            Err(_) => return Err(Refusal::Busy("a snapshot drain did not finish".to_string())),
        };

        // The point of no return.
        info!(successor, "Releasing the replica to a successor scheduler");
        gate.set_status("active", "releasing");
        self.released.store(true, Ordering::SeqCst);
        let stopped = crate::handover::abort_singletons_except(&["changefeed-tail", "lagging-redelivery"]);
        match tokio::time::timeout(Duration::from_secs(30), self.replica.write()).await {
            Ok(mut replica) => replica.close(),
            Err(_) => error!("Replica stayed busy for 30 s; the successor waits for its lock"),
        }
        // This process never drains or backs up again.
        std::mem::forget(drain);
        std::mem::forget(backup_guard);
        gate.set_status("active", "released");
        info!(stopped_tasks = stopped, "Replica released; serving on until the successor commits");

        // A successor that never commits must not leave a scheduler serving
        // without its replica and background work: exit, and let a whole one
        // come back.
        let committed = Arc::clone(&self.committed);
        tokio::spawn(async move {
            tokio::time::sleep(crate::handover::COMMIT_DEADLINE).await;
            if !committed.load(Ordering::SeqCst) {
                error!(
                    deadline_secs = crate::handover::COMMIT_DEADLINE.as_secs(),
                    "Released the replica but no successor committed; exiting"
                );
                std::process::exit(75);
            }
        });
        Ok(())
    }

    /// Handover step two, the hold: what is left is in memory and takes
    /// milliseconds. Holds traffic, lets in-flight requests finish, takes the
    /// ingest gate (no event half taken), stops the rest of the background
    /// work, exports the SSP pool and view assignments, and relays every
    /// request to `successor` from then on.
    pub async fn commit_handover(
        &self,
        successor: &str,
        successor_ports: crate::handover::RelayPorts,
        query_tracker: &crate::query::QueryTracker,
    ) -> std::result::Result<crate::handover::HandoverState, crate::handover::Refusal> {
        use crate::handover::{gate, Mode, Refusal};
        let gate = gate();
        if gate.role() == "retired" {
            return Err(Refusal::Gone(format!("already handed over to {:?}", gate.status().peer)));
        }
        if !self.released.load(Ordering::SeqCst) {
            return Err(Refusal::Busy("the replica was not released yet".to_string()));
        }
        let started = std::time::Instant::now();
        gate.set_status("active", "committing");
        gate.set_mode(Mode::Hold);
        if !gate.wait_idle(Duration::from_secs(10)).await {
            warn!(inflight = gate.inflight(), "Requests still in flight after 10 s; handing over anyway");
        }
        let ingest = crate::handover::ingest_gate().write().await;
        let stopped = crate::handover::abort_singletons();
        if tokio::time::timeout(Duration::from_secs(30), self.fanout.idle()).await.is_err() {
            warn!("Fan-out did not settle in 30 s; SSPs may need to catch up from the successor");
        }
        let state = crate::handover::HandoverState {
            format: crate::handover::STATE_FORMAT,
            from_version: env!("CARGO_PKG_VERSION").to_string(),
            ssps: self.ssp_pool.read().await.export(),
            queries: query_tracker.export().await,
        };
        // This process never takes an event again.
        std::mem::forget(ingest);
        self.committed.store(true, Ordering::SeqCst);

        gate.set_peer(Some(successor.to_string()));
        gate.set_relay_ports(successor_ports);
        // Retired before relaying: a relayed request arriving now must see
        // a retired process (which relays it on), not an active one (which
        // would hold it).
        gate.set_status("retired", "forwarding");
        gate.set_mode(Mode::Forward(successor.to_string()));
        info!(
            successor,
            stopped_tasks = stopped,
            ssps = state.ssps.len(),
            queries = state.queries.len(),
            hold_ms = started.elapsed().as_millis() as u64,
            "Handed over; relaying every request to the successor"
        );
        Ok(state)
    }

    /// Green side, after a two-step handover's commit: take in the events the
    /// predecessor wrote to the shared WAL after this process opened it, so
    /// the event buffer and the sequence counter carry on exactly where the
    /// predecessor stopped. Returns how many it took in.
    pub async fn catch_up_wal(&self) -> Result<usize> {
        let events = self.wal.read().await.recover()?;
        let have = self.seq_counter.load(Ordering::SeqCst);
        let snapshot_seq = self.snapshot_seq_cell.load(Ordering::SeqCst);
        let mut buffer = self.event_buffer.write().await;
        let mut taken = 0;
        let mut max_seq = have;
        for event in events.into_iter().filter(|e| e.seq > have) {
            max_seq = max_seq.max(event.seq);
            if event.seq > snapshot_seq {
                buffer.push_back(event);
                taken += 1;
            }
        }
        drop(buffer);
        self.seq_counter.fetch_max(max_seq, Ordering::SeqCst);
        if taken > 0 {
            info!(taken, seq = max_seq, "Took in the WAL tail the predecessor wrote while we prepared");
        }
        Ok(taken)
    }

    /// Green side: take over the state a predecessor handed over with its
    /// replica. Call after `new()`, before `boot(BootMode::Handover)`.
    pub async fn import_handover(
        &self,
        state: crate::handover::HandoverState,
        query_tracker: &crate::query::QueryTracker,
    ) {
        if state.format != crate::handover::STATE_FORMAT {
            warn!(
                format = state.format,
                expected = crate::handover::STATE_FORMAT,
                "Predecessor's handover state has an unknown format; SSPs re-register in place instead"
            );
            return;
        }
        let lagging: Vec<String> = state
            .ssps
            .iter()
            .filter(|s| s.state == crate::router::SspState::Lagging)
            .map(|s| s.info.id.clone())
            .collect();
        let ssps = state.ssps.len();
        let queries = state.queries.len();
        self.ssp_pool.write().await.import(state.ssps);
        query_tracker.import(state.queries).await;
        for ssp_id in lagging {
            crate::handover::spawn_singleton(
                "lagging-redelivery",
                crate::ingest::redeliver_to_lagging_ssp(self.ingest_state(), ssp_id),
            );
        }
        info!(ssps, queries, from = %state.from_version, "Imported the predecessor's SSP pool and view assignments");
    }

    /// Recompute every table's hash from the current replica state and
    /// compare against the persisted `snapshot_hashes`. On a mismatch the
    /// replica *content* wins — it is what `/proxy` serves to bootstrapping
    /// SSPs — so the persisted hashes are recomputed from it. Without this
    /// repair, every SSP registers against stale hashes, fails its bootstrap
    /// integrity check, and exit(2)s in a loop that survives plain restarts.
    ///
    /// This cannot detect replica-vs-*upstream* divergence; that remains
    /// `POST /admin/resync` (mode `reclone`) / `spky verify --fix` territory.
    /// Public for the integration tests.
    pub async fn startup_integrity_check(&self) -> Result<()> {
        let diffs = {
            let replica = self.replica.read().await;
            let persisted = replica.snapshot_hashes().clone();
            let fresh = replica.compute_table_hashes().await?;

            let diffs = ssp_protocol::snapshot_hash::diff_table_hashes(&persisted, &fresh);
            if diffs.is_empty() {
                info!(tables = persisted.len(), "Startup integrity check passed");
                return Ok(());
            }
            diffs
        };

        for d in &diffs {
            error!(
                table = %d.table,
                persisted = %d.a,
                actual = %d.b,
                "Startup integrity mismatch"
            );
        }

        // Re-acquire as write and rehash everything from content. Runs before
        // the status flips to Ready and before any SSP can register, so there
        // is no concurrent reader to invalidate.
        {
            let mut replica = self.replica.write().await;
            let seq = replica.snapshot_seq();
            replica
                .set_snapshot_state(seq, None)
                .await
                .context("startup integrity repair: rehash failed")?;
        }
        warn!(
            repaired = diffs.len(),
            "Persisted snapshot hashes disagreed with replica content — rehashed from content"
        );
        Ok(())
    }

    /// Spawn a background task that periodically applies buffered events to the snapshot
    fn spawn_snapshot_updater(&self, drift: Option<Arc<crate::drift::DriftHook>>) {
        let interval_secs = self.config.snapshot_update_interval_secs;
        // Strictly larger than the bootstrap poll task's own timeout, so a
        // parked SSP is only evicted once its poll task is guaranteed dead.
        let stale_bootstrap_max_age =
            std::time::Duration::from_secs(self.config.bootstrap_timeout_secs + 60);
        let status = Arc::clone(&self.status);
        let event_buffer = Arc::clone(&self.event_buffer);
        let replica = Arc::clone(&self.replica);
        let ssp_pool = Arc::clone(&self.ssp_pool);
        let wal = Arc::clone(&self.wal);
        let drain_lock = Arc::clone(&self.drain_lock);

        crate::handover::spawn_singleton("snapshot-updater", async move {
            let mut interval = tokio::time::interval(
                std::time::Duration::from_secs(interval_secs)
            );
            // Skip the first immediate tick
            interval.tick().await;

            // The full startup drift check, which `start` no longer holds
            // `Ready` for (see the gate there). Here rather than on a tick of
            // its own: a tick skips its check while an SSP bootstraps, which
            // right after a restart is the usual case, and in this task it can
            // never overlap a tick's check.
            if let Some(hook) = drift.as_deref() {
                let started = std::time::Instant::now();
                match crate::drift::run_check(hook, &replica, &BufferBusy(Arc::clone(&event_buffer))).await {
                    crate::drift::Action::Clean => info!(
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "Startup drift check passed"
                    ),
                    other => warn!(
                        action = ?other,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "Startup drift check acted"
                    ),
                }
            }

            loop {
                interval.tick().await;
                // The loop is serial: a tick that never returns takes every
                // later drain with it, and the only symptom is silence — no
                // "Snapshot update complete", `/health` still ready, and
                // `pending_events` climbing for hours (whitepawn, 2026-09-09,
                // a tick parked in the drift check's upstream `count()`).
                // Nothing here can safely abort a tick mid-drain, so say so
                // instead, loudly and repeatedly, naming the elapsed time.
                let started = std::time::Instant::now();
                let tick = snapshot_updater_tick(
                    &status,
                    &event_buffer,
                    &replica,
                    &ssp_pool,
                    &wal,
                    &drain_lock,
                    stale_bootstrap_max_age,
                    drift.as_deref(),
                );
                tokio::pin!(tick);
                loop {
                    tokio::select! {
                        _ = &mut tick => break,
                        _ = tokio::time::sleep(
                            std::time::Duration::from_secs(TICK_OVERDUE_WARN_SECS),
                        ) => warn!(
                            elapsed_secs = started.elapsed().as_secs(),
                            "Snapshot updater tick has not returned; the replica is not draining"
                        ),
                    }
                }
            }
        });
    }
}

/// How often the range builder looks for a table without id ranges.
const RANGE_BUILD_INTERVAL: Duration = Duration::from_secs(30);

/// How long a table whose range build failed waits before the next attempt.
const RANGE_BUILD_RETRY: Duration = Duration::from_secs(600);

/// Build the id ranges (see `ssp_protocol::range_hash`) of one table that has
/// none, or whose ranges grew lopsided, a window per read guard so the replica
/// keeps draining and serving `/proxy` while it runs. Returns the table and
/// whether its ranges were installed; `None` when no table needs a build.
///
/// A from-content hash cuts ranges on its own (every clone, every dirty
/// table); this is for the tables whose hash is current and was never
/// recomputed, which on a replica from before ranges is all of them.
pub async fn build_ranges_once(
    replica: &Arc<RwLock<Replica>>,
    skip: &BTreeSet<String>,
) -> Option<(String, bool)> {
    use crate::replica::RangeBuildStep;
    let (table, db) = {
        let rep = replica.read().await;
        (rep.next_range_build(skip)?, rep.db_handle())
    };
    let started = std::time::Instant::now();
    // The boundary scan reads the whole table once; it holds no guard, so a
    // drain is not kept waiting behind it. Each window below holds one.
    let mut step = match Replica::range_boundaries_on(&db, &table).await {
        Ok(boundaries) => Ok(replica.read().await.range_build_start(&table, boundaries)),
        Err(e) => Err(e),
    };
    loop {
        match step {
            Ok(RangeBuildStep::More) => {
                tokio::task::yield_now().await;
                step = replica.read().await.range_build_step().await;
            }
            Ok(RangeBuildStep::Done) => break,
            Ok(RangeBuildStep::Unsupported) => {
                info!(table = %table, "Table keys are not plain strings; it gets no range hashes");
                replica.write().await.mark_ranges_unsupported(&table);
                return Some((table, false));
            }
            Ok(RangeBuildStep::Idle) => {
                debug!(table = %table, "Range build abandoned: the table went dirty under it");
                return Some((table, false));
            }
            Err(e) => {
                warn!(table = %table, error = %e, "Range build failed; retrying later");
                replica.read().await.range_build_abandon();
                return Some((table, false));
            }
        }
    }
    let installed = replica.write().await.range_build_finish().await;
    debug!(table = %table, installed, ms = started.elapsed().as_millis() as u64, "Range build finished");
    Some((table, installed))
}

/// Run [`build_ranges_once`] until no table needs ranges, every
/// [`RANGE_BUILD_INTERVAL`], outside clones, restores and SSP bootstraps.
fn spawn_range_builder(replica: Arc<RwLock<Replica>>, status: Arc<RwLock<SchedulerStatus>>) {
    crate::handover::spawn_singleton("range-builder", async move {
        let mut retry_at: std::collections::BTreeMap<String, std::time::Instant> = Default::default();
        loop {
            tokio::time::sleep(RANGE_BUILD_INTERVAL).await;
            let now = std::time::Instant::now();
            retry_at.retain(|_, at| *at > now);
            let mut skip: BTreeSet<String> = retry_at.keys().cloned().collect();
            loop {
                if !matches!(
                    *status.read().await,
                    SchedulerStatus::Ready | SchedulerStatus::SnapshotUpdating
                ) {
                    break;
                }
                let Some((table, installed)) = build_ranges_once(&replica, &skip).await else {
                    break;
                };
                if !installed {
                    retry_at.insert(table.clone(), now + RANGE_BUILD_RETRY);
                }
                skip.insert(table);
            }
        }
    });
}

/// The drift module's remediation, bound to this scheduler's replica: the same
/// re-clone the admin endpoint and the bootstrap/catch-up breakers run, plus
/// flagging every SSP so it re-bootstraps on its next heartbeat.
struct SchedulerRecloner {
    config: SchedulerConfig,
    replica: Arc<RwLock<Replica>>,
    seq_counter: Arc<AtomicU64>,
    reclone_lock: Arc<tokio::sync::Mutex<()>>,
    ssp_pool: Arc<RwLock<SspPool>>,
    changefeed: Arc<maintenance::changefeed::TailerStats>,
}

#[async_trait::async_trait]
impl crate::drift::Recloner for SchedulerRecloner {
    async fn reclone_and_resync(&self) -> Result<bool> {
        let done = crate::ssp_management::reclone_replica_from_upstream(
            &self.config,
            &self.replica,
            &self.seq_counter,
            &self.reclone_lock,
            &self.changefeed,
        )
        .await?;
        if done {
            let marked = self.ssp_pool.write().await.mark_all_for_resync();
            info!(marked, "Drift re-clone: SSPs flagged for re-bootstrap");
        }
        Ok(done)
    }

    fn in_progress(&self) -> bool {
        self.reclone_lock.try_lock().is_err()
    }
}

/// The drift module's in-place table repair, over the scheduler's upstream
/// handle and its own ingest pipeline.
struct SchedulerRepairer {
    db: Arc<maintenance::db::ReconnectingDb>,
    /// How long a repair may go without finishing a page (`repair_timeout`).
    stall: std::time::Duration,
    replica: Arc<RwLock<Replica>>,
    feed: crate::drift::IngestRepairFeed,
}

#[async_trait::async_trait]
impl crate::drift::TableRepairer for SchedulerRepairer {
    async fn repair(&self, table: &str, max_rows: Option<usize>) -> Result<crate::drift::RepairOutcome> {
        let handle = self.db.handle();
        crate::drift::repair_table(&*handle, &self.replica, &self.feed, table, max_rows, self.stall).await
    }

    fn note_stalled(&self) {
        self.db.force_reconnect();
    }
}

/// One iteration of the periodic snapshot updater. Extracted from the spawn
/// loop so the eviction/self-recovery/drain sequence is unit-testable.
///
/// Self-recovery: `SnapshotFrozen` is only ever cleared by a *successful*
/// bootstrap poll (or its error handler). If neither ran — the scheduler
/// restarted mid-bootstrap, or a prior updater iteration panicked and left
/// `SnapshotUpdating` pinned — nothing else would ever set `Ready` again and
/// the drain (and with it WAL truncation and `pending_events`) would stall
/// forever. Since step 1 has already established there is no active
/// bootstrap, latched `SnapshotFrozen`/`SnapshotUpdating` here is provably
/// orphaned and safe to recover from.
/// A drain that takes longer than this is worth a warning line of its own.
const DRAIN_SLOW_WARN_SECS: u64 = 60;

/// How often a caller still waiting for `drain_lock` says so.
const DRAIN_LOCK_WAIT_WARN_SECS: u64 = 30;

/// A hold of `drain_lock` this long is logged when it ends: long enough that
/// an SSP registration queued behind it has visibly stalled.
const DRAIN_LOCK_HOLD_WARN_SECS: u64 = 10;

/// How often a snapshot updater tick that has not returned says so.
const TICK_OVERDUE_WARN_SECS: u64 = 60;

/// Who holds each `drain_lock` right now, and since when, keyed by the mutex's
/// address. A waiter's warning names the holder from here while the stall is
/// still going on; a holder that never lets go never logs its own hold.
static DRAIN_LOCK_HOLDERS: std::sync::Mutex<
    std::collections::BTreeMap<usize, (&'static str, std::time::Instant)>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

fn drain_lock_key(drain_lock: &tokio::sync::Mutex<()>) -> usize {
    drain_lock as *const tokio::sync::Mutex<()> as usize
}

/// The current holder of `drain_lock` and how long it has held it, if it was
/// taken through [`acquire_drain_lock`].
pub fn drain_lock_holder(drain_lock: &tokio::sync::Mutex<()>) -> Option<(&'static str, Duration)> {
    let holders = DRAIN_LOCK_HOLDERS.lock().unwrap_or_else(|e| e.into_inner());
    holders
        .get(&drain_lock_key(drain_lock))
        .map(|(who, since)| (*who, since.elapsed()))
}

/// `drain_lock`, held by `who`. Logs the hold when it ends if it ran long.
pub struct DrainLockGuard<'a> {
    guard: tokio::sync::MutexGuard<'a, ()>,
    who: &'static str,
    since: std::time::Instant,
}

impl Drop for DrainLockGuard<'_> {
    fn drop(&mut self) {
        DRAIN_LOCK_HOLDERS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&drain_lock_key(tokio::sync::MutexGuard::mutex(&self.guard)));
        let held_secs = self.since.elapsed().as_secs();
        if held_secs >= DRAIN_LOCK_HOLD_WARN_SECS {
            warn!(who = self.who, held_secs, "drain_lock released after a long hold");
        }
    }
}

/// Take `drain_lock`, and say so in the log while the wait drags on.
///
/// Every holder of this lock is bounded in principle (a drain, a registration
/// critical section, a rehash), but a holder that hangs — a stuck replica
/// write, an SSP that never answers its bootstrap poll — turns every other
/// caller into a silent wait, and the only visible symptom is a replica that
/// stops advancing. The wait warning names the waiter and the holder, and the
/// returned guard reports a long hold when it is released.
pub async fn acquire_drain_lock<'a>(
    drain_lock: &'a Arc<tokio::sync::Mutex<()>>,
    who: &'static str,
) -> DrainLockGuard<'a> {
    let started = std::time::Instant::now();
    // One `lock()` future for the whole wait. tokio's mutex queues waiters in
    // order; wrapping each attempt in a timeout dropped the waiter from that
    // queue every 30 s, and on whitepawn (2026-10-09) the first retry of an
    // SSP registration was overtaken by the two retries after it.
    let lock = drain_lock.lock();
    tokio::pin!(lock);
    let period = Duration::from_secs(DRAIN_LOCK_WAIT_WARN_SECS);
    let mut warn_every = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    let guard = loop {
        tokio::select! {
            guard = &mut lock => break guard,
            _ = warn_every.tick() => {
                let (holder, held_secs) = drain_lock_holder(drain_lock)
                    .map_or(("unknown", 0), |(h, d)| (h, d.as_secs()));
                warn!(
                    who,
                    waited_secs = started.elapsed().as_secs(),
                    holder,
                    held_secs,
                    "still waiting for drain_lock; another holder has not released it"
                );
            }
        }
    };
    let waited = started.elapsed().as_secs();
    if waited >= DRAIN_LOCK_WAIT_WARN_SECS {
        warn!(who, waited_secs = waited, "drain_lock acquired after a long wait");
    }
    let since = std::time::Instant::now();
    DRAIN_LOCK_HOLDERS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(drain_lock_key(drain_lock), (who, since));
    DrainLockGuard { guard, who, since }
}

pub async fn snapshot_updater_tick(
    status: &Arc<RwLock<SchedulerStatus>>,
    event_buffer: &Arc<RwLock<VecDeque<BufferedEvent>>>,
    replica: &Arc<RwLock<Replica>>,
    ssp_pool: &Arc<RwLock<SspPool>>,
    wal: &Arc<RwLock<EventWal>>,
    drain_lock: &Arc<tokio::sync::Mutex<()>>,
    stale_bootstrap_max_age: std::time::Duration,
    drift: Option<&crate::drift::DriftHook>,
) {
    // Step 1: evict SSPs parked in Bootstrapping/Replaying past the bound —
    // their poll task is dead, and they would otherwise hold
    // `has_active_bootstrap()` (and with it the snapshot freeze) forever.
    {
        let mut pool = ssp_pool.write().await;
        for id in pool.stale_active_bootstraps(stale_bootstrap_max_age) {
            warn!(
                ssp_id = %id,
                max_age_secs = stale_bootstrap_max_age.as_secs(),
                "Evicting SSP stuck in bootstrap/replay state"
            );
            pool.remove(&id);
        }
    }

    // Upstream's schema, read before the lock: it is network, and on a moved
    // fingerprint one `INFO FOR TABLE` per table. Applied after the drain.
    let schema_read = match drift.and_then(|h| h.schema.as_ref()) {
        Some(watch) => watch.read().await,
        None => None,
    };

    // Everything below runs under `drain_lock`. Registration freezes the
    // status AND inserts the SSP into the pool inside the same lock, so a
    // lock-holder here sees a consistent world: either the registration
    // completed (active bootstrap visible → skip) or it hasn't started its
    // critical section (safe to drain; it will capture post-drain hashes).
    let _guard = acquire_drain_lock(drain_lock, "snapshot updater").await;

    // Step 2: never drain while an SSP holds bootstrap hashes.
    if ssp_pool.read().await.has_active_bootstrap() {
        info!("Skipping snapshot update: SSPs are bootstrapping");
        return;
    }

    // Step 3: status gate with self-recovery (see doc comment). Safe under
    // the lock: no registration can be mid-critical-section, so a latched
    // SnapshotFrozen/SnapshotUpdating with no active bootstrap is orphaned.
    //
    // Advertise `SnapshotUpdating` only when there is actually something to
    // apply. This used to be unconditional, so every tick flipped the status
    // on an idle cluster — and `/health` reads exactly that status as
    // `stalled` (see `metrics::health_check`), which reported the whole stack
    // "degraded" once per `snapshot_update_interval_secs`, forever, for a tick
    // that had no work to do. The drain below still runs either way: it is a
    // no-op on an empty buffer, and leaving it unconditional means an event
    // that lands between this peek and the drain is applied on this tick
    // rather than waiting out a whole interval.
    let has_backlog = !event_buffer.read().await.is_empty();
    {
        let mut st = status.write().await;
        match *st {
            SchedulerStatus::Ready => {}
            SchedulerStatus::SnapshotFrozen | SchedulerStatus::SnapshotUpdating => {
                warn!(
                    status = ?*st,
                    "Snapshot status latched with no active bootstrap — self-recovering to Ready"
                );
            }
            SchedulerStatus::Cloning | SchedulerStatus::Restoring => {
                info!("Skipping snapshot update: scheduler status is {:?}", *st);
                return;
            }
        }
        *st = if has_backlog {
            SchedulerStatus::SnapshotUpdating
        } else {
            // Also the landing point for the self-recovery branch above.
            SchedulerStatus::Ready
        };
    }

    // Step 4: drain, in a child task so a panic can't kill the updater loop
    // (or leave the status pinned at SnapshotUpdating).
    let drain_started = std::time::Instant::now();
    let res = {
        let (buffer, rep, wal) = (
            Arc::clone(event_buffer),
            Arc::clone(replica),
            Arc::clone(wal),
        );
        tokio::spawn(async move { drain_and_apply(&buffer, &rep, &wal).await }).await
    };
    // The drain runs while `drain_lock` is held, so a drain that never
    // returns silently stalls every later tick (they queue on the lock
    // without logging) and the replica falls behind while `/health` still
    // says ready. Observed 2026-09-06: no "Snapshot update" line for 30 min,
    // pending events climbing past 3900, nothing in the log to say why. The
    // wait for the lock is reported by `acquire_drain_lock`; the drain's own
    // duration is reported here so the two can be told apart.
    let drain_secs = drain_started.elapsed().as_secs();
    if drain_secs >= DRAIN_SLOW_WARN_SECS {
        warn!(drain_secs, "Snapshot drain took unusually long");
    }
    match res {
        Ok(Ok(0)) => {}
        Ok(Ok(event_count)) => info!(event_count, drain_secs, "Snapshot update complete"),
        Ok(Err(e)) => error!(error = %e, "Snapshot update failed"),
        Err(join_err) => {
            error!(error = %join_err, "Snapshot update task panicked — status restored to Ready")
        }
    }

    // Step 5: back to Ready. Still under the lock, so no registration has
    // frozen the status since step 3 — the write can't clobber a freeze.
    {
        let mut st = status.write().await;
        if *st == SchedulerStatus::SnapshotUpdating {
            *st = SchedulerStatus::Ready;
        }
    }

    // Step 5b: follow upstream's table set. Under the lock and after the
    // drain, so a removed table's buffered events are applied before the table
    // is dropped, and never while an SSP bootstraps (checked above): the hashes
    // it was handed must not change underneath it.
    if let (Some(read), Some(hook)) = (schema_read, drift) {
        if let Some(watch) = hook.schema.as_ref() {
            let step = watch.apply(read, replica).await;
            if !step.added.is_empty() {
                hook.state.write().await.new_tables.extend(step.added);
            }
        }
    }

    // Step 6: replica-vs-upstream drift check, skipping the tables that still
    // have events buffered — those legitimately trail upstream by exactly what
    // has not been applied yet, so their counts say nothing.
    //
    // This used to skip the WHOLE check whenever anything at all was still
    // buffered. On a tenant whose scheduler writes its own job rows several
    // times a second the buffer is never empty, so the check only ever ran at
    // startup: whitepawn carried real drift in `player_name`, `contact`,
    // `game` and `user` (opened by an ingest POST lost while the scheduler
    // container was being recreated) that nothing would ever confirm, let
    // alone re-clone. Busy tables are the ones that cannot be judged; every
    // other table can.
    //
    // The busy set is read by the check itself, while it runs (`BufferBusy`),
    // not snapshotted here: the upstream counts take seconds, and a job row
    // deleted upstream in that window left the replica one row ahead — which
    // a pre-check snapshot could not know about. That was seven re-clones and
    // seven SSP restarts in one day on whitepawn (2026-09-15).
    //
    // The lock is released first: a re-clone takes the replica write lock for
    // minutes and must not hold up registrations behind `drain_lock` with it.
    let Some(hook) = drift else { return };
    if !hook.cfg.enabled {
        return;
    }
    drop(_guard);
    crate::drift::run_check(hook, replica, &BufferBusy(Arc::clone(event_buffer))).await;
}

#[cfg(test)]
mod drain_lock_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_waiter_keeps_its_place_across_the_wait_warnings() {
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let held = acquire_drain_lock(&lock, "holder").await;

        let waiter = |who: &'static str| {
            let (lock, order) = (Arc::clone(&lock), Arc::clone(&order));
            tokio::spawn(async move {
                let _guard = acquire_drain_lock(&lock, who).await;
                order.lock().unwrap().push(who);
            })
        };
        let first = waiter("first");
        tokio::time::sleep(Duration::from_secs(10)).await;
        let second = waiter("second");
        // Past the first waiter's 30 s warning, which used to re-queue it
        // behind the second, and short of the second's.
        tokio::time::sleep(Duration::from_secs(25)).await;
        drop(held);
        first.await.unwrap();
        second.await.unwrap();

        assert_eq!(*order.lock().unwrap(), vec!["first", "second"]);
    }

    #[tokio::test]
    async fn the_holder_is_named_while_it_holds_the_lock() {
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        assert!(drain_lock_holder(&lock).is_none());

        let held = acquire_drain_lock(&lock, "ssp registration").await;
        assert_eq!(drain_lock_holder(&lock).map(|(who, _)| who), Some("ssp registration"));

        drop(held);
        assert!(drain_lock_holder(&lock).is_none());
    }
}

#[cfg(test)]
mod drain_tests {
    use super::*;
    use crate::messages::{RecordOp, RecordUpdate};

    fn ev(seq: u64, table: &str) -> BufferedEvent {
        BufferedEvent {
            seq,
            update: RecordUpdate {
                table: table.to_string(),
                operation: RecordOp::Update,
                record_id: format!("{}:r1", table),
                data: Some(serde_json::json!({"a": 1})),
                version: 0,
                job_assignee: None,
            },
            received_at: 0,
            versionstamp: 0,
        }
    }

    #[test]
    fn touched_includes_synced_meta_tables() {
        // `Replica::apply` writes these into the replica, so the drain must
        // rehash them too — a raw `_00_` prefix filter left their cached hash
        // stale and broke every later bootstrap integrity check.
        let events = vec![
            ev(1, "game"),
            ev(2, "_00_user_feature"),
            ev(3, "_00_app_release"),
        ];
        let touched = touched_tables(&events);
        assert!(touched.contains("game"));
        assert!(touched.contains("_00_user_feature"));
        assert!(touched.contains("_00_app_release"));
    }

    #[test]
    fn touched_excludes_runtime_internal_meta_tables() {
        let events = vec![ev(1, "_00_query"), ev(2, "_00_list_ref_user_abc"), ev(3, "user")];
        let touched = touched_tables(&events);
        assert_eq!(touched.len(), 1);
        assert!(touched.contains("user"));
    }

    #[tokio::test]
    async fn drain_and_apply_shrinks_event_buffer_after_burst() {
        let tmp = tempfile::tempdir().unwrap();
        let replica = Arc::new(RwLock::new(
            Replica::new(tmp.path().join("replica")).await.unwrap(),
        ));
        let wal = Arc::new(RwLock::new(
            EventWal::open(tmp.path().join("events.wal"), 4 * 1024 * 1024).unwrap(),
        ));
        let event_buffer = Arc::new(RwLock::new(VecDeque::new()));
        {
            let mut buf = event_buffer.write().await;
            for seq in 1..=2_500u64 {
                buf.push_back(ev(seq, "item"));
            }
            assert!(buf.capacity() > 1024);
        }

        let applied = drain_and_apply(&event_buffer, &replica, &wal).await.unwrap();
        assert_eq!(applied, 2_500);
        let buf = event_buffer.read().await;
        assert!(buf.is_empty());
        assert!(
            buf.capacity() <= 512,
            "expected event_buffer capacity to shrink after burst, got {}",
            buf.capacity()
        );
    }
}
