//! Query edge-update service (ported from `apps/ssp/src/edge_updates.rs`).
//!
//! The circuit emits a [`ViewDelta`] whenever a registered query's window
//! changes. The production [`EdgePublisher`] retains bounded admission through
//! ordered publication and retries. Legacy coalescing helpers remain available
//! for callers using the lower-level sink interface.
//!
//! Portability note: the previous shell version bound the `_00_query`
//! incantation record id as a `surrealdb::RecordId` param (`$fromN`). The core
//! can't depend on the SDK, so the incantation now crosses the [`Db`] port as
//! a plain **string** key and the SQL wraps it in `type::record('_00_query',
//! $fromN)` — preserving the original bind safety (arbitrary keys) without a
//! RecordId. The `out`/`parent`/subquery record ids keep the existing literal
//! interpolation (they arrive already-validated from the circuit).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, error, info, warn};

use crate::db_retry::query_retrying;

use ssp::circuit::{Circuit, SubqueryOp, ViewDelta};
use ssp_protocol::RefMode;

use crate::ports::{Db, DbError, Scheduler, Telemetry};
use crate::tables;

/// Cap on buffered deltas between flushes. A sustained flood flushes early once
/// it crosses this, so the buffer (and resulting transaction) stay bounded.
pub const MAX_EDGE_BATCH: usize = 4096;

/// Publication rounds in a row in which the database refused a view's edge
/// write ([`is_refusal`]) before the view is quarantined, and in which it
/// refused a cleanup before that cleanup is given up. A parked round retries
/// every 5 s, so this is about a minute. An edge the database cannot read
/// ([`is_unreadable`]) does not wait: one round decides.
///
/// Unbounded, one view whose edges SurrealDB could no longer read (rows left
/// in a retired table generation) was retried every 5 s for three hours on
/// whitepawn (2026-11-21). Its parked work sat at the front of the queue,
/// every cleanup behind it waited (cleanup is a global barrier), the queue
/// grew to 10,522 operations, and the SSP answered every registration of
/// every user `503 publication_backlog`.
pub const QUARANTINE_AFTER_REFUSED_ROUNDS: u32 = 12;

/// Why an edge write or a publication cleanup did not land.
#[derive(Clone, Debug)]
pub struct WriteFailure {
    pub error: String,
    /// The database ran the statement and refused it ([`is_refusal`]). Only
    /// these count toward quarantine.
    pub refused: bool,
}
impl WriteFailure {
    fn of(e: &DbError) -> Self {
        Self { error: e.to_string(), refused: is_refusal(e) }
    }
    fn of_anyhow(e: &anyhow::Error) -> Self {
        Self { error: format!("{e:#}"), refused: e.downcast_ref::<DbError>().is_some_and(is_refusal) }
    }
}

/// Whether the database ran a statement and refused it, which says something
/// about the statement or the rows it touches. A lost optimistic race (or the
/// "failed transaction" echo of one), a timeout, a dropped connection and an
/// auth lapse say nothing of the kind and would hit every other view as well:
/// they never bring a view closer to quarantine, so an outage of the database
/// cannot quarantine everything at once.
pub fn is_refusal(e: &DbError) -> bool {
    match e {
        DbError::Query(m) => {
            let m = m.to_ascii_lowercase();
            !crate::db_retry::is_write_conflict(e) && !m.contains("timeout") && !m.contains("timed out")
        }
        DbError::Transport(_) | DbError::Auth(_) => false,
    }
}

/// Whether SurrealDB 4 refused a statement because it read an edge left in a
/// retired table generation (a removal racing a write, fixed in beta.12; the
/// rows stay). Such an edge can be neither read nor deleted, so the same
/// statement fails every time: waiting changes nothing.
pub fn is_unreadable(error: &str) -> bool {
    error.contains("outside the table's generations")
}

/// Looks up the stored version for a record key. Abstracts `Circuit.store` so
/// [`build_edge_batch`] is pure and unit-testable without a circuit.
pub trait RecordVersions {
    fn version_of(&self, key: &str) -> i64;
}

/// `RecordVersions` over a live circuit store.
pub struct CircuitVersions<'a>(pub &'a Circuit);
impl RecordVersions for CircuitVersions<'_> {
    fn version_of(&self, key: &str) -> i64 {
        self.0.store.get_record_version_by_key(key).unwrap_or(1)
    }
}

/// An immutable version snapshot. Never retain the circuit guard during I/O.
struct CapturedVersions(HashMap<String, i64>);
impl RecordVersions for CapturedVersions {
    fn version_of(&self, key: &str) -> i64 { self.0.get(key).copied().unwrap_or(1) }
}

/// Publications whose source rows were not all visible after the 5 s wait.
static SOURCE_WAIT_TIMEOUTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Log a source wait that hit its cap: the first one, then every hundredth.
/// Each one held a publication 5 s; on Cloudflare a round of them also keeps
/// probes polling against the object's few concurrent connections.
fn note_source_wait_timeout(rows: &[(String, i64)]) {
    let n = SOURCE_WAIT_TIMEOUTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if n == 1 || n % 100 == 0 {
        let table = rows.first().and_then(|(id, _)| id.split_once(':')).map(|(t, _)| t).unwrap_or_default();
        warn!(target: "ssp::edges", total = n, rows = rows.len(), table = %table,
            "publication source wait timed out; publishing anyway");
    }
}

/// The production publication boundary: capture only the required versions,
/// then release the circuit before database calls, retries and orphan probes.
pub async fn write_deltas_unlocked(
    db: &dyn Db,
    mut deltas: Vec<ViewDelta>,
    processor: &RwLock<Circuit>,
    publication_gate: &tokio::sync::Mutex<()>,
    mode: RefMode,
    telemetry: &dyn Telemetry,
) -> Unwritten {
    let _publication = publication_gate.lock().await;
    let wait = web_time::Instant::now();
    let versions = {
        let circuit = processor.read().await;
        telemetry.histogram_ms("edge_lock_wait", wait.elapsed().as_secs_f64() * 1000.0);
        let hold = web_time::Instant::now();
        deltas.retain(|d| circuit.is_registered(&d.query_id));
        let source = CircuitVersions(&circuit);
        let mut versions = HashMap::new();
        for d in &deltas {
            for key in d.additions.iter().chain(&d.updates).chain(d.subquery_items.iter().map(|i| &i.id)) {
                versions.entry(key.clone()).or_insert_with(|| source.version_of(key));
            }
        }
        telemetry.histogram_ms("edge_lock_hold", hold.elapsed().as_secs_f64() * 1000.0);
        CapturedVersions(versions)
    };
    let start = web_time::Instant::now();
    let left = write_deltas_with_versions(db, deltas, &versions, mode, telemetry).await;
    telemetry.histogram_ms("edge_publish", start.elapsed().as_secs_f64() * 1000.0);
    left
}

/// The deltas a write left unwritten, and why, per canonical view id, for the
/// views the database refused (a delta held back behind its view's earlier
/// failure has no entry of its own).
pub type Unwritten = (Vec<ViewDelta>, HashMap<String, WriteFailure>);


// Cooperative yield without depending on Tokio's native runtime feature.
async fn publication_yield() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded { std::task::Poll::Ready(()) } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }).await
}

/// Admission thresholds for the production publication queue. Slots are a hard
/// limit, including requests preparing their deltas. Bytes and operations are
/// measured after circuit evaluation: already admitted slots may overshoot
/// these thresholds, and new admission then stops until publication catches up.
#[derive(Clone, Copy)]
pub struct PublicationLimits {
    pub slots: usize,
    pub bytes: u64,
    pub operations: u64,
}
impl Default for PublicationLimits {
    /// Slots were 256, one bulk insert's worth: a PGN import writes games 250
    /// rows per transaction, and one such batch against a view of that
    /// database (~6 operations per game) held 251 slots with 1.5k operations
    /// and 260 KB, nowhere near the other two limits. `/ingest` answered 503,
    /// the scheduler marked the SSP lagging and refused every user's
    /// registrations until it caught up (whitepawn 2026-10-08). Bytes and
    /// operations are what bound memory; slots only need to absorb a burst.
    fn default() -> Self { Self { slots: 4096, bytes: 64 * 1024 * 1024, operations: 100_000 } }
}
impl PublicationLimits {
    /// The part of every limit a view registration may fill: half. A cold
    /// registration publishes its whole result as edges, so a burst of them
    /// used to take every slot. `/ingest` then answered 503, the scheduler
    /// marked the SSP lagging, and it refused every user's registrations until
    /// the queue drained (whitepawn 2026-10-01: one client reloading its open
    /// tabs registered ~316 views in 25 s). The other half is only ever used
    /// by live changes, so the burst is refused instead of them.
    fn registration_share(self) -> Self {
        Self { slots: self.slots / 2, bytes: self.bytes / 2, operations: self.operations / 2 }
    }
}

#[derive(Clone)]
pub struct EdgePublisher(Arc<PublicationQueue>);
struct PublicationQueue {
    state: std::sync::Mutex<PublicationState>,
    wake: tokio::sync::Notify,
    /// Signalled (`notify_waiters`) whenever the last lease is released, for
    /// [`EdgePublisher::wait_drained`]. Separate from `wake`, which the run
    /// loop waits on with `notify_one` semantics: a second waiter there could
    /// take the run loop's wakeup.
    idle: tokio::sync::Notify,
    started: std::sync::atomic::AtomicBool,
    /// Blue/green standby: this SSP follows ingest but must not write to the
    /// database, so [`EdgePublisher::enqueue`] drops everything it is handed.
    /// The node's one standby flag (`SspNode::is_standby` reads it here).
    standby: std::sync::atomic::AtomicBool,
    telemetry: std::sync::OnceLock<Arc<dyn Telemetry>>,
    limits: PublicationLimits,
}
#[derive(Default)]
struct PublicationState {
    generation: u64,
    next: u64,
    epochs: HashMap<String, u64>,
    leases: HashMap<u64, PublicationLeaseStats>,
    queue: std::collections::VecDeque<PublicationWork>,
    last_success: Option<u64>,
    overloaded: u64,
    /// Rounds in a row the database refused each view's edge write, by
    /// canonical view id. Cleared by a round that lands the view.
    strikes: HashMap<String, u32>,
    /// Views set aside for good, by canonical id, with the database's error:
    /// their deltas are dropped at the door and a registration of the id is
    /// refused ([`EdgePublisher::quarantined`]).
    quarantined: HashMap<String, String>,
}
struct PublicationLeaseStats {
    at: u64,
    bytes: u64,
    operations: u64,
    parked: bool,
    views: Vec<(String, u64, u64)>,
}
/// A reservation must be obtained before any ingest side effects. Dropping an
/// unqueued reservation returns capacity, including validation/error paths.
pub struct PublicationPermit {
    queue: std::sync::Weak<PublicationQueue>,
    id: u64,
    generation: u64,
}
impl Drop for PublicationPermit {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.upgrade() {
            let idle = {
                let mut state = queue.state.lock().unwrap();
                state.leases.remove(&self.id);
                state.leases.is_empty()
            };
            queue.wake.notify_one();
            if idle {
                queue.idle.notify_waiters();
            }
        }
    }
}
/// Table lifecycle and orphan deletes share the same ordered publication lane.
pub enum PublicationCleanup {
    Statement(String),
    EnsureUser(String),
    DropUser(String),
    /// Drop every `table` edge pointing at `record`, a row that was just
    /// deleted. SurrealDB removes the edges a record has when it is deleted,
    /// but a queued `RELATE` that lands afterwards recreates one pointing at
    /// nothing, so this runs in queue order, behind that `RELATE`.
    ///
    /// Structured rather than a `Statement` so a publication round can fold a
    /// run of them into one statement per table: a bulk
    /// delete used to cost one round trip per row, per table, one after
    /// another, and deleting a 3,728-game database held every other
    /// publication behind ~7,500 of them (whitepawn, 2026-09-16).
    DropEdgesTo { table: String, record: String },
    /// Drop every `table` edge of `view` (`_00_query:<key>`), a view that was
    /// just unregistered. Queued by the unregister instead of run under the
    /// publication gate on its request path: that request is a database
    /// event's call with a 10 s timeout, and behind a slow publication round
    /// it timed out, failed the `_00_query` delete and left the gate queue
    /// longer for the next one. In queue order it lands after any round that
    /// was already writing the view's edges. Folded per table like
    /// [`Self::DropEdgesTo`].
    DropViewEdges { table: String, view: String },
}
impl PublicationCleanup {
    /// A short description for the log.
    fn label(&self) -> String {
        match self {
            Self::Statement(sql) => format!("statement {}", sql.chars().take(120).collect::<String>()),
            Self::EnsureUser(user) => format!("define the edge table of {user}"),
            Self::DropUser(user) => format!("drop the edge table of {user}"),
            Self::DropEdgesTo { table, record } => format!("drop {table} edges to {record}"),
            Self::DropViewEdges { table, view } => format!("drop {table} edges of {view}"),
        }
    }
    fn bytes(&self) -> u64 {
        match self {
            Self::Statement(s) | Self::EnsureUser(s) | Self::DropUser(s) => s.capacity() as u64,
            Self::DropEdgesTo { table, record } => (table.capacity() + record.capacity()) as u64,
            Self::DropViewEdges { table, view } => (table.capacity() + view.capacity()) as u64,
        }
    }
}

/// Most queued items one publication round takes. Bounds how long one round
/// holds the publication gate; a full queue drains over several rounds.
const MAX_ROUND_ITEMS: usize = 256;

/// Edge statements one round may carry before it stops taking more work. Kept
/// to a few transactions so the publication gate is not held for long.
const MAX_ROUND_OPERATIONS: usize = 4 * MAX_TX_STATEMENTS;

/// Records per coalesced edge drop (see [`flush_edge_drops`]).
const MAX_EDGE_DROP_RECORDS: usize = 500;

/// Edge drops a round folds per table: edges to deleted records, edges of
/// unregistered views. Both only delete, so their order among themselves does
/// not matter.
#[derive(Default)]
struct EdgeDrops {
    to_records: Vec<(String, Vec<String>)>,
    of_views: Vec<(String, Vec<String>)>,
}
impl EdgeDrops {
    fn add(list: &mut Vec<(String, Vec<String>)>, table: &str, id: &str) {
        match list.iter_mut().find(|(t, _)| t == table) {
            Some((_, ids)) => ids.push(id.to_string()),
            None => list.push((table.to_string(), vec![id.to_string()])),
        }
    }
}

/// Run a round's cleanup in queue order, folding each run of
/// [`PublicationCleanup::DropEdgesTo`] and [`PublicationCleanup::DropViewEdges`]
/// into one drop per table (see [`drop_edges`]).
///
/// All or nothing: on the first failure it stops and reports why, and the
/// caller keeps every item's cleanup for the retry. Every step is idempotent,
/// so re-running the ones that already succeeded is harmless.
async fn run_cleanup(db: &dyn Db, mode: RefMode, items: &[&[PublicationCleanup]]) -> Result<(), WriteFailure> {
    let mut drops = EdgeDrops::default();
    for cleanup in items.iter().flat_map(|c| c.iter()) {
        match cleanup {
            PublicationCleanup::DropEdgesTo { table, record } => {
                EdgeDrops::add(&mut drops.to_records, table, record);
                continue;
            }
            PublicationCleanup::DropViewEdges { table, view } => {
                EdgeDrops::add(&mut drops.of_views, table, view);
                continue;
            }
            _ => {}
        }
        // Anything else is ordered against the drops before it.
        flush_edge_drops(db, &mut drops).await?;
        let result = match cleanup {
            PublicationCleanup::Statement(sql) => query_retrying(db, sql, &[]).await.map(|_| ()).map_err(anyhow::Error::from),
            PublicationCleanup::EnsureUser(user) => tables::ensure_user_tables(db, mode, user).await,
            PublicationCleanup::DropUser(user) => tables::drop_user_tables(db, mode, user).await,
            PublicationCleanup::DropEdgesTo { .. } | PublicationCleanup::DropViewEdges { .. } => unreachable!("folded above"),
        };
        if let Err(e) = result {
            if !tables::is_missing_table_error(&e.to_string()) {
                warn!(target: "ssp::edges", error = %e, "Publication cleanup failed; the round stays pending");
                return Err(WriteFailure::of_anyhow(&e));
            }
        }
    }
    flush_edge_drops(db, &mut drops).await
}

async fn flush_edge_drops(db: &dyn Db, drops: &mut EdgeDrops) -> Result<(), WriteFailure> {
    for (table, views) in drops.of_views.drain(..) {
        for chunk in views.chunks(MAX_EDGE_DROP_RECORDS) {
            // The views are bound (any key), the table is a validated
            // identifier from `list_ref_table`. A view without edges, or whose
            // `_00_query` row is gone, deletes nothing.
            let edges = format!("(array::map($views, |$v| type::record($v)))->{table}");
            if let Err(e) = drop_edges(db, &edges, &[("views", json!(chunk))]).await {
                if !tables::is_missing_table_error(&e.to_string()) {
                    warn!(target: "ssp::edges", table = %table, views = chunk.len(), error = %e,
                        "Dropping edges of unregistered views failed; the round stays pending");
                    return Err(WriteFailure::of(&e));
                }
            }
        }
    }
    for (table, records) in drops.to_records.drain(..) {
        for chunk in records.chunks(MAX_EDGE_DROP_RECORDS) {
            // Both halves are validated identifiers: the table comes from
            // `list_ref_table`, the records passed `valid_record_id` at ingest.
            // Walked from the records rather than `DELETE table WHERE out IN`,
            // which scans every edge of every view in the table. SurrealDB
            // keeps the reverse index of an edge even when its record is
            // gone, so this finds a dangling one too.
            let edges = format!("[{}]<-{table}", chunk.join(", "));
            if let Err(e) = drop_edges(db, &edges, &[]).await {
                if !tables::is_missing_table_error(&e.to_string()) {
                    warn!(target: "ssp::edges", table = %table, records = chunk.len(), error = %e,
                        "Dropping edges of deleted records failed; the round stays pending");
                    return Err(WriteFailure::of(&e));
                }
            }
        }
    }
    Ok(())
}

/// Edges one drop transaction deletes.
///
/// SurrealDB 4 packs edges in the background, every 5 s, and writes the same
/// keys a delete does. Dropping a 600-row view in one transaction ran for
/// about a second on a small machine, lost that race up to five times in a
/// row, and began again each time while the publication gate was held: 3.3 to
/// 5.7 s. In steps of 100 it took 0.4 to 0.7 s without one conflict; steps of
/// 200 conflicted again.
const EDGE_DROP_ROWS: usize = 100;

/// Delete every edge `edges` (a graph path) leads to, [`EDGE_DROP_ROWS`] at a
/// time. Stopping half-way is safe: the caller runs the whole drop again.
async fn drop_edges(db: &dyn Db, edges: &str, binds: &[(&str, serde_json::Value)]) -> Result<(), crate::ports::DbError> {
    // `array::flatten`: older versions answer one list per start record, and
    // DELETE refuses a nested array.
    let sql = format!(
        "LET $ids = array::slice(array::flatten((SELECT VALUE id FROM {edges})), 0, {EDGE_DROP_ROWS}); \
         DELETE $ids; RETURN [array::len($ids), <string>$ids[0]];"
    );
    let mut before = serde_json::Value::Null;
    loop {
        let step = query_retrying(db, &sql, binds).await?.pop().unwrap_or_default();
        let found = step.get(0).and_then(|n| n.as_u64()).unwrap_or(0) as usize;
        // The same edge again: the database lists it but does not delete it.
        // Another step would find it again, forever.
        if found < EDGE_DROP_ROWS || step.get(1) == Some(&before) {
            return Ok(());
        }
        before = step.get(1).cloned().unwrap_or_default();
    }
}

/// Work a round skips and drops: its generation or every view epoch it was
/// captured under has moved on, or its registration was abandoned.
fn work_obsolete(state: &PublicationState, work: &PublicationWork) -> bool {
    state.generation != work.permit.generation
        || work.ready.load(std::sync::atomic::Ordering::Acquire) == 2
        || (work.cleanup.is_empty() && work.epochs.iter().all(|(id, epoch)|
            state.epochs.get(id).copied().unwrap_or(0) != *epoch))
}

/// Work whose registration metadata and source row are in place and whose
/// retry delay, if parked, has passed.
fn work_selectable(work: &PublicationWork, now: web_time::Instant) -> bool {
    work.ready.load(std::sync::atomic::Ordering::Acquire) == 1
        && work.source_ready.load(std::sync::atomic::Ordering::Acquire)
        && work.retry_at.is_none_or(|at| at <= now)
}

/// Work that can share a round. Table lifecycle (and free-form statements)
/// keeps a round of its own, so no delta ahead of it is written after it.
fn work_mergeable(work: &PublicationWork) -> bool {
    !work.solo && work.cleanup.iter().all(|c| matches!(c, PublicationCleanup::DropEdgesTo { .. } | PublicationCleanup::DropViewEdges { .. }))
}

/// A queued item's edge statements, for sizing a round.
fn work_operations(work: &PublicationWork) -> usize {
    work.cleanup.len() + work.deltas.iter()
        .map(|d| d.additions.len() + d.removals.len() + d.updates.len() + d.subquery_items.len() + usize::from(d.initial))
        .sum::<usize>()
}
/// Signalled once a queued [`PublicationWork`] item finishes (or is dropped as
/// obsolete/canceled). Lets a cold registration wait briefly for its initial
/// edges to commit so the client's bundled read-back sees `state = 'ready'`
/// without a follow-up round trip.
#[derive(Clone)]
pub struct PublicationDone {
    flag: Arc<std::sync::atomic::AtomicBool>,
    notify: Arc<tokio::sync::Notify>,
}
impl PublicationDone {
    fn new() -> Self {
        Self {
            flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }
    fn mark(&self) {
        self.flag.store(true, std::sync::atomic::Ordering::Release);
        self.notify.notify_waiters();
    }
    pub async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();
            if self.flag.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
}
struct PublicationWork {
    permit: Arc<PublicationPermit>,
    deltas: Vec<ViewDelta>,
    versions: CapturedVersions,
    epochs: HashMap<String, u64>,
    source: Option<Vec<(String, i64)>>,
    source_ready: Arc<std::sync::atomic::AtomicBool>,
    source_cancel: Arc<tokio::sync::Notify>,
    cleanup: Vec<PublicationCleanup>,
    ready: Arc<std::sync::atomic::AtomicU8>,
    done: PublicationDone,
    retry_at: Option<web_time::Instant>,
    /// Rounds in a row, on its own, in which the database refused this
    /// item's cleanup.
    cleanup_strikes: u32,
    /// Its cleanup failed in a merged round: it runs alone from now on, so a
    /// refusal is pinned on the item that caused it.
    solo: bool,
}
impl Drop for PublicationWork {
    fn drop(&mut self) {
        self.source_cancel.notify_one();
        self.done.mark();
    }
}
/// Registration metadata must exist before its initial publication can run.
/// A dropped handler cancels its slot and invalidates dependent queued work.
pub struct PublicationReady {
    publisher: EdgePublisher,
    ready: Arc<std::sync::atomic::AtomicU8>,
    done: PublicationDone,
    epochs: HashMap<String, u64>,
    generation: u64,
    complete: bool,
}
impl PublicationReady {
    pub fn is_current(&self) -> bool {
        let state = self.publisher.0.state.lock().unwrap();
        state.generation == self.generation && self.epochs.iter().all(|(id, epoch)|
            state.epochs.get(id).copied().unwrap_or(0) == *epoch)
    }
    pub fn complete(self) {
        let _ = self.complete_and_track();
    }
    pub fn complete_and_track(mut self) -> PublicationDone {
        self.complete = true;
        self.ready.store(1, std::sync::atomic::Ordering::Release);
        self.publisher.0.wake.notify_one();
        self.done.clone()
    }
}
impl Drop for PublicationReady {
    fn drop(&mut self) {
        if !self.complete {
            self.ready.store(2, std::sync::atomic::Ordering::Release);
            let mut state = self.publisher.0.state.lock().unwrap();
            if state.generation == self.generation {
                for (id, epoch) in &self.epochs {
                    if state.epochs.get(id).copied().unwrap_or(0) == *epoch {
                        state.epochs.remove(id);
                    }
                }
            }
            drop(state);
            self.publisher.0.wake.notify_one();
        }
    }
}

impl EdgePublisher {
    pub fn new(limits: PublicationLimits) -> Self {
        Self(Arc::new(PublicationQueue { state: Default::default(), wake: Default::default(),
            idle: Default::default(), started: Default::default(), standby: Default::default(),
            telemetry: Default::default(), limits }))
    }
    /// Enter or leave blue/green standby. While set, [`Self::enqueue`] drops
    /// its work (deltas and cleanup alike) and returns the capacity at once;
    /// the circuit has already applied the change, only its publication is
    /// suppressed. Flip it under the circuit write lock, the lock every
    /// enqueue site holds, so a delta is either computed before the flip
    /// (and dropped) or after it (and published), never half of each.
    pub fn set_standby(&self, standby: bool) {
        self.0.standby.store(standby, std::sync::atomic::Ordering::SeqCst);
    }
    pub fn is_standby(&self) -> bool {
        self.0.standby.load(std::sync::atomic::Ordering::SeqCst)
    }
    /// Nothing admitted is outstanding: no reservation, no queued or parked
    /// work, no publication in flight.
    pub fn is_drained(&self) -> bool {
        self.0.state.lock().unwrap().leases.is_empty()
    }
    /// Wait until [`Self::is_drained`], or `timeout`. Woken by the queue's own
    /// release signal, so a drained queue answers at once and a draining one
    /// the moment its last lease goes; the timer only bounds the wait.
    pub async fn wait_drained(&self, scheduler: &dyn Scheduler, timeout: Duration) -> bool {
        let started = web_time::Instant::now();
        loop {
            let idle = self.0.idle.notified();
            let mut idle = std::pin::pin!(idle);
            // Registered before the check, so a release between the check and
            // the await cannot be missed.
            idle.as_mut().enable();
            if self.is_drained() {
                return true;
            }
            let left = timeout.saturating_sub(started.elapsed());
            if left.is_zero() {
                return false;
            }
            tokio::select! {
                _ = idle => {}
                _ = scheduler.sleep(left) => {}
            }
            // A host whose sleep returns at once (tests) must still let the
            // publisher run between checks.
            publication_yield().await;
        }
    }
    /// The estimate covers request-owned input before evaluation. Oversize input
    /// is refused immediately. Delta sizes replace this estimate when enqueued.
    /// For live changes, which may use the whole queue; a view registration
    /// reserves with [`Self::try_reserve_registration`].
    pub fn try_reserve(&self, input_bytes: usize) -> Option<PublicationPermit> {
        self.reserve(input_bytes, self.0.limits)
    }
    /// [`Self::try_reserve`] for a view registration, which is refused once the
    /// queue holds [`PublicationLimits::registration_share`] of any limit, so
    /// live changes always find room.
    pub fn try_reserve_registration(&self, input_bytes: usize) -> Option<PublicationPermit> {
        self.reserve(input_bytes, self.0.limits.registration_share())
    }
    /// Whether [`Self::try_reserve`] would admit a live change now, without
    /// reserving anything.
    pub fn has_room(&self) -> bool {
        let state = self.0.state.lock().unwrap();
        let limits = self.0.limits;
        state.leases.len() < limits.slots
            && state.leases.values().map(|s| s.bytes).sum::<u64>() <= limits.bytes
            && state.leases.values().map(|s| s.operations).sum::<u64>() < limits.operations
    }
    /// A reservation for an unregister's edge drop, granted however full the
    /// queue is: refusing it would leave the view's edges behind, and the
    /// work it queues is one small statement that frees capacity.
    pub fn reserve_cleanup(&self) -> PublicationPermit {
        let unlimited = PublicationLimits { slots: usize::MAX, bytes: u64::MAX, operations: u64::MAX };
        self.reserve(0, unlimited).expect("an unlimited reservation is always granted")
    }
    fn reserve(&self, input_bytes: usize, limits: PublicationLimits) -> Option<PublicationPermit> {
        let mut state = self.0.state.lock().unwrap();
        let bytes = state.leases.values().map(|s| s.bytes).sum::<u64>();
        let operations = state.leases.values().map(|s| s.operations).sum::<u64>();
        if state.leases.len() >= limits.slots
            || bytes.saturating_add(input_bytes as u64) > limits.bytes
            || operations >= limits.operations {
            state.overloaded += 1;
            return None;
        }
        let id = state.next;
        state.next += 1;
        let generation = state.generation;
        state.leases.insert(id, PublicationLeaseStats { at: crate::now_epoch_ms(), bytes: input_bytes as u64,
            operations: 0, parked: false, views: vec![] });
        Some(PublicationPermit { queue: Arc::downgrade(&self.0), id, generation })
    }
    pub fn is_current(&self, permit: &PublicationPermit) -> bool {
        self.0.state.lock().unwrap().generation == permit.generation
    }
    /// Whether any admitted publication (queued or being written) carries a
    /// delta for `query_id`.
    pub fn has_pending(&self, query_id: &str) -> bool {
        let id = ssp::canonical_query_id(query_id);
        self.0.state.lock().unwrap().leases.values()
            .any(|lease| lease.views.iter().any(|(view, _, _)| ssp::canonical_query_id(view) == id))
    }
    /// Call under the publication gate and circuit lifecycle lock.
    pub fn invalidate_all(&self) {
        let mut state = self.0.state.lock().unwrap();
        state.generation += 1;
        state.epochs.clear();
        state.strikes.clear();
        drop(state);
        self.0.wake.notify_one();
    }
    /// Call under the circuit lock on every cold registration, and under the
    /// publication gate before unregistering. Reused IDs receive a new epoch.
    pub fn invalidate_view(&self, query_id: &str) {
        let mut state = self.0.state.lock().unwrap();
        let id = ssp::canonical_query_id(query_id);
        state.epochs.remove(&id);
        state.strikes.remove(&id);
        drop(state);
        self.0.wake.notify_one();
    }
    pub fn prune_epochs(&self, circuit: &Circuit) {
        self.0.state.lock().unwrap().epochs.retain(|id, _| circuit.is_registered(id));
    }
    /// The database error a view was quarantined for, if it was. A
    /// registration of a quarantined id is refused instead of being admitted
    /// into a queue it can only clog again.
    pub fn quarantined(&self, query_id: &str) -> Option<String> {
        let state = self.0.state.lock().unwrap();
        if state.quarantined.is_empty() {
            return None;
        }
        state.quarantined.get(&ssp::canonical_query_id(query_id)).cloned()
    }
    /// Every quarantined view, by canonical id.
    pub fn quarantined_ids(&self) -> Vec<String> {
        self.0.state.lock().unwrap().quarantined.keys().cloned().collect()
    }
    /// Set a view aside without waiting for its rounds to fail: one a
    /// previous process quarantined (`_00_query.quarantinedAt`). `true` when
    /// it was not quarantined yet.
    pub fn mark_quarantined(&self, query_id: &str, error: &str) -> bool {
        let id = ssp::canonical_query_id(query_id);
        let mut state = self.0.state.lock().unwrap();
        state.strikes.remove(&id);
        // Its queued work, if any, is now obsolete and goes on the next turn.
        state.epochs.remove(&id);
        let fresh = state.quarantined.insert(id, error.to_string()).is_none();
        drop(state);
        self.0.wake.notify_one();
        fresh
    }
    /// The view's `_00_query` row is gone (it was deleted, so whatever kept
    /// its edges unwritable is repaired): a new registration of the id starts
    /// afresh.
    pub fn release_quarantine(&self, query_id: &str) {
        let mut state = self.0.state.lock().unwrap();
        if !state.quarantined.is_empty() {
            state.quarantined.remove(&ssp::canonical_query_id(query_id));
        }
    }
    /// Quarantine a view whose edges the database keeps refusing: drop its
    /// queued and parked work (their reservations go with it), release it from
    /// the circuit so it computes no more deltas, persist the verdict on its
    /// `_00_query` row so a restart does not register it again, and log it
    /// once. Its edges are left as they are: they are what the database
    /// cannot touch.
    pub async fn quarantine(&self, query_id: &str, error: &str, db: &dyn Db, processor: &RwLock<Circuit>,
        telemetry: &dyn Telemetry) {
        let id = ssp::canonical_query_id(query_id);
        if !self.mark_quarantined(&id, error) {
            return;
        }
        let auth_id = {
            let mut circuit = processor.write().await;
            let auth_id = circuit.registration(&id).map(|(_, auth)| auth).unwrap_or_default();
            if circuit.is_registered(&id) {
                // Release, like an unregister: the graph may be shared, and
                // a detached owner stops receiving deltas of its own.
                circuit.detach_subscriber(&id);
                telemetry.gauge_add("view_count", -1);
            }
            auth_id
        };
        telemetry.counter("views_quarantined", 1);
        error!(target: "ssp::edges", view_id = %id, auth_id = %auth_id, error = %error,
            rounds = QUARANTINE_AFTER_REFUSED_ROUNDS,
            "Edge publication keeps being refused; view quarantined. Its registrations are refused until its \
             _00_query row is deleted, which needs its edges repaired first");
        if let Err(e) = query_retrying(db,
            "UPDATE type::record('_00_query', $key) SET quarantinedAt = time::now(), quarantineError = $error RETURN NONE",
            &[("key", json!(incantation_key(&id))), ("error", json!(error))]).await {
            warn!(target: "ssp::edges", view_id = %id, error = %e,
                "Could not persist the quarantine; a restart registers the view again");
        }
    }
    /// Enqueue at the circuit mutation/snapshot point, while its lock is held.
    /// A registration passes `metadata_pending`; complete the returned guard
    /// only after its metadata write succeeds.
    pub fn enqueue(&self, permit: PublicationPermit, deltas: Vec<ViewDelta>, circuit: &Circuit,
        source: Option<(String, i64)>, metadata_pending: bool, cleanup: Vec<PublicationCleanup>) -> Option<PublicationReady> {
        self.enqueue_sources(permit, deltas, circuit, source.into_iter().collect(), metadata_pending, cleanup)
    }
    /// A batch publishes only after every surviving source row is visible.
    pub fn enqueue_sources(&self, permit: PublicationPermit, deltas: Vec<ViewDelta>, circuit: &Circuit,
        sources: Vec<(String, i64)>, metadata_pending: bool, cleanup: Vec<PublicationCleanup>) -> Option<PublicationReady> {
        let mut deltas = deltas;
        {
            let state = self.0.state.lock().unwrap();
            if !state.quarantined.is_empty() {
                deltas.retain(|d| !state.quarantined.contains_key(&ssp::canonical_query_id(&d.query_id)));
            }
        }
        if deltas.is_empty() && cleanup.is_empty() { return None; }
        let source = if sources.is_empty() { None } else { Some(sources) };
        if self.is_standby() {
            // Standby writes nothing. The permit's drop returns the capacity.
            return None;
        }
        let capture_started = web_time::Instant::now();
        let ready = Arc::new(std::sync::atomic::AtomicU8::new(if metadata_pending { 0 } else { 1 }));
        let mut versions = HashMap::new();
        let mut views = Vec::new();
        for d in &deltas {
            let operations = (d.additions.len() + d.removals.len() + d.updates.len() + d.subquery_items.len()) as u64;
            let bytes = std::mem::size_of::<ViewDelta>() as u64 + d.query_id.len() as u64 + d.auth_id.len() as u64
                + d.result_hash.len() as u64
                + d.additions.iter().chain(&d.removals).chain(&d.updates)
                    .map(|s| (s.capacity() + std::mem::size_of::<String>()) as u64).sum::<u64>()
                + d.subquery_items.iter().map(|s| (std::mem::size_of::<ssp::circuit::SubqueryDeltaItem>()
                    + s.id.capacity() + s.parent_key.capacity() + s.alias.capacity()) as u64).sum::<u64>();
            views.push((d.query_id.clone(), operations, bytes));
            for key in d.additions.iter().chain(&d.updates).chain(d.subquery_items.iter().map(|i| &i.id)) {
                versions.entry(key.clone()).or_insert_with(|| CircuitVersions(circuit).version_of(key));
            }
        }
        let mut state = self.0.state.lock().unwrap();
        let epochs = deltas.iter().map(|d| {
            let id = ssp::canonical_query_id(&d.query_id);
            let epoch = if let Some(epoch) = state.epochs.get(&id) { *epoch } else {
                state.next += 1;
                let epoch = state.next;
                state.epochs.insert(id.clone(), epoch);
                epoch
            };
            (id, epoch)
        }).collect::<HashMap<_, _>>();
        if let Some(stats) = state.leases.get_mut(&permit.id) {
            stats.operations = views.iter().map(|v| v.1).sum::<u64>() + cleanup.len() as u64;
            let source_bytes = source.as_ref().map_or(0, |rows| {
                (std::mem::size_of::<Vec<(String, i64)>>() + rows.capacity() * std::mem::size_of::<(String, i64)>()
                    + rows.iter().map(|(id, _)| id.capacity()).sum::<usize>()) as u64
            });
            stats.bytes = views.iter().map(|v| v.2).sum::<u64>()
                + cleanup.iter().map(PublicationCleanup::bytes).sum::<u64>() + source_bytes;
            stats.views = views;
        }
        let generation = permit.generation;
        let done = PublicationDone::new();
        state.queue.push_back(PublicationWork { permit: Arc::new(permit), deltas, versions: CapturedVersions(versions), epochs: epochs.clone(),
            source_ready: Arc::new(std::sync::atomic::AtomicBool::new(source.is_none())),
            source_cancel: Arc::new(tokio::sync::Notify::new()), source, cleanup, ready: ready.clone(), done: done.clone(), retry_at: None,
            cleanup_strikes: 0, solo: false });
        drop(state);
        self.0.wake.notify_one();
        if let Some(telemetry) = self.0.telemetry.get() {
            telemetry.histogram_ms("edge_lock_hold", capture_started.elapsed().as_secs_f64() * 1000.0);
        }
        metadata_pending.then(|| PublicationReady { publisher: self.clone(), ready, done, epochs, generation, complete: false })
    }
    pub fn snapshot(&self) -> ssp_protocol::PublicationMetrics {
        let state = self.0.state.lock().unwrap();
        let now = crate::now_epoch_ms();
        let mut views: HashMap<String, ssp_protocol::PublicationViewMetrics> = HashMap::new();
        for lease in state.leases.values() {
            for (id, operations, bytes) in &lease.views {
                let v = views.entry(id.clone()).or_insert_with(|| ssp_protocol::PublicationViewMetrics {
                    query_id: id.clone(), ..Default::default()
                });
                v.pending_operations += operations;
                v.pending_bytes += bytes;
                v.oldest_age_ms = v.oldest_age_ms.max(now.saturating_sub(lease.at));
            }
        }
        let mut worst_views: Vec<_> = views.into_values().collect();
        worst_views.sort_by_key(|v| std::cmp::Reverse(v.pending_bytes));
        worst_views.truncate(8);
        ssp_protocol::PublicationMetrics {
            pending_batches: state.leases.len() as u64,
            pending_operations: state.leases.values().map(|s| s.operations).sum(),
            pending_bytes: state.leases.values().map(|s| s.bytes).sum(),
            oldest_age_ms: state.leases.values().map(|s| now.saturating_sub(s.at)).max().unwrap_or(0),
            parked_batches: state.leases.values().filter(|s| s.parked).count() as u64,
            last_success_at_ms: state.last_success,
            overload_total: state.overloaded,
            worst_views,
            ..Default::default()
        }
    }
    pub fn start(&self, platform: &crate::platform::Platform, db: Arc<dyn Db>, processor: Arc<RwLock<Circuit>>,
        gate: Arc<tokio::sync::Mutex<()>>, mode: RefMode, window: Duration) {
        if self.0.started.swap(true, std::sync::atomic::Ordering::AcqRel) { return; }
        let _ = self.0.telemetry.set(platform.telemetry.clone());
        let publisher = self.clone();
        let scheduler = platform.scheduler.clone();
        let telemetry = platform.telemetry.clone();
        let source_db = platform.db.clone();
        let spawner = platform.spawner.clone();
        platform.spawner.spawn(Box::pin(async move {
            publisher.run(db, processor, gate, mode, scheduler, telemetry, window, source_db, spawner).await;
        }));
    }
    async fn run(&self, db: Arc<dyn Db>, processor: Arc<RwLock<Circuit>>, gate: Arc<tokio::sync::Mutex<()>>,
        mode: RefMode, scheduler: Arc<dyn Scheduler>, telemetry: Arc<dyn Telemetry>, window: Duration,
        source_db: Arc<dyn Db>, spawner: Arc<dyn crate::ports::Spawner>) {
        // Limit active probes, not entire visibility waits: all admitted source
        // deadlines run concurrently, without serial five-second waves.
        let probes = Arc::new(tokio::sync::Semaphore::new(16));
        loop {
            let sources = {
                let mut state = self.0.state.lock().unwrap();
                state.queue.iter_mut().filter_map(|work| work.source.take().map(|source|
                    (source, work.permit.clone(), work.source_ready.clone(), work.source_cancel.clone())))
                    .collect::<Vec<_>>()
            };
            for (rows, permit, ready, cancel) in sources {
                let db = source_db.clone();
                let scheduler = scheduler.clone();
                let probes = probes.clone();
                let queue = self.0.clone();
                spawner.spawn(Box::pin(async move {
                    // The shared lease outlives canceled queued work until this
                    // task and its DB future have actually been dropped.
                    let _permit = permit;
                    let mut waits = rows.iter().map(|(row, version)| Some(Box::pin(
                        crate::node::wait_for_row_committed(db.as_ref(), scheduler.as_ref(), row, *version,
                            Duration::from_secs(5), probes.as_ref())
                    ))).collect::<Vec<_>>();
                    let all_visible = std::future::poll_fn(|cx| {
                        for wait in &mut waits {
                            if let Some(future) = wait {
                                if std::future::Future::poll(future.as_mut(), cx).is_ready() { *wait = None; }
                            }
                        }
                        if waits.iter().all(Option::is_none) { std::task::Poll::Ready(()) }
                        else { std::task::Poll::Pending }
                    });
                    let timed_out = tokio::select! {
                        _ = cancel.notified() => false,
                        _ = scheduler.sleep(Duration::from_secs(5)) => true,
                        _ = all_visible => false,
                    };
                    if timed_out {
                        note_source_wait_timeout(&rows);
                    }
                    ready.store(true, std::sync::atomic::Ordering::Release);
                    queue.wake.notify_one();
                }));
            }
            let notified = self.0.wake.notified();
            let mut round = {
                let mut state = self.0.state.lock().unwrap();
                let now = web_time::Instant::now();
                let mut blocked = HashSet::new();
                let mut chosen = None;
                for (index, work) in state.queue.iter().enumerate() {
                    if work_obsolete(&state, work) { chosen = Some(index); break; }
                    // Cross-view orphan cleanup is a global barrier. Ordinary
                    // publications only wait for earlier work for their views.
                    let global = !work.cleanup.is_empty();
                    if work_selectable(work, now)
                        && !work.epochs.keys().any(|id| blocked.contains(id))
                        && (!global || index == 0) {
                        chosen = Some(index); break;
                    }
                    blocked.extend(work.epochs.keys().cloned());
                    if global { break; }
                }
                let mut round = Vec::new();
                if let Some(index) = chosen {
                    let first = state.queue.remove(index).expect("chosen index is in the queue");
                    // At the head of the queue, keep taking the ready work
                    // behind it into the same round. Nothing is ahead of any of
                    // it, so order is kept by publishing in queue order, and a
                    // burst (a bulk delete is one item per row) costs a few
                    // transactions instead of one round trip per row.
                    if index == 0 && !work_obsolete(&state, &first) && work_mergeable(&first) {
                        let mut operations = work_operations(&first);
                        round.push(first);
                        while round.len() < MAX_ROUND_ITEMS {
                            let Some(next) = state.queue.front() else { break };
                            if work_obsolete(&state, next) || !work_selectable(next, now) || !work_mergeable(next) {
                                break;
                            }
                            let more = work_operations(next);
                            if operations + more > MAX_ROUND_OPERATIONS { break; }
                            operations += more;
                            round.extend(state.queue.pop_front());
                        }
                    } else {
                        round.push(first);
                    }
                }
                round
            };
            if round.is_empty() {
                let idle = self.0.state.lock().unwrap().queue.is_empty();
                if idle {
                    notified.await;
                    // Debounce a new burst once. Never impose a fixed delay
                    // per queued item, which would cap drain throughput.
                    if !window.is_zero() { scheduler.sleep(window).await; }
                } else {
                    tokio::select! { _ = notified => {}, _ = scheduler.sleep(Duration::from_millis(50)) => {} }
                }
                publication_yield().await;
                continue;
            }
            publication_yield().await;
            {
                let state = self.0.state.lock().unwrap();
                if round.iter().all(|work| work_obsolete(&state, work)) {
                    drop(state);
                    continue;
                }
            }
            let publication = gate.lock().await;
            let wait = web_time::Instant::now();
            {
                let circuit = processor.read().await;
                telemetry.histogram_ms("edge_lock_wait", wait.elapsed().as_secs_f64() * 1000.0);
                let hold = web_time::Instant::now();
                let state = self.0.state.lock().unwrap();
                for work in &mut round {
                    let (generation, epochs) = (work.permit.generation, &work.epochs);
                    work.deltas.retain(|d| circuit.is_registered(&d.query_id)
                        && state.generation == generation
                        && state.epochs.get(&ssp::canonical_query_id(&d.query_id)).copied().unwrap_or(0)
                            == epochs[&ssp::canonical_query_id(&d.query_id)]);
                }
                telemetry.histogram_ms("edge_lock_hold", hold.elapsed().as_secs_f64() * 1000.0);
            }
            {
                let generation = self.0.state.lock().unwrap().generation;
                round.retain(|work| work.permit.generation == generation);
            }
            if round.iter().all(|work| work.deltas.is_empty() && work.cleanup.is_empty()) {
                drop(publication);
                continue;
            }
            let publish = web_time::Instant::now();
            // The views this round writes, so the ones that land lose their
            // strikes.
            let attempted: HashSet<String> = round.iter().flat_map(|work| &work.deltas)
                .map(|d| ssp::canonical_query_id(&d.query_id)).collect();
            let mut failures: HashMap<String, WriteFailure> = HashMap::new();
            let cleanups: Vec<&[PublicationCleanup]> = round.iter().map(|work| work.cleanup.as_slice()).collect();
            let cleanup_failure = run_cleanup(db.as_ref(), mode, &cleanups).await.err();
            if cleanup_failure.is_none() {
                for work in &mut round { work.cleanup.clear(); }
                let mut tables_ready = true;
                for delta in round.iter().flat_map(|work| &work.deltas).filter(|d| d.initial) {
                    if let Err(e) = crate::tables::ensure_user_tables(db.as_ref(), mode, &delta.auth_id).await {
                        // Nothing of this user's can land without the table:
                        // the refusal counts against each of their views.
                        let failure = WriteFailure::of_anyhow(&e);
                        let user = delta.auth_id.clone();
                        for d in round.iter().flat_map(|work| &work.deltas).filter(|d| d.auth_id == user) {
                            failures.insert(ssp::canonical_query_id(&d.query_id), failure.clone());
                        }
                        tables_ready = false; break;
                    }
                }
                if tables_ready {
                    // One write for the whole round, in queue order. Versions
                    // are the newest captured for each key: every item in the
                    // round has passed its own source wait.
                    let mut versions: HashMap<String, i64> = HashMap::new();
                    let mut deltas = Vec::new();
                    let mut owners = Vec::new();
                    for (item, work) in round.iter_mut().enumerate() {
                        for (key, version) in &work.versions.0 {
                            let entry = versions.entry(key.clone()).or_insert(*version);
                            *entry = (*entry).max(*version);
                        }
                        for delta in std::mem::take(&mut work.deltas) {
                            owners.push(item);
                            deltas.push(delta);
                        }
                    }
                    let failed: HashSet<usize> = write_delta_positions(db.as_ref(), &deltas, (0..deltas.len()).collect(),
                        &CapturedVersions(versions), mode, telemetry.as_ref(), EdgeWalk::Row, &mut HashSet::new(), &mut failures)
                        .await.into_iter().collect();
                    for (position, delta) in deltas.into_iter().enumerate() {
                        if failed.contains(&position) { round[owners[position]].deltas.push(delta); }
                    }
                }
            }
            telemetry.histogram_ms("edge_publish", publish.elapsed().as_secs_f64() * 1000.0);
            drop(publication);
            let (done, mut parked): (Vec<_>, Vec<_>) = round.into_iter()
                .partition(|work| work.deltas.is_empty() && work.cleanup.is_empty());
            if !done.is_empty() {
                self.0.state.lock().unwrap().last_success = Some(crate::now_epoch_ms());
            }
            // Released outside the queue lock: a permit's drop takes it.
            drop(done);
            let quarantine = self.count_strikes(&attempted, &parked, &failures);
            // Waiting does not make an unreadable edge readable, and a parked
            // item holds the cleanups behind it, with everything after them:
            // whitepawn, 2026-12-29, up to 46 s without a new list for
            // anybody, because one user's old edge was in the way.
            let unreadable = cleanup_failure.as_ref().is_some_and(|f| is_unreadable(&f.error));
            // A refused cleanup is pinned on one item before it counts: in a
            // merged round every item runs alone from now on.
            if let Some(failure) = cleanup_failure.as_ref().filter(|f| f.refused) {
                let holders = parked.iter().filter(|work| !work.cleanup.is_empty()).count();
                for work in parked.iter_mut().filter(|work| !work.cleanup.is_empty()) {
                    if holders > 1 { work.solo = true; }
                    else if unreadable { work.cleanup_strikes = QUARANTINE_AFTER_REFUSED_ROUNDS; }
                    else { work.cleanup_strikes += 1; }
                    if work.cleanup_strikes >= QUARANTINE_AFTER_REFUSED_ROUNDS {
                        // Cleanup is a global barrier: refused for good, it
                        // would hold every publication behind it forever.
                        let given_up = std::mem::take(&mut work.cleanup);
                        telemetry.counter("publication_cleanup_abandoned", 1);
                        error!(target: "ssp::edges", items = given_up.len(), cleanup = %given_up[0].label(),
                            error = %failure.error, rounds = work.cleanup_strikes,
                            "Publication cleanup keeps being refused; giving it up so the queue can move");
                        work.cleanup_strikes = 0;
                    }
                }
            }
            let (released, parked): (Vec<_>, Vec<_>) = parked.into_iter()
                .partition(|work| work.deltas.is_empty() && work.cleanup.is_empty());
            drop(released);
            if !parked.is_empty() {
                let retry_at = web_time::Instant::now() + if unreadable { Duration::ZERO }
                    else if cfg!(test) { Duration::from_millis(10) } else { Duration::from_secs(5) };
                let mut state = self.0.state.lock().unwrap();
                // Back to the front, in their original order. Moving ahead of
                // disjoint earlier work is safe; overlapping work could not have
                // been selected in the first place.
                for mut work in parked.into_iter().rev() {
                    let failed: HashSet<_> = work.deltas.iter().map(|d| ssp::canonical_query_id(&d.query_id)).collect();
                    work.epochs.retain(|id, _| failed.contains(id));
                    work.retry_at = Some(retry_at);
                    if let Some(stats) = state.leases.get_mut(&work.permit.id) { stats.parked = true; }
                    state.queue.push_front(work);
                }
            }
            for (view, error) in quarantine {
                self.quarantine(&view, &error, db.as_ref(), &processor, telemetry.as_ref()).await;
            }
        }
    }

    /// One round's verdict on each view: a view that landed loses its strikes,
    /// one the database refused gains one. Returns the views (and errors) that
    /// reached [`QUARANTINE_AFTER_REFUSED_ROUNDS`].
    fn count_strikes(&self, attempted: &HashSet<String>, parked: &[PublicationWork],
        failures: &HashMap<String, WriteFailure>) -> Vec<(String, String)> {
        let mut state = self.0.state.lock().unwrap();
        if !state.strikes.is_empty() {
            let unwritten: HashSet<String> = parked.iter().flat_map(|work| &work.deltas)
                .map(|d| ssp::canonical_query_id(&d.query_id)).collect();
            for view in attempted.iter().filter(|view| !unwritten.contains(*view)) {
                state.strikes.remove(view);
            }
        }
        let mut reached = Vec::new();
        for (view, failure) in failures.iter().filter(|(_, f)| f.refused) {
            let strikes = state.strikes.entry(view.clone()).or_insert(0);
            *strikes = if is_unreadable(&failure.error) { QUARANTINE_AFTER_REFUSED_ROUNDS } else { *strikes + 1 };
            if *strikes >= QUARANTINE_AFTER_REFUSED_ROUNDS {
                reached.push((view.clone(), failure.error.clone()));
            }
        }
        reached
    }

}
impl Default for EdgePublisher {
    fn default() -> Self { Self::new(PublicationLimits::default()) }
}

/// One delta's edge-write statements.
///
/// `preamble` holds the `LET`s the body references (`$fromN`, and the view's
/// `clientId`/`auth_id` resolved once). A `LET` is scoped to its transaction,
/// so every transaction carrying any of `body` repeats the whole preamble —
/// which is also why the preamble is kept apart from the body instead of
/// living at the front of one flat statement list.
#[derive(Debug, Default, PartialEq)]
pub struct DeltaStatements {
    /// Index of the delta in the batch's input slice.
    pub delta: usize,
    pub preamble: Vec<String>,
    /// `fromN` → the `_00_query` record KEY (bound as a string; the SQL wraps
    /// it in `type::record('_00_query', $fromN)`).
    pub bindings: Vec<(String, String)>,
    pub body: Vec<String>,
    /// A full publish opens with `DELETE $from->list_ref`, so re-running it
    /// converges however much of it already landed. That is what makes it
    /// safe to spread across several transactions; an incremental delta has
    /// no such guard (the `RELATE`s are bare, there is no unique index on
    /// `in, out`) and must commit whole or not at all.
    pub idempotent: bool,
    pub created: u64,
    pub updated: u64,
    pub deleted: u64,
}

/// The aggregated edge-write statements for a batch of deltas, one group per
/// delta that had anything to write.
#[derive(Debug, Default, PartialEq)]
pub struct EdgeBatch {
    pub deltas: Vec<DeltaStatements>,
}

impl EdgeBatch {
    pub fn is_empty(&self) -> bool {
        self.deltas.iter().all(|d| d.body.is_empty())
    }

    /// Every statement in execution order, preambles included — the shape a
    /// single-transaction publish has.
    pub fn statements(&self) -> Vec<String> {
        self.deltas
            .iter()
            .flat_map(|d| d.preamble.iter().chain(d.body.iter()).cloned())
            .collect()
    }

    pub fn bindings(&self) -> Vec<(String, String)> {
        self.deltas
            .iter()
            .flat_map(|d| d.bindings.iter().cloned())
            .collect()
    }

    pub fn created(&self) -> u64 {
        self.deltas.iter().map(|d| d.created).sum()
    }

    pub fn updated(&self) -> u64 {
        self.deltas.iter().map(|d| d.updated).sum()
    }

    pub fn deleted(&self) -> u64 {
        self.deltas.iter().map(|d| d.deleted).sum()
    }
}

/// Structural record-id check (`table:key`, both non-empty). Replaces the
/// former `RecordId::parse_simple` guard — the SDK isn't available in the core.
fn is_valid_record_id(id: &str) -> bool {
    matches!(id.split_once(':'), Some((t, k)) if !t.is_empty() && !k.is_empty())
}

/// The `_00_query` incantation record id (`_00_query:<key>`) for a view id.
pub fn format_incantation_id(id: &str) -> String {
    let raw = id.rsplit(':').next().unwrap_or(id);
    format!("_00_query:{}", raw)
}

/// The incantation KEY (`<key>` of `_00_query:<key>`) — what gets bound.
pub(crate) fn incantation_key(id: &str) -> String {
    id.rsplit(':').next().unwrap_or(id).to_string()
}

/// Build the `_00_list_ref` edge-write statements for a batch of deltas. PURE.
/// Each delta binds its `_00_query` key as `$from{idx}` (unique across the
/// batch); the SQL references `type::record('_00_query', $from{idx})`.
/// Whether a delta carries anything the edge writer would put in a
/// transaction. Mirrors the skip at the top of [`build_edge_batch`].
pub fn delta_has_edges(delta: &ViewDelta) -> bool {
    !(delta.additions.is_empty()
        && delta.updates.is_empty()
        && delta.removals.is_empty()
        && delta.subquery_items.is_empty())
}

/// The `_00_query.state` a registration should write for its initial delta.
///
/// `materializing` when the delta will reach the flusher (which flips the row
/// to `ready` in the same transaction as the edges); `ready` when there is
/// nothing to publish, because a skipped delta would otherwise leave the row
/// saying `materializing` forever and the client would never trust its empty
/// result.
pub fn publish_state_for(delta: Option<&ViewDelta>) -> &'static str {
    match delta {
        Some(d) if delta_has_edges(d) => "materializing",
        _ => "ready",
    }
}

pub fn build_edge_batch(
    deltas: &[&ViewDelta],
    mode: RefMode,
    versions: &impl RecordVersions,
) -> EdgeBatch {
    build_edge_batch_from(deltas, mode, versions, EdgeWalk::Row)
}

/// Where a statement starts to find the edge between a view and a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EdgeWalk {
    /// `row<-edge`: the views the row is in. The fast way in a big view.
    Row,
    /// `view->edge`: only the view's own edges, read once per delta. For a row
    /// that also hangs in an old view by an edge the database cannot read
    /// ([`is_unreadable`]): from the row, that edge refuses every write about
    /// the row, in every view of the user.
    View,
}

fn build_edge_batch_from(
    deltas: &[&ViewDelta],
    mode: RefMode,
    versions: &impl RecordVersions,
    walk: EdgeWalk,
) -> EdgeBatch {
    let mut batch = EdgeBatch::default();

    // A row's version bump is written once per view: by the LAST delta of
    // that view in the batch that bumps it. Every bump in a batch sets the
    // same version (`versions` has one per key), so an earlier one is either
    // rewritten by the last or undone by a removal in between, and a removal
    // followed by a re-add writes the version in its `RELATE`. A publication
    // round carries the deltas of many ingests, and a title being edited
    // bumps the thread in every view holding it on every fold: transactions
    // of 500 statements repeating the same bumps took 5-7 s each on
    // threads-e2e (canary.348), and the queue fell 9,000 operations and 100 s
    // behind while the DB answered other queries fast. The superseded delta
    // writes nothing for that row
    // and is not retried for it; the delta carrying the bump is, with a
    // version at least as new.
    let mut last_bump: HashMap<String, HashMap<&str, usize>> = HashMap::new();
    for (idx, delta) in deltas.iter().enumerate() {
        let bumps = last_bump.entry(ssp::canonical_query_id(&delta.query_id)).or_default();
        let subquery = delta.subquery_items.iter().filter(|i| i.op == SubqueryOp::Update).map(|i| &i.id);
        for id in delta.updates.iter().chain(subquery) {
            bumps.insert(id.as_str(), idx);
        }
    }

    for (idx, delta) in deltas.iter().enumerate() {
        let view_bumps = &last_bump[&ssp::canonical_query_id(&delta.query_id)];
        let superseded = |id: &str| view_bumps.get(id).is_some_and(|&last| last != idx);
        let mut group = DeltaStatements {
            delta: idx,
            idempotent: delta.initial || (delta.additions.is_empty()
                && delta.removals.is_empty()
                && delta.subquery_items.iter().all(|i| i.op == SubqueryOp::Update)),
            ..Default::default()
        };
        // Empty full snapshots still delete stale memberships. Skip only empty
        // incremental deltas. A delta that changes ONLY subquery
        // children (a comment added to a thread already in the view — the
        // parent's membership is unchanged) still carries `subquery_items` that
        // must become `_00_list_ref` edges, so it must NOT be skipped. Skipping
        // it (the old behavior) is why reverse-link children like comments never
        // synced while forward links, whose delta also carried a parent
        // addition/content-update, worked.
        if !delta.initial && !delta_has_edges(delta) {
            continue;
        }

        let incantation_id = format_incantation_id(&delta.query_id);
        let list_ref = tables::list_ref_table(mode, &delta.auth_id);

        if !is_valid_record_id(&incantation_id) {
            error!(incantation_id = %incantation_id, "Invalid incantation ID format - skipping view");
            continue;
        }

        // RELATE/DELETE only accept a record id or a PARAM as the graph
        // endpoint (not a `type::record(...)` expression). So bind the key as a
        // string and `LET $fromN` to the record inside the transaction; every
        // statement then references `$fromN` exactly as the original
        // RecordId-bound code did — but nothing SDK-specific crosses the port.
        let bn = format!("from{}", idx);
        let from = format!("${bn}");
        group
            .preamble
            .push(format!("LET ${bn} = type::record('_00_query', ${bn}key)"));
        group
            .bindings
            .push((format!("{bn}key"), incantation_key(&delta.query_id)));
        // The edges between this view and a row, as a list of edge ids.
        let edges_of = |row: &str| match walk {
            EdgeWalk::Row => format!("(SELECT VALUE id FROM {row}<-{list_ref} WHERE in = {from})"),
            EdgeWalk::View => format!("($edges{idx}[<string>{row}] ?? [])"),
        };
        let edge_of = |row: &str| match walk {
            EdgeWalk::Row => format!("(SELECT VALUE id FROM {row}<-{list_ref} WHERE in = {from} LIMIT 1)[0]"),
            EdgeWalk::View => format!("{}[0]", edges_of(row)),
        };
        // A full publish starts by deleting the view's edges, so there is
        // nothing to look up.
        if walk == EdgeWalk::View && !delta.initial {
            let children = delta.subquery_items.iter().flat_map(|i| [i.id.as_str(), i.parent_key.as_str()]);
            let rows: std::collections::BTreeSet<&str> = delta.updates.iter().chain(&delta.removals).map(String::as_str)
                .chain(children).filter(|id| is_valid_record_id(id)).collect();
            if !rows.is_empty() {
                group.preamble.push(format!(
                    "LET $edges{idx} = object::from_entries((SELECT VALUE [<string>out, ids] FROM \
                     (SELECT out, array::group(id) AS ids FROM {from}->{list_ref} WHERE out IN [{}] GROUP BY out)))",
                    rows.into_iter().collect::<Vec<_>>().join(", ")));
            }
        }

        // The view's `clientId`/`auth_id`, resolved ONCE per delta. Every
        // `RELATE` used to carry two `(SELECT VALUE … FROM $from LIMIT 1)[0]`
        // subselects of its own, so a cold publish of a 3,861-row view sent
        // 7,722 subselects in a single transaction and SurrealDB stalled for
        // minutes under it — long enough for other registrations to 500 on
        // "Transaction conflict: Resource busy" and for view heartbeats to be
        // lost (whitepawn, 2026-09-08).
        let meta = format!("LET $cid{idx} = (SELECT VALUE clientId FROM {from} LIMIT 1)[0]");
        let auth = format!("LET $aid{idx} = (SELECT VALUE auth_id FROM {from} LIMIT 1)[0]");
        let (cid, aid) = (format!("$cid{idx}"), format!("$aid{idx}"));
        // Every `RELATE` writes nothing once the view's `_00_query` row is
        // gone (`$cid` NONE). The TTL sweep deletes the row before this node
        // hears of it, and the queue still holds the view's deltas meanwhile:
        // a NONE `clientId` (a `TYPE string` field) failed the whole
        // transaction, every other view in it with it, and the batch was
        // bisected one round trip at a time under the publication gate. After
        // a long e2e run, with hundreds of views expiring, that held the gate
        // for minutes, and every registration waited behind it.
        let mut relates = false;
        let relate = |statement: String| format!("IF {cid} != NONE {{ {statement} }}");

        // On the shared anon table an edge's `clientId` is read again after
        // the write: every signed-out client filters its LIVE to the sockets
        // it has had (`listRefLive` in both client cores). A view keeps its
        // edges across a reconnect but takes the new socket's id when it
        // re-registers, so a version bump restamps the edge with the id its
        // view holds now. Otherwise an edge would name the socket that created
        // it for as long as it lived, and a client that no longer counts that
        // socket would stop hearing the row change. On a per-user table the
        // client filters too, but only while it can name every socket it had
        // (it hears the table unfiltered otherwise, which the anon table is
        // too big for), so these skip the extra lookup. `?? clientId` keeps the
        // old stamp when the view row has none: the field is `TYPE string`,
        // and a NONE would fail the whole transaction where a version-only
        // bump never could.
        let restamp = delta.auth_id == ssp_protocol::ANON_AUTH_ID;
        let stamp = if restamp { format!(", clientId = {cid} ?? clientId") } else { String::new() };

        // A full publish REPLACES the row's edges. Registration, repair and
        // subscriber-attach all snapshot the whole membership, and the
        // `RELATE`s below are bare (no unique index on `in, out`), so
        // publishing over edges that already exist - orphans left by a
        // scheduler restart, a view the sweep half-reclaimed, a stranded
        // repair - used to duplicate every row. The unfiltered graph delete is
        // the form the unregister and TTL paths already rely on.
        if delta.initial {
            group
                .body
                .push(format!("DELETE {from}->{list_ref}", from = from, list_ref = list_ref));
        }

        // Additions (Created). Several rows go out as one `INSERT RELATION`; a
        // lone one keeps the plain `RELATE`. A row that children of this same
        // delta hang off gets a known id, so they can name it without a
        // lookup each.
        let bulk = delta.additions.len() + delta.subquery_items.iter().filter(|i| i.op == SubqueryOp::Add).count() > 1;
        let parents: HashSet<&str> = if bulk {
            delta.subquery_items.iter().filter(|i| i.op == SubqueryOp::Add).map(|i| i.parent_key.as_str()).collect()
        } else { HashSet::new() };
        let nonce = if parents.is_empty() { String::new() } else { edge_nonce() };
        let mut known: HashMap<&str, String> = HashMap::new();
        let mut inserts = EdgeInserts::default();
        for id in &delta.additions {
            if !is_valid_record_id(id) {
                error!(target: "ssp::edges", record_id = %id, view_id = %delta.query_id, "Invalid record ID - skipping edge create");
                continue;
            }
            let version = versions.version_of(id);
            group.created += 1;
            if bulk {
                relates = true;
                let mut edge = String::new();
                if parents.contains(id.as_str()) && !known.contains_key(id.as_str()) {
                    let key = format!("e{}x{nonce}", known.len());
                    edge = format!(", id: '{key}'");
                    known.insert(id.as_str(), key);
                }
                inserts.rows.push(format!("{{ in: {from}, out: {id}, version: {version}, clientId: {cid}, auth_id: {aid}{edge} }}"));
            } else {
                relates = true;
                group.body.push(relate(format!(
                    "RELATE {from}->{list_ref}->{out} SET version = {version}, clientId = {cid}, auth_id = {aid}",
                    from = from, list_ref = list_ref, out = id, version = version, cid = cid, aid = aid,
                )));
            }
        }
        inserts.flush(&mut group.body, &cid, &list_ref);

        // Updates (Updated)
        for id in &delta.updates {
            if !is_valid_record_id(id) {
                error!(target: "ssp::edges", record_id = %id, view_id = %delta.query_id, "Invalid record ID - skipping edge update");
                continue;
            }
            if superseded(id) {
                continue;
            }
            let version = versions.version_of(id);
            group.updated += 1;
            group.body.push(format!(
                "UPDATE {edges} SET version = {version}{stamp} RETURN NONE",
                edges = edges_of(id),
                version = version,
                stamp = stamp,
            ));
        }

        // Removals (Deleted)
        for id in &delta.removals {
            if !is_valid_record_id(id) {
                error!(target: "ssp::edges", record_id = %id, view_id = %delta.query_id, "Invalid record ID - skipping edge delete");
                continue;
            }
            group.deleted += 1;
            // Resolve the edge through the graph index, then delete by id.
            // `DELETE $from->edge WHERE out = x` (a filtered graph-path
            // delete) fails on SurrealDB 3.0.x with "Cannot execute DELETE
            // statement using value: NONE": every eviction from a full
            // window (`ORDER BY … LIMIT 30` with a 31st row) failed its whole
            // edge transaction, so the client never saw its own new message in
            // that view and dropped it after the settled-write grace. The
            // unfiltered `DELETE $from->edge` still works and is used as-is
            // by the unregister and TTL paths.
            //
            // Walked from the ROW, not from the view: `$from->edge WHERE out =
            // x` reads every edge of the view to find one, so emptying a view
            // of N rows cost N x N edge reads. A 5,000-row view took 171 ms
            // per removal that way and 0.9 ms this way (SurrealDB 3.1.5), and
            // deleting a 3,728-game database stalled publication for minutes
            // (whitepawn, 2026-09-16). `x<-edge` holds only the views x is in.
            // Same for the version updates and subquery children below, unless
            // the row cannot be walked ([`EdgeWalk::View`]).
            group.body.push(format!("DELETE {}", edges_of(id)));
        }

        // Subquery child edges. Processed AFTER main records so parent
        // list_ref entries exist in the same transaction.
        for item in &delta.subquery_items {
            if !is_valid_record_id(&item.id) {
                error!(target: "ssp::edges", record_id = %item.id, view_id = %delta.query_id, "Invalid subquery record ID - skipping");
                continue;
            }
            if item.op != SubqueryOp::Add { inserts.flush(&mut group.body, &cid, &list_ref); }
            match item.op {
                SubqueryOp::Add if bulk => {
                    let version = versions.version_of(&item.id);
                    group.created += 1;
                    relates = true;
                    let parent = match known.get(item.parent_key.as_str()) {
                        Some(key) => format!("type::record('{list_ref}', '{key}')"),
                        None => edge_of(&item.parent_key),
                    };
                    let mut edge = String::new();
                    if parents.contains(item.id.as_str()) && !known.contains_key(item.id.as_str()) {
                        let key = format!("e{}x{nonce}", known.len());
                        edge = format!(", id: '{key}'");
                        known.insert(item.id.as_str(), key);
                    }
                    inserts.rows.push(format!(
                        "{{ in: {from}, out: {}, version: {version}, clientId: {cid}, auth_id: {aid}, parent: {parent}, parent_rel: '{}'{edge} }}",
                        item.id, item.alias,
                    ));
                }
                SubqueryOp::Add => {
                    let version = versions.version_of(&item.id);
                    group.created += 1;
                    relates = true;
                    group.body.push(relate(format!(
                        "RELATE {from}->{list_ref}->{id} SET \
                         version = {version}, \
                         clientId = {cid}, \
                         auth_id = {aid}, \
                         parent = {parent}, \
                         parent_rel = '{alias}'",
                        from = from, list_ref = list_ref, id = item.id, cid = cid, aid = aid,
                        version = version, parent = edge_of(&item.parent_key), alias = item.alias,
                    )));
                }
                SubqueryOp::Update => {
                    if superseded(&item.id) {
                        continue;
                    }
                    let version = versions.version_of(&item.id);
                    group.updated += 1;
                    group.body.push(format!(
                        "UPDATE {edges} SET version = {version}{stamp} RETURN NONE",
                        edges = edges_of(&item.id), version = version, stamp = stamp,
                    ));
                }
                SubqueryOp::Remove => {
                    group.deleted += 1;
                    // Same subquery form as the primary removal above (see
                    // the note there).
                    group.body.push(format!("DELETE {}", edges_of(&item.id)));
                }
            }
        }

        inserts.flush(&mut group.body, &cid, &list_ref);

        let mut seen_updates = HashSet::new();
        group.body.retain(|statement| !statement.starts_with("UPDATE ") || seen_updates.insert(statement.clone()));
        group.updated = seen_updates.len() as u64;

        // The edges of a full publish are now in this transaction; say so on
        // the row in the LAST one, so a client can never read `ready` with
        // edges still in flight (or the edges with the row still
        // `materializing`). Incremental deltas leave `state` alone.
        if delta.initial {
            group
                .body
                .push(format!("UPDATE {from} SET state = 'ready'", from = from));
        }

        // Only a body with a `RELATE` in it needs the view's metadata, and an
        // anon body that restamps an edge needs its `clientId`.
        if relates || (restamp && group.updated > 0) {
            group.preamble.push(meta);
        }
        if relates {
            group.preamble.push(auth);
        }

        batch.deltas.push(group);
    }

    batch
}

/// Rows one `INSERT RELATION` carries. A transaction still holds at most
/// [`MAX_TX_STATEMENTS`] rows; this only keeps a single statement readable.
const EDGE_INSERT_ROWS: usize = 100;

/// How many edge writes a statement stands for: the rows of an
/// `INSERT RELATION`, 1 for everything else. [`plan_transactions`] caps a
/// transaction by this, not by the number of statements.
fn statement_rows(statement: &str) -> usize {
    if statement.contains("INSERT RELATION INTO ") { statement.matches("{ in: ").count().max(1) } else { 1 }
}

/// Edges to add, written together. One `RELATE` per row costs SurrealDB about
/// 1.7 ms each (every one resolves the target table, its fields and
/// permissions again); the same rows in one `INSERT RELATION` cost about
/// 0.2 ms each. 300 rows with a child each: 1040 ms against 115 ms
/// (SurrealDB 4.0.1), and the publisher is held for all of it.
#[derive(Default)]
struct EdgeInserts { rows: Vec<String> }
impl EdgeInserts {
    fn flush(&mut self, body: &mut Vec<String>, cid: &str, list_ref: &str) {
        for rows in self.rows.chunks(EDGE_INSERT_ROWS) {
            body.push(format!("IF {cid} != NONE {{ INSERT RELATION INTO {list_ref} [{}] RETURN NONE }}", rows.join(", ")));
        }
        self.rows.clear();
    }
}

/// A key part no other publish uses, for edges whose children name them as
/// `parent` in the same publish.
fn edge_nonce() -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    format!("{:x}x{:x}", crate::now_epoch_ms(), NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

/// Statements per transaction when a batch is published.
///
/// One `_00_query` row's full membership can be thousands of `RELATE`s; as a
/// single transaction that is minutes of SurrealDB holding write intents over
/// `_00_list_ref_*`, which is what took whitepawn's database down on
/// 2026-09-08. Chunked, the same publish lands progressively — the client
/// applies any non-empty edge set — and every other writer gets the lock back
/// between chunks.
pub const MAX_TX_STATEMENTS: usize = 500;

/// One transaction of a planned publish.
#[derive(Debug, PartialEq)]
pub struct PlannedTx {
    pub sql: String,
    pub bindings: Vec<(String, String)>,
    /// Indices (into the batch's input deltas) this transaction carries. A
    /// delta split across several transactions appears in each of them.
    pub deltas: Vec<usize>,
}

/// Split a batch into transactions of at most `max_statements` statements.
///
/// Whole deltas are packed together while they fit. A delta too big for one
/// transaction is split only when replay is safe: a full publish (which opens
/// with `DELETE $from->list_ref`) or version-only updates. Incremental
/// membership changes stay atomic because replaying half could duplicate edges.
pub fn plan_transactions(batch: &EdgeBatch, max_statements: usize) -> Vec<PlannedTx> {
    let cap = max_statements.max(1);
    let mut planned = Vec::new();
    let mut open = OpenTx::default();

    for group in &batch.deltas {
        let mut rest = group.body.as_slice();
        while !rest.is_empty() {
            let room = cap.saturating_sub(open.rows + group.preamble.len());
            let (mut take, mut rows) = (0, 0);
            for statement in rest {
                let more = statement_rows(statement);
                if group.idempotent && rows + more > room { break; }
                take += 1;
                rows += more;
            }
            if take == 0 || rows > room {
                // Does not fit: flush what is open and try again on an empty
                // transaction. If nothing is open it cannot fit anywhere, so
                // it rides oversized rather than looping forever.
                if let Some(tx) = open.close() {
                    planned.push(tx);
                    continue;
                }
                let alone = if group.idempotent { 1 } else { rest.len() };
                open.push(group, &rest[..alone]);
                rest = &rest[alone..];
                continue;
            }
            open.push(group, &rest[..take]);
            rest = &rest[take..];
        }
    }
    planned.extend(open.close());
    planned
}

/// A transaction under construction in [`plan_transactions`].
#[derive(Default)]
struct OpenTx {
    statements: Vec<String>,
    rows: usize,
    bindings: Vec<(String, String)>,
    deltas: Vec<usize>,
}

impl OpenTx {
    fn push(&mut self, group: &DeltaStatements, body: &[String]) {
        if self.deltas.last() != Some(&group.delta) {
            self.statements.extend(group.preamble.iter().cloned());
            self.rows += group.preamble.len();
            self.bindings.extend(group.bindings.iter().cloned());
            self.deltas.push(group.delta);
        }
        self.rows += body.iter().map(|s| statement_rows(s)).sum::<usize>();
        self.statements.extend(body.iter().cloned());
    }

    fn close(&mut self) -> Option<PlannedTx> {
        let sql = wrap_in_transaction(&std::mem::take(&mut self.statements))?;
        self.rows = 0;
        Some(PlannedTx {
            sql,
            bindings: std::mem::take(&mut self.bindings),
            deltas: std::mem::take(&mut self.deltas),
        })
    }
}

/// Wrap edge statements in a single SurrealDB transaction. `None` when there is
/// nothing to write (so the caller skips the round-trip entirely).
pub fn wrap_in_transaction(statements: &[String]) -> Option<String> {
    if statements.is_empty() {
        return None;
    }
    Some(format!(
        "BEGIN TRANSACTION;\n{};\nCOMMIT TRANSACTION;",
        statements.join(";\n")
    ))
}

/// Rounds a batch's leftovers ride at the front of the very next window
/// before they are PARKED and retried on a slower cadence (see
/// [`run_edge_update_service`]). Nothing is ever dropped.
pub const MAX_EDGE_CARRY: u32 = 5;

/// How long a parked set waits between retries. Long enough that a schema
/// apply or a stuck transaction on `_00_list_ref` has moved on, short enough
/// that the clients waiting on those views notice nothing worse than a slow
/// round trip. Expressed in flush windows at runtime (see
/// [`parked_retry_every`]) so the loop stays free of wall-clock reads, which
/// the Durable Object build does not have.
pub const PARKED_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// [`PARKED_RETRY_INTERVAL`] in flush windows of `window`. A zero window
/// (flush on every push) counts flushes instead.
pub fn parked_retry_every(window: Duration) -> u32 {
    if window.is_zero() {
        return 50;
    }
    let windows = PARKED_RETRY_INTERVAL.as_millis() / window.as_millis().max(1);
    (windows as u32).max(1)
}

/// Build + execute the aggregated edge transaction for a batch of deltas
/// through the [`Db`] port, and NEVER silently drop them.
///
/// Returns the deltas that could not be written. The transaction is retried
/// through [`query_retrying`] (SurrealDB's optimistic conflicts are the
/// ordinary case on these rows: the TTL sweep, the view metrics and client
/// heartbeats all write `_00_query` / `_00_list_ref_*`); once the budget is
/// out the batch is split in halves and each half retried on its own, so one
/// poisoned statement cannot take the other 4095 down with it. A single delta
/// that still fails is returned to the caller, logged with its view.
///
/// Before this, a failed transaction was one `error!` and the deltas were
/// gone: the clients subscribed to those views never received the row (a
/// message, a call's `accepted`) until something re-materialized the view,
/// which in practice was a reload.
pub async fn write_deltas_resilient(
    db: &dyn Db,
    deltas: Vec<ViewDelta>,
    circuit: &Circuit,
    mode: RefMode,
    telemetry: &dyn Telemetry,
) -> Vec<ViewDelta> {
    write_deltas_with_versions(db, deltas, &CircuitVersions(circuit), mode, telemetry).await.0
}

async fn write_deltas_with_versions(
    db: &dyn Db,
    deltas: Vec<ViewDelta>,
    versions: &(impl RecordVersions + Sync),
    mode: RefMode,
    telemetry: &dyn Telemetry,
) -> Unwritten {
    let positions = (0..deltas.len()).collect();
    let mut failures = HashMap::new();
    let failed = write_delta_positions(db, &deltas, positions, versions, mode, telemetry,
        EdgeWalk::Row, &mut HashSet::new(), &mut failures).await;
    let mut slots: Vec<Option<ViewDelta>> = deltas.into_iter().map(Some).collect();
    (failed.into_iter().filter_map(|p| slots[p].take()).collect(), failures)
}

/// [`write_deltas_with_versions`] over positions into `all`, which must be in
/// publication order. Returns the positions that were not written, ascending.
///
/// Deltas of one view never land out of order. Once a view's delta fails
/// (`poisoned`), its later deltas are returned without being attempted: one
/// publication round carries many ingests' deltas, and letting a later
/// removal land while the addition before it waits for a retry would bring
/// the edge back when that retry succeeds.
///
/// A delta that still fails once isolated records why in `failures`, under
/// its canonical view id.
#[allow(clippy::too_many_arguments)]
async fn write_delta_positions(
    db: &dyn Db,
    all: &[ViewDelta],
    positions: Vec<usize>,
    versions: &(impl RecordVersions + Sync),
    mode: RefMode,
    telemetry: &dyn Telemetry,
    walk: EdgeWalk,
    poisoned: &mut HashSet<String>,
    failures: &mut HashMap<String, WriteFailure>,
) -> Vec<usize> {
    let view = |p: usize| ssp::canonical_query_id(&all[p].query_id);
    let (mut held, positions): (Vec<usize>, Vec<usize>) =
        positions.into_iter().partition(|&p| poisoned.contains(&view(p)));
    if positions.is_empty() {
        return held;
    }
    let refs: Vec<&ViewDelta> = positions.iter().map(|&p| &all[p]).collect();
    let batch = build_edge_batch_from(&refs, mode, versions, walk);
    if batch.is_empty() {
        return held;
    }
    let op_count: usize = batch.deltas.iter().map(|d| d.body.len()).sum();

    debug!(
        created = batch.created(),
        updated = batch.updated(),
        deleted = batch.deleted(),
        views = refs.len(),
        "Processing edge operations"
    );

    // Run the planned transactions in order. A delta whose transaction failed
    // is not carried into the ones after it: for a split publish those hold
    // the rest of the same membership, and replaying them over a retry that
    // has already re-published it would duplicate every edge. Nor is any later
    // delta of a view that has failed.
    let mut failed: HashSet<usize> = HashSet::new();
    let mut error: Option<DbError> = None;
    for plan in plan_transactions(&batch, MAX_TX_STATEMENTS) {
        if plan.deltas.iter().any(|&d| failed.contains(&d) || poisoned.contains(&view(positions[d]))) {
            poisoned.extend(plan.deltas.iter().map(|&d| view(positions[d])));
            failed.extend(plan.deltas);
            continue;
        }
        let binds: Vec<(&str, Value)> = plan
            .bindings
            .iter()
            .map(|(name, key)| (name.as_str(), json!(key)))
            .collect();
        let started = web_time::Instant::now();
        let outcome = query_retrying(db, &plan.sql, &binds).await;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        telemetry.histogram_ms("edge_transaction", elapsed_ms);
        if let Err(e) = outcome {
            telemetry.counter("edge_publish_failures", 1);
            warn!(target: "ssp::edges", view_id = %refs[plan.deltas[0]].query_id,
                elapsed_ms, statement_bytes = plan.sql.len(), operations = op_count,
                "Edge transaction failed; publication remains pending");
            error = Some(e);
            poisoned.extend(plan.deltas.iter().map(|&d| view(positions[d])));
            failed.extend(plan.deltas);
        }
    }

    let landed: u64 = batch
        .deltas
        .iter()
        .filter(|d| !failed.contains(&d.delta))
        .map(|d| d.created + d.updated + d.deleted)
        .sum();
    telemetry.counter("edge_operations", landed);

    let Some(e) = error else {
        debug!(target: "ssp::edges", operations = op_count, "Edge update transaction completed");
        return held;
    };

    // Only the deltas whose transaction failed (or that were held back behind
    // one) are retried; the rest are committed.
    let mut retry: Vec<usize> = failed.into_iter().map(|d| positions[d]).collect();
    retry.sort_unstable();

    // An unreadable edge on one of the rows: find the edges from the views
    // instead, which never reads it. All of them at once, a split first would
    // fail its way down to each row.
    if walk == EdgeWalk::Row && is_unreadable(&e.to_string()) {
        telemetry.counter("edge_batch_unreadable", 1);
        for &p in &retry {
            poisoned.remove(&view(p));
        }
        held.extend(Box::pin(write_delta_positions(db, all, retry, versions, mode, telemetry, EdgeWalk::View, poisoned, failures)).await);
        held.sort_unstable();
        return held;
    }

    if retry.len() > 1 {
        // Split on ANY error, not just a conflict: a statement that is wrong
        // (not merely contended) must be isolated, not retried as part of
        // everything else forever. The halves run in order and share
        // `poisoned`, so a view that fails again in the left half holds its
        // later deltas in the right one.
        telemetry.counter("edge_batch_split", 1);
        warn!(target: "ssp::edges", error = %e, views = retry.len(), operations = op_count, "Edge update transaction failed after retries; splitting the batch");
        for &p in &retry {
            poisoned.remove(&view(p));
        }
        let right = retry.split_off(retry.len() / 2);
        held.extend(Box::pin(write_delta_positions(db, all, retry, versions, mode, telemetry, walk, poisoned, failures)).await);
        held.extend(Box::pin(write_delta_positions(db, all, right, versions, mode, telemetry, walk, poisoned, failures)).await);
        held.sort_unstable();
        return held;
    }

    // A view the client has since released (TTL sweep, unsubscribe, a
    // boot-time re-registration of a row the sweep then removed) has no
    // `_00_query` record to relate from, so its deltas can never land and
    // nobody is waiting for them. Those are dropped here, deliberately,
    // instead of being carried forever.
    let failed_delta = &all[retry[0]];
    if view_is_gone(db, &failed_delta.query_id).await {
        telemetry.counter("edge_deltas_orphaned", 1);
        info!(target: "ssp::edges", view_id = %failed_delta.query_id, operations = op_count, "Edge delta dropped: its view is no longer registered");
        return held;
    }
    error!(target: "ssp::edges", error = %e, view_id = %failed_delta.query_id, operations = op_count, "Edge delta not written after retries");
    failures.insert(view(retry[0]), WriteFailure::of(&e));
    held.extend(retry);
    held.sort_unstable();
    held
}

/// Whether the `_00_query` record behind a view id is gone. Only a definite
/// "not there" answers true: a query error is no evidence either way, and the
/// caller then keeps carrying the delta.
async fn view_is_gone(db: &dyn Db, query_id: &str) -> bool {
    // The same key derivation the publish itself binds (`incantation_key`).
    // A prefix strip is not it: a view id spelled any other way resolved to a
    // record that cannot exist, so a delta whose transaction merely failed was
    // declared orphaned and dropped.
    let key = incantation_key(query_id);
    match db
        .query(
            "SELECT VALUE id FROM ONLY type::record('_00_query', $key)",
            &[("key", json!(key))],
        )
        .await
    {
        Ok(rows) => rows.first().map(|v| v.is_null()).unwrap_or(true),
        Err(e) => {
            debug!(target: "ssp::edges", error = %e, view_id = %query_id, "Could not check whether the view still exists; carrying its delta");
            false
        }
    }
}

/// Fire-and-forget form of [`write_deltas_resilient`] over borrowed deltas;
/// leftovers are counted and logged. Kept for the direct-write callers and
/// the existing tests.
pub async fn run_edge_writes(
    db: &dyn Db,
    deltas: &[&ViewDelta],
    circuit: &Circuit,
    mode: RefMode,
    telemetry: &dyn Telemetry,
) {
    let owned: Vec<ViewDelta> = deltas.iter().map(|d| (*d).clone()).collect();
    let left = write_deltas_resilient(db, owned, circuit, mode, telemetry).await;
    if !left.is_empty() {
        telemetry.counter("edge_deltas_dropped", left.len() as u64);
        error!(target: "ssp::edges", views = left.len(), "edge deltas dropped after retries");
    }
}

/// Pure buffer/size-cap state machine for the throttler.
#[derive(Default)]
pub struct Batcher {
    buf: Vec<ViewDelta>,
    max_batch: usize,
}

impl Batcher {
    pub fn new(max_batch: usize) -> Self {
        Self {
            buf: Vec::new(),
            max_batch,
        }
    }

    /// Buffer deltas. Returns `Some(batch)` to flush NOW if the buffer reached
    /// `max_batch` (`0` = no size cap).
    pub fn push(&mut self, deltas: Vec<ViewDelta>) -> Option<Vec<ViewDelta>> {
        self.buf.extend(deltas);
        if self.max_batch != 0 && self.buf.len() >= self.max_batch {
            Some(std::mem::take(&mut self.buf))
        } else {
            None
        }
    }

    /// Re-queue deltas a flush could not write, AHEAD of anything buffered
    /// since: a carried RELATE must land before a newer DELETE for the same
    /// view, or the edge would resurrect.
    pub fn push_front(&mut self, deltas: Vec<ViewDelta>) {
        if deltas.is_empty() {
            return;
        }
        let mut merged = deltas;
        merged.append(&mut self.buf);
        self.buf = merged;
    }

    /// Drain for a window-tick / shutdown flush. `None` when empty.
    pub fn take(&mut self) -> Option<Vec<ViewDelta>> {
        if self.buf.is_empty() {
            None
        } else {
            Some(std::mem::take(&mut self.buf))
        }
    }

    pub fn pending(&self) -> usize {
        self.buf.len()
    }
}

/// The flush boundary. The real impl ([`SurrealEdgeSink`]) writes to SurrealDB;
/// tests use a recording mock. `Send` bounds are cfg-gated: native tokio needs
/// `Send` futures, workers-rs DO futures are `!Send`.
/// `flush` returns the deltas it could NOT write; the service carries them
/// into the next window (see [`MAX_EDGE_CARRY`]).
#[cfg(not(target_arch = "wasm32"))]
pub trait EdgeSink: Send + Sync {
    fn flush(
        &self,
        deltas: Vec<ViewDelta>,
    ) -> impl std::future::Future<Output = Vec<ViewDelta>> + Send;
}
#[cfg(target_arch = "wasm32")]
pub trait EdgeSink {
    fn flush(&self, deltas: Vec<ViewDelta>) -> impl std::future::Future<Output = Vec<ViewDelta>>;
}

/// Drain `rx`, coalescing pushed delta batches and flushing them through
/// `sink` every `window` (or immediately when `window` is zero, or early once
/// `max_batch` is hit). The window is timed through the [`Scheduler`] port —
/// the loop is otherwise channel receives (`tokio::sync`), so it is portable.
pub async fn run_edge_update_service<S>(
    rx: mpsc::UnboundedReceiver<Vec<ViewDelta>>,
    sink: S,
    scheduler: Arc<dyn Scheduler>,
    window: Duration,
    max_batch: usize,
) where
    S: EdgeSink + 'static,
{
    let every = parked_retry_every(window);
    run_edge_update_service_with(rx, sink, scheduler, window, max_batch, every).await
}

/// [`run_edge_update_service`] with an explicit parked-retry cadence (in
/// flush windows). Public for tests, which want a short cadence at a short
/// window without waiting out [`PARKED_RETRY_INTERVAL`].
pub async fn run_edge_update_service_with<S>(
    mut rx: mpsc::UnboundedReceiver<Vec<ViewDelta>>,
    sink: S,
    scheduler: Arc<dyn Scheduler>,
    window: Duration,
    max_batch: usize,
    parked_retry_every: u32,
) where
    S: EdgeSink + 'static,
{
    let mut carry = CarryState::new(parked_retry_every);

    if window.is_zero() {
        let mut batcher = Batcher::new(0);
        while let Some(deltas) = rx.recv().await {
            carry.route(&mut batcher, deltas);
            carry.before_flush(&mut batcher);
            if let Some(ready) = batcher.take() {
                let left = sink.flush(ready).await;
                carry.absorb(&mut batcher, left);
            }
        }
        carry.drain_parked(&mut batcher);
        if let Some(remainder) = batcher.take() {
            sink.flush(remainder).await;
        }
        return;
    }

    let mut batcher = Batcher::new(max_batch);

    'windows: loop {
        // Pinned OUTSIDE the receive loop so a steady stream can't keep
        // restarting the window and starve the flush.
        let sleep_fut = scheduler.sleep(window);
        tokio::pin!(sleep_fut);

        loop {
            tokio::select! {
                maybe = rx.recv() => match maybe {
                    Some(deltas) => {
                        if let Some(ready) = carry.route(&mut batcher, deltas) {
                            let left = sink.flush(ready).await;
                            carry.absorb(&mut batcher, left);
                        }
                    }
                    None => {
                        // Shutdown: one last attempt at everything, parked
                        // included. Whatever still fails here is lost with
                        // the process, and the clients' TTL re-register is
                        // what heals that.
                        carry.drain_parked(&mut batcher);
                        if let Some(remainder) = batcher.take() {
                            sink.flush(remainder).await;
                        }
                        break 'windows;
                    }
                },
                _ = &mut sleep_fut => {
                    carry.before_flush(&mut batcher);
                    if let Some(batch) = batcher.take() {
                        let left = sink.flush(batch).await;
                        carry.absorb(&mut batcher, left);
                    }
                    continue 'windows;
                }
            }
        }
    }

    debug!("edge-update service stopped");
}

/// What the flush loop does with deltas a flush could not write.
///
/// Leftovers ride at the front of the next batch for [`MAX_EDGE_CARRY`]
/// consecutive rounds. A delta still failing after that is PARKED, not
/// dropped: it waits [`PARKED_RETRY_INTERVAL`] and is then pushed back to the
/// front of the batch, and so on until it lands. Before this, the sixth
/// failure dropped the delta for good, and every client subscribed to that
/// view waited on a membership edge that no longer existed anywhere: the
/// whitepawn 1.0.26 deploy's schema apply held `_00_list_ref` in a failed
/// transaction for a few windows, five views lost their edges, and their
/// clients sat on a loading screen until the 10-minute TTL re-register.
///
/// The one legitimate drop is a view that no longer exists; the sink decides
/// that (see `view_is_gone`), so it never reaches here as a leftover.
///
/// Ordering while parked: a view's edges are a stream (a RELATE must land
/// before the DELETE that follows it), so once a view has parked deltas, every
/// NEWER delta for that view is parked behind them too, and the whole run is
/// retried together, in order. Views that are not parked flow as normal, so
/// one stuck view never delays the others.
struct CarryState {
    /// Flush windows between retries of the parked set.
    retry_every: u32,
    /// Consecutive rounds the current leftovers have failed.
    carry_rounds: u32,
    /// Parked deltas, oldest first.
    parked: Vec<ViewDelta>,
    /// The views that own a parked delta (incoming deltas for these are
    /// appended to `parked`, not batched).
    parked_views: HashSet<String>,
    /// Windows elapsed since the parked set was last retried.
    windows_since_retry: u32,
    /// How many times the parked set has been retried (log/telemetry only).
    retries: u32,
}

impl CarryState {
    fn new(retry_every: u32) -> Self {
        Self {
            retry_every: retry_every.max(1),
            carry_rounds: 0,
            parked: Vec::new(),
            parked_views: HashSet::new(),
            windows_since_retry: 0,
            retries: 0,
        }
    }

    /// Route incoming deltas: views with parked deltas queue behind them,
    /// the rest go to the batcher. Returns a ready batch when the batcher's
    /// size cap trips.
    fn route(&mut self, batcher: &mut Batcher, deltas: Vec<ViewDelta>) -> Option<Vec<ViewDelta>> {
        if self.parked_views.is_empty() {
            return batcher.push(deltas);
        }
        let mut fresh = Vec::with_capacity(deltas.len());
        for d in deltas {
            if self.parked_views.contains(&d.query_id) {
                self.parked.push(d);
            } else {
                fresh.push(d);
            }
        }
        if fresh.is_empty() {
            None
        } else {
            batcher.push(fresh)
        }
    }

    /// Called once per window before the flush: when the parked set has waited
    /// long enough, it goes back to the FRONT of this window's batch.
    fn before_flush(&mut self, batcher: &mut Batcher) {
        if self.parked.is_empty() {
            return;
        }
        self.windows_since_retry += 1;
        if self.windows_since_retry < self.retry_every {
            return;
        }
        self.retries += 1;
        // Loud once a minute at the default cadence, quiet in between: a set
        // stuck for a long time should be visible, not fill the log.
        if self.retries % 12 == 1 {
            warn!(target: "ssp::edges", views = self.parked_views.len(), deltas = self.parked.len(), retry = self.retries, "retrying parked edge deltas");
        } else {
            debug!(target: "ssp::edges", views = self.parked_views.len(), deltas = self.parked.len(), retry = self.retries, "retrying parked edge deltas");
        }
        self.drain_parked(batcher);
    }

    /// Move every parked delta back to the front of the batch, unconditionally.
    fn drain_parked(&mut self, batcher: &mut Batcher) {
        if self.parked.is_empty() {
            return;
        }
        self.windows_since_retry = 0;
        self.parked_views.clear();
        let parked = std::mem::take(&mut self.parked);
        batcher.push_front(parked);
    }

    /// Take a flush's leftovers: carry them into the next round, or park them
    /// once they have failed [`MAX_EDGE_CARRY`] rounds in a row.
    fn absorb(&mut self, batcher: &mut Batcher, left: Vec<ViewDelta>) {
        if left.is_empty() {
            if self.carry_rounds > 0 && self.retries > 0 {
                debug!(target: "ssp::edges", retries = self.retries, "previously parked edge deltas landed");
            }
            self.carry_rounds = 0;
            return;
        }
        self.carry_rounds += 1;
        if self.carry_rounds <= MAX_EDGE_CARRY {
            debug!(target: "ssp::edges", views = left.len(), rounds = self.carry_rounds, "carrying unwritten edge deltas into the next window");
            batcher.push_front(left);
            return;
        }
        // Park: the next flushes proceed without these, and they come back at
        // the front of a batch every PARKED_RETRY_WINDOWS windows.
        self.carry_rounds = 0;
        self.windows_since_retry = 0;
        for d in &left {
            self.parked_views.insert(d.query_id.clone());
        }
        if self.retries == 0 {
            error!(
                target: "ssp::edges",
                views = self.parked_views.len(),
                deltas = left.len() + self.parked.len(),
                every_windows = self.retry_every,
                "edge deltas parked after carry rounds; they will be retried until they land"
            );
        } else {
            debug!(
                target: "ssp::edges",
                views = self.parked_views.len(),
                deltas = left.len() + self.parked.len(),
                retries = self.retries,
                "edge deltas parked again after a failed retry"
            );
        }
        // Oldest first: anything already parked stays ahead of this round's.
        self.parked.extend(left);
    }
}

/// Real [`EdgeSink`]: builds + writes the aggregated transaction via the
/// [`Db`] port, reading versions from the circuit.
pub struct SurrealEdgeSink {
    pub db: Arc<dyn Db>,
    pub processor: Arc<RwLock<Circuit>>,
    pub publication_gate: Arc<tokio::sync::Mutex<()>>,
    pub telemetry: Arc<dyn Telemetry>,
    pub mode: RefMode,
}

impl EdgeSink for SurrealEdgeSink {
    async fn flush(&self, deltas: Vec<ViewDelta>) -> Vec<ViewDelta> {
        write_deltas_unlocked(
            self.db.as_ref(),
            deltas,
            &self.processor,
            &self.publication_gate,
            self.mode,
            self.telemetry.as_ref(),
        )
        .await
        .0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ssp::circuit::{SubqueryDeltaItem, SubqueryOp, ViewDelta};

    struct ConstV(i64);
    impl RecordVersions for ConstV {
        fn version_of(&self, _key: &str) -> i64 {
            self.0
        }
    }

    fn delta(query_id: &str, auth_id: &str) -> ViewDelta {
        ViewDelta {
            query_id: query_id.to_string(),
            additions: vec![],
            removals: vec![],
            updates: vec![],
            row_count: 0,
            result_hash: String::new(),
            subquery_items: vec![],
            auth_id: auth_id.to_string(),
            initial: false,
        }
    }

    struct SlowDb { entered: tokio::sync::Notify, release: tokio::sync::Notify }
    #[async_trait::async_trait]
    impl Db for SlowDb {
        async fn query(&self, _: &str, _: &[(&str, Value)]) -> Result<Vec<Value>, DbError> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(vec![Value::Null])
        }
        async fn version(&self) -> Result<String, DbError> { Ok("test".into()) }
    }

    #[tokio::test]
    async fn stalled_publication_does_not_hold_the_ingest_circuit_lock() {
        let db = Arc::new(SlowDb { entered: tokio::sync::Notify::new(), release: tokio::sync::Notify::new() });
        let processor = Arc::new(RwLock::new(Circuit::new()));
        processor.write().await.add_query(ssp::operator::plan::QueryPlan { id: "abc".into(), root: ssp::operator::plan::OperatorPlan::Scan { table: "game".into() } }, None, None);
        let sink = SurrealEdgeSink { db: db.clone(), processor: processor.clone(), publication_gate: Arc::new(tokio::sync::Mutex::new(())), telemetry: Arc::new(crate::ports::NoopTelemetry), mode: RefMode::Single };
        let mut d = delta("abc", "user:a"); d.updates.push("game:1".into());
        let writer = tokio::spawn(async move { sink.flush(vec![d]).await });
        db.entered.notified().await;
        // The network call is still blocked. Before the fix this timed out.
        let mut circuit = tokio::time::timeout(Duration::from_millis(250), processor.write()).await.expect("publication blocked ingest");
        circuit.step(ssp::circuit::ChangeSet { changes: vec![ssp::circuit::Change::create("game", "game:1", json!({"id": "game:1"}))] });
        drop(circuit);
        db.release.notify_one();
        assert!(writer.await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cleanup_waits_for_publication_and_queued_detached_work_is_discarded() {
        let db = Arc::new(SlowDb { entered: tokio::sync::Notify::new(), release: tokio::sync::Notify::new() });
        let processor = Arc::new(RwLock::new(Circuit::new()));
        processor.write().await.add_query(ssp::operator::plan::QueryPlan { id: "abc".into(), root: ssp::operator::plan::OperatorPlan::Scan { table: "game".into() } }, None, None);
        let gate = Arc::new(tokio::sync::Mutex::new(()));
        let sink = Arc::new(SurrealEdgeSink { db: db.clone(), processor: processor.clone(), publication_gate: gate.clone(), telemetry: Arc::new(crate::ports::NoopTelemetry), mode: RefMode::Single });
        let mut d = delta("abc", "user:a"); d.initial = true; d.additions.push("game:1".into());
        let writer = { let sink = sink.clone(); let d = d.clone(); tokio::spawn(async move { sink.flush(vec![d]).await }) };
        db.entered.notified().await;
        assert!(tokio::time::timeout(Duration::from_millis(25), gate.lock()).await.is_err(), "cleanup must wait for in-flight publication");
        db.release.notify_one();
        assert!(writer.await.unwrap().is_empty());
        { let _cleanup = gate.lock().await; processor.write().await.detach_subscriber("abc"); }
        // SlowDb would block if queued work recreated the detached view's edges.
        let left = tokio::time::timeout(Duration::from_millis(250), sink.flush(vec![d])).await.expect("detached publication reached database");
        assert!(left.is_empty());
    }

    #[test]
    fn version_only_deltas_split_safely_and_deduplicate_updates() {
        let mut d = delta("abc", "user:a");
        d.updates = (0..600).map(|n| format!("game:{n}")).collect();
        d.updates.push("game:1".into());
        let batch = build_edge_batch(&[&d], RefMode::Single, &ConstV(2));
        assert_eq!(batch.deltas[0].body.len(), 600);
        let txs = plan_transactions(&batch, 100);
        assert!(txs.len() > 1);
        assert!(txs.iter().all(|t| t.sql.matches(";\n").count() <= 101));
        assert_eq!(txs.iter().map(|t| t.sql.matches("UPDATE ").count()).sum::<usize>(), 600);
    }

    fn bump(query_id: &str, id: &str) -> ViewDelta {
        let mut d = delta(query_id, "user:a");
        d.updates.push(id.into());
        d
    }

    #[test]
    fn a_rounds_repeated_bumps_of_a_row_write_it_once_per_view() {
        // A round carries many ingests' deltas; a title being edited bumps
        // its thread in every view on every fold.
        let mut first = bump("view:a", "thread:1");
        first.updates.push("thread:2".into());
        let round = [first, bump("view:b", "thread:1"), bump("_00_query:a", "thread:1"), bump("view:a", "thread:1")];
        let refs: Vec<&ViewDelta> = round.iter().collect();
        let batch = build_edge_batch(&refs, RefMode::Single, &ConstV(7));
        let updates: Vec<(usize, &String)> = batch.deltas.iter()
            .flat_map(|g| g.body.iter().map(move |s| (g.delta, s))).collect();
        assert_eq!(updates, vec![
            (0, &"UPDATE (SELECT VALUE id FROM thread:2<-_00_list_ref WHERE in = $from0) SET version = 7 RETURN NONE".to_string()),
            (1, &"UPDATE (SELECT VALUE id FROM thread:1<-_00_list_ref WHERE in = $from1) SET version = 7 RETURN NONE".to_string()),
            (3, &"UPDATE (SELECT VALUE id FROM thread:1<-_00_list_ref WHERE in = $from3) SET version = 7 RETURN NONE".to_string()),
        ], "view:a's thread:1 is bumped once, by its last delta (both spellings are one view); view:b keeps its own");
        assert_eq!(batch.updated(), 3);
        let txs = plan_transactions(&batch, MAX_TX_STATEMENTS);
        assert_eq!(txs.len(), 1);
        assert_eq!(txs[0].deltas, vec![0, 1, 3], "a delta with nothing left to write is not sent at all");
    }

    #[test]
    fn a_bump_superseded_across_a_removal_leaves_the_removal_in_force() {
        let mut removal = delta("view:a", "user:a");
        removal.removals.push("thread:1".into());
        let mut child = delta("view:a", "user:a");
        child.subquery_items.push(SubqueryDeltaItem {
            id: "thread:1".into(), parent_key: "user:1".into(), alias: "threads".into(), op: SubqueryOp::Update,
        });
        let round = [bump("view:a", "thread:1"), removal, child];
        let refs: Vec<&ViewDelta> = round.iter().collect();
        let statements = build_edge_batch(&refs, RefMode::Single, &ConstV(2)).statements();
        let body: Vec<&String> = statements.iter().filter(|s| !s.starts_with("LET ")).collect();
        assert_eq!(body, vec![
            "DELETE (SELECT VALUE id FROM thread:1<-_00_list_ref WHERE in = $from1)",
            "UPDATE (SELECT VALUE id FROM thread:1<-_00_list_ref WHERE in = $from2) SET version = 2 RETURN NONE",
        ], "the bump before the removal is dropped, the one after it (a no-op on a deleted edge) is kept");
    }

    #[tokio::test]
    async fn a_superseded_bump_is_not_retried_but_the_delta_carrying_it_is() {
        struct Fails;
        #[async_trait::async_trait]
        impl Db for Fails {
            async fn query(&self, _: &str, _: &[(&str, Value)]) -> Result<Vec<Value>, DbError> {
                Err(DbError::Query("Transaction conflict: Resource busy".into()))
            }
            async fn version(&self) -> Result<String, DbError> { Ok("test".into()) }
        }
        let (mut earlier, mut carrier) = (bump("view:a", "thread:1"), bump("view:a", "thread:1"));
        earlier.result_hash = "earlier".into();
        carrier.result_hash = "carrier".into();
        let left = write_deltas_with_versions(&Fails, vec![earlier, carrier], &ConstV(3), RefMode::Single,
            &crate::ports::NoopTelemetry).await.0;
        let held: Vec<&str> = left.iter().map(|d| d.result_hash.as_str()).collect();
        assert_eq!(held, vec!["carrier"]);
    }

    #[test]
    fn an_anon_version_bump_restamps_the_edge_with_its_views_current_client() {
        // A signed-out client's LIVE hears only edges naming one of its own
        // sockets. After a reconnect the view holds the new socket's id, and
        // an edge created before it would otherwise keep the old one forever.
        let mut d = delta("view:abc", ssp_protocol::ANON_AUTH_ID);
        d.updates = vec!["game:1".to_string()];
        d.subquery_items = vec![SubqueryDeltaItem {
            id: "move:1".to_string(),
            parent_key: "game:1".to_string(),
            alias: "moves".to_string(),
            op: SubqueryOp::Update,
        }];
        let b = build_edge_batch(&[&d], RefMode::Dedicated, &ConstV(4));
        let g = &b.deltas[0];
        assert_eq!(
            g.preamble,
            vec![
                "LET $from0 = type::record('_00_query', $from0key)".to_string(),
                "LET $cid0 = (SELECT VALUE clientId FROM $from0 LIMIT 1)[0]".to_string(),
            ],
            "the restamp needs the view's clientId and nothing else"
        );
        assert_eq!(
            g.body,
            vec![
                "UPDATE (SELECT VALUE id FROM game:1<-_00_list_ref_anon WHERE in = $from0) SET version = 4, clientId = $cid0 ?? clientId RETURN NONE",
                "UPDATE (SELECT VALUE id FROM move:1<-_00_list_ref_anon WHERE in = $from0) SET version = 4, clientId = $cid0 ?? clientId RETURN NONE",
            ]
        );
    }

    #[test]
    fn a_per_user_version_bump_skips_the_client_lookup() {
        // A client filters its per-user table by the sockets it had only while
        // it knows them all, so the stamp an edge was created with is enough;
        // the lookup would be a subselect per delta for nothing.
        let mut d = delta("view:abc", "user:a");
        d.updates = vec!["game:1".to_string()];
        let b = build_edge_batch(&[&d], RefMode::Dedicated, &ConstV(4));
        let g = &b.deltas[0];
        assert_eq!(g.preamble.len(), 1, "{:?}", g.preamble);
        assert_eq!(
            g.body,
            vec!["UPDATE (SELECT VALUE id FROM game:1<-_00_list_ref_user_a WHERE in = $from0) SET version = 4 RETURN NONE"]
        );
    }

    #[test]
    fn empty_delta_produces_nothing() {
        let d = delta("q:1", "user:a");
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(1));
        assert!(b.is_empty());
        assert!(b.bindings().is_empty());
    }

    #[test]
    fn initial_publish_replaces_existing_edges_and_marks_the_row_ready() {
        // A full publish (registration snapshot, repair, subscriber attach)
        // must be idempotent over whatever edges the row already has, and the
        // `ready` flip must ride in the same transaction as the edges.
        let mut d = delta("view:abc", "user:a");
        d.initial = true;
        d.additions = vec!["thread:1".to_string(), "thread:2".to_string()];
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(3));

        assert_eq!(b.created(), 2);
        assert_eq!(
            b.deltas[0].preamble[0],
            "LET $from0 = type::record('_00_query', $from0key)"
        );
        let body = &b.deltas[0].body;
        assert_eq!(body[0], "DELETE $from0->_00_list_ref", "delete-all precedes the inserts");
        assert_eq!(
            body[1],
            "IF $cid0 != NONE { INSERT RELATION INTO _00_list_ref [\
             { in: $from0, out: thread:1, version: 3, clientId: $cid0, auth_id: $aid0 }, \
             { in: $from0, out: thread:2, version: 3, clientId: $cid0, auth_id: $aid0 }] RETURN NONE }"
        );
        assert_eq!(
            body.last().unwrap(),
            "UPDATE $from0 SET state = 'ready'",
            "the row flips to ready after its edges, inside the same batch"
        );
        assert_eq!(body.len(), 3);
    }

    #[test]
    fn initial_publish_uses_the_per_user_table_in_dedicated_mode() {
        let mut d = delta("view:abc", "user:a");
        d.initial = true;
        d.additions = vec!["thread:1".to_string()];
        let b = build_edge_batch(&[&d], RefMode::Dedicated, &ConstV(1));
        assert_eq!(b.deltas[0].body[0], "DELETE $from0->_00_list_ref_user_a");
        assert_eq!(b.statements().last().unwrap(), "UPDATE $from0 SET state = 'ready'");
    }

    #[test]
    fn incremental_delta_neither_wipes_edges_nor_touches_state() {
        let mut d = delta("view:abc", "user:a");
        d.additions = vec!["thread:3".to_string()];
        d.removals = vec!["thread:1".to_string()];
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(1));
        assert!(
            b.statements().iter().all(|s| !s.starts_with("DELETE $from0->_00_list_ref")),
            "an increment must not delete the row's other edges: {:?}",
            b.statements()
        );
        assert!(
            b.statements().iter().all(|s| !s.contains("state")),
            "an increment must not rewrite state: {:?}",
            b.statements()
        );
    }

    #[test]
    fn publish_state_reflects_whether_the_flusher_will_see_the_delta() {
        // Nothing to publish: the row must be born `ready`, because the
        // flusher skips such a delta and would never flip it.
        assert_eq!(publish_state_for(None), "ready");
        let mut empty = delta("view:abc", "user:a");
        empty.initial = true;
        assert_eq!(publish_state_for(Some(&empty)), "ready");
        // Something to publish: `materializing` until the batch commits.
        let mut full = delta("view:abc", "user:a");
        full.initial = true;
        full.additions = vec!["thread:1".to_string()];
        assert_eq!(publish_state_for(Some(&full)), "materializing");
        // Subquery-only deltas reach the flusher too.
        let mut sub = delta("view:abc", "user:a");
        sub.subquery_items = vec![SubqueryDeltaItem {
            id: "comment:1".to_string(),
            parent_key: "thread:1".to_string(),
            alias: "comments".to_string(),
            op: SubqueryOp::Add,
        }];
        assert_eq!(publish_state_for(Some(&sub)), "materializing");
    }

    #[test]
    fn addition_binds_incantation_key_and_wraps_type_thing() {
        let mut d = delta("view:abc", "user:a");
        d.additions = vec!["user:x".to_string()];
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(7));

        assert_eq!(b.created(), 1);
        assert_eq!(
            b.bindings(),
            vec![("from0key".to_string(), "abc".to_string())]
        );
        // The preamble binds the incantation record and resolves the view's
        // metadata once; the RELATEs then reference those params.
        assert_eq!(
            b.deltas[0].preamble,
            vec![
                "LET $from0 = type::record('_00_query', $from0key)".to_string(),
                "LET $cid0 = (SELECT VALUE clientId FROM $from0 LIMIT 1)[0]".to_string(),
                "LET $aid0 = (SELECT VALUE auth_id FROM $from0 LIMIT 1)[0]".to_string(),
            ]
        );
        let stmt = &b.deltas[0].body[0];
        assert!(
            stmt.contains("RELATE $from0->_00_list_ref->user:x"),
            "{stmt}"
        );
        assert!(stmt.contains("version = 7"), "{stmt}");
        assert!(
            stmt.contains("clientId = $cid0, auth_id = $aid0"),
            "one resolved param per field, not a subselect per row: {stmt}"
        );
    }

    #[test]
    fn multiple_deltas_get_unique_bindings() {
        let mut d0 = delta("view:a", "user:1");
        d0.additions = vec!["t:1".to_string()];
        let mut d1 = delta("view:b", "user:2");
        d1.removals = vec!["t:2".to_string()];
        let b = build_edge_batch(&[&d0, &d1], RefMode::Single, &ConstV(1));
        assert_eq!(b.bindings().len(), 2);
        assert_eq!(b.bindings()[0], ("from0key".to_string(), "a".to_string()));
        assert_eq!(b.bindings()[1], ("from1key".to_string(), "b".to_string()));
        assert_eq!(b.created(), 1);
        assert_eq!(b.deleted(), 1);
    }

    #[test]
    fn removal_deletes_by_resolved_edge_id_not_by_filtered_graph_path() {
        // `DELETE $from->edge WHERE out = x` is rejected by SurrealDB 3.0.x
        // ("Cannot execute DELETE statement using value: NONE"); the removal
        // must resolve the edge id through the graph first.
        let mut d = delta("view:w", "user:a");
        d.removals = vec!["message:old".to_string()];
        d.subquery_items = vec![SubqueryDeltaItem {
            id: "child:gone".to_string(),
            parent_key: "parent:1".to_string(),
            alias: "kids".to_string(),
            op: SubqueryOp::Remove,
        }];
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(1));
        assert_eq!(b.deleted(), 2);
        let deletes: Vec<String> = b
            .statements()
            .into_iter()
            .filter(|s| s.starts_with("DELETE"))
            .collect();
        assert_eq!(deletes.len(), 2);
        assert_eq!(deletes[0], "DELETE (SELECT VALUE id FROM message:old<-_00_list_ref WHERE in = $from0)");
        assert_eq!(deletes[1], "DELETE (SELECT VALUE id FROM child:gone<-_00_list_ref WHERE in = $from0)");
        for stmt in deletes {
            assert!(
                !stmt.contains("DELETE $from0->"),
                "filtered graph-path delete must not be emitted: {stmt}"
            );
        }
    }

    #[test]
    fn subquery_add_references_parent_and_binds() {
        let mut d = delta("view:z", "user:9");
        d.additions = vec!["parent:1".to_string()];
        d.subquery_items = vec![SubqueryDeltaItem {
            id: "child:1".to_string(),
            parent_key: "parent:1".to_string(),
            alias: "kids".to_string(),
            op: SubqueryOp::Add,
        }];
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(1));
        // one primary + one subquery add
        assert_eq!(b.created(), 2);
        let stmts = b.statements();
        let sub = stmts.iter().find(|s| s.contains("child:1")).unwrap();
        assert!(sub.contains("parent_rel: 'kids'"), "{sub}");
        assert!(sub.contains("$from0"), "{sub}");
    }

    #[test]
    fn invalid_record_ids_skipped() {
        let mut d = delta("view:q", "user:a");
        d.additions = vec!["nocolon".to_string(), "ok:1".to_string()];
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(1));
        assert_eq!(b.created(), 1, "only the valid id produced an edge");
    }

    #[test]
    fn wrap_transaction_roundtrip() {
        assert_eq!(wrap_in_transaction(&[]), None);
        let q = wrap_in_transaction(&["A".into(), "B".into()]).unwrap();
        assert!(q.starts_with("BEGIN TRANSACTION;"));
        assert!(q.contains("A;\nB"));
        assert!(q.trim_end().ends_with("COMMIT TRANSACTION;"));
    }

    // ---- transaction planning ------------------------------------------

    #[test]
    fn a_batch_that_fits_stays_one_transaction() {
        let mut d = delta("view:abc", "user:a");
        d.initial = true;
        d.additions = vec!["thread:1".to_string(), "thread:2".to_string()];
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(1));
        let planned = plan_transactions(&b, MAX_TX_STATEMENTS);
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].deltas, vec![0]);
        assert_eq!(
            planned[0].sql,
            wrap_in_transaction(&b.statements()).unwrap(),
            "a batch under the cap is byte-for-byte the single-transaction form"
        );
    }

    #[test]
    fn a_big_publish_is_split_and_every_chunk_repeats_the_preamble() {
        let mut d = delta("view:abc", "user:a");
        d.initial = true;
        d.additions = (0..950).map(|i| format!("thread:{i}")).collect();
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(1));
        // 3 preamble + 950 rows in ten inserts + DELETE + state flip.
        let planned = plan_transactions(&b, 300);
        assert!(planned.len() > 1, "950 rows did not split at 300");
        for tx in &planned {
            assert!(
                tx.sql.contains("LET $from0 = type::record('_00_query', $from0key)"),
                "a LET is transaction-scoped, so every chunk repeats it: {}",
                tx.sql
            );
            assert_eq!(tx.bindings, vec![("from0key".to_string(), "abc".to_string())]);
            assert_eq!(tx.deltas, vec![0]);
        }
        assert!(
            planned[0].sql.contains("DELETE $from0->_00_list_ref"),
            "the wipe opens the publish"
        );
        assert!(
            planned.last().unwrap().sql.contains("state = 'ready'"),
            "the row flips ready only in the last chunk"
        );
        for tx in &planned {
            let rows = tx.sql.matches("{ in: ").count();
            assert!(rows + 3 <= 300, "a transaction is capped by rows, not by statements: {rows}");
        }
        let rows = planned.iter().map(|tx| tx.sql.matches("{ in: ").count()).sum::<usize>();
        assert_eq!(rows, 950, "every edge is written exactly once");
    }

    #[test]
    fn an_incremental_delta_is_never_split() {
        // No leading DELETE means replaying half of it would duplicate edges,
        // so it rides one transaction however far over the cap it is.
        let mut d = delta("view:abc", "user:a");
        d.additions = (0..20).map(|i| format!("thread:{i}")).collect();
        let b = build_edge_batch(&[&d], RefMode::Single, &ConstV(1));
        let planned = plan_transactions(&b, 5);
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].sql.matches("{ in: ").count(), 20);
    }

    #[test]
    fn deltas_are_packed_together_and_never_straddle_a_chunk() {
        let mut d0 = delta("view:a", "user:1");
        d0.additions = vec!["t:1".to_string()];
        let mut d1 = delta("view:b", "user:1");
        d1.additions = vec!["t:2".to_string()];
        let mut d2 = delta("view:c", "user:1");
        d2.additions = vec!["t:3".to_string()];
        let b = build_edge_batch(&[&d0, &d1, &d2], RefMode::Single, &ConstV(1));
        // Each delta is 3 preamble + 1 RELATE, so two fit in 8 statements.
        let planned = plan_transactions(&b, 8);
        assert_eq!(planned.len(), 2);
        assert_eq!(planned[0].deltas, vec![0, 1]);
        assert_eq!(planned[1].deltas, vec![2]);
        assert_eq!(planned[0].bindings.len(), 2);
    }

    // ---- carry / park policy -------------------------------------------

    use crate::ports::{DbError, TimerKind};
    use std::sync::Mutex;

    /// Parked-retry cadence for the loop tests: short, so a 1ms window retries
    /// within milliseconds instead of waiting out PARKED_RETRY_INTERVAL.
    const TEST_RETRY_WINDOWS: u32 = 20;

    #[test]
    fn parked_retry_cadence_follows_the_window() {
        assert_eq!(parked_retry_every(Duration::from_millis(100)), 50);
        assert_eq!(parked_retry_every(Duration::from_millis(1000)), 5);
        // Never zero, even for a window longer than the interval.
        assert_eq!(parked_retry_every(Duration::from_secs(30)), 1);
        assert_eq!(parked_retry_every(Duration::ZERO), 50);
    }

    /// A `Db` that answers the view-existence probe with a fixed value.
    struct ViewProbeDb {
        exists: bool,
        fail: bool,
        calls: Arc<Mutex<Vec<String>>>,
    }
    #[async_trait::async_trait]
    impl Db for ViewProbeDb {
        async fn query(
            &self,
            surql: &str,
            _binds: &[(&str, Value)],
        ) -> Result<Vec<Value>, DbError> {
            self.calls.lock().unwrap().push(surql.to_string());
            if self.fail {
                return Err(DbError::Transport("down".into()));
            }
            Ok(vec![if self.exists {
                json!("_00_query:abc")
            } else {
                Value::Null
            }])
        }
        async fn version(&self) -> Result<String, DbError> {
            Ok("test".into())
        }
    }

    #[tokio::test]
    async fn view_is_gone_only_on_a_definite_miss() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let gone = ViewProbeDb {
            exists: false,
            fail: false,
            calls: Arc::clone(&calls),
        };
        assert!(view_is_gone(&gone, "_00_query:abc").await);
        assert!(
            view_is_gone(&gone, "abc").await,
            "a bare key is accepted too"
        );
        let present = ViewProbeDb {
            exists: true,
            fail: false,
            calls: Arc::clone(&calls),
        };
        assert!(!view_is_gone(&present, "abc").await);
        let down = ViewProbeDb {
            exists: false,
            fail: true,
            calls: Arc::clone(&calls),
        };
        assert!(
            !view_is_gone(&down, "abc").await,
            "a failed probe is not evidence the view is gone"
        );
        assert!(calls
            .lock()
            .unwrap()
            .iter()
            .all(|q| q.contains("type::record('_00_query', $key)")));
    }

    struct NoopScheduler;
    #[async_trait::async_trait]
    impl Scheduler for NoopScheduler {
        async fn schedule(&self, _kind: TimerKind, _at_epoch_ms: u64) {}
        async fn cancel(&self, _kind: &TimerKind) {}
        async fn sleep(&self, dur: Duration) {
            tokio::time::sleep(dur).await
        }
    }

    /// A sink that fails its first `fail_flushes` flushes wholesale and then
    /// writes everything, recording `(query_id, first addition)` per delta in
    /// the order written.
    struct FlakySink {
        fail_flushes: u32,
        calls: Arc<Mutex<u32>>,
        written: Arc<Mutex<Vec<(String, String)>>>,
    }
    impl EdgeSink for FlakySink {
        async fn flush(&self, deltas: Vec<ViewDelta>) -> Vec<ViewDelta> {
            let call = {
                let mut c = self.calls.lock().unwrap();
                *c += 1;
                *c
            };
            if call <= self.fail_flushes {
                return deltas;
            }
            let mut w = self.written.lock().unwrap();
            for d in &deltas {
                w.push((
                    d.query_id.clone(),
                    d.additions.first().cloned().unwrap_or_default(),
                ));
            }
            Vec::new()
        }
    }

    fn add_delta(query_id: &str, record: &str) -> ViewDelta {
        let mut d = delta(query_id, "user:a");
        d.additions = vec![record.to_string()];
        d
    }

    #[tokio::test]
    async fn a_delta_that_outlives_the_carry_budget_is_parked_and_still_lands() {
        let calls = Arc::new(Mutex::new(0));
        let written = Arc::new(Mutex::new(Vec::new()));
        let sink = FlakySink {
            // Carry budget is MAX_EDGE_CARRY rounds after the first failure;
            // fail well past it so the delta is parked before the sink heals.
            fail_flushes: MAX_EDGE_CARRY + 3,
            calls: Arc::clone(&calls),
            written: Arc::clone(&written),
        };
        let (tx, rx) = mpsc::unbounded_channel::<Vec<ViewDelta>>();
        let svc = tokio::spawn(run_edge_update_service_with(
            rx,
            sink,
            Arc::new(NoopScheduler),
            Duration::from_millis(1),
            0,
            TEST_RETRY_WINDOWS,
        ));

        tx.send(vec![add_delta("view:stuck", "row:1")]).unwrap();
        // A parked set retries after PARKED_RETRY_WINDOWS windows of 1ms; give
        // it a few of those, then keep the loop alive with unrelated traffic
        // so the windows actually tick.
        for i in 0..(TEST_RETRY_WINDOWS * 3) {
            tokio::time::sleep(Duration::from_millis(2)).await;
            if i % 7 == 0 {
                tx.send(vec![add_delta("view:other", &format!("row:{i}"))])
                    .unwrap();
            }
        }
        drop(tx);
        svc.await.unwrap();

        let w = written.lock().unwrap();
        let stuck: Vec<_> = w.iter().filter(|(q, _)| q == "view:stuck").collect();
        assert_eq!(
            stuck.len(),
            1,
            "the parked delta must be written exactly once: {w:?}"
        );
        assert!(
            *calls.lock().unwrap() > MAX_EDGE_CARRY + 3,
            "the sink must have been retried past its failing flushes"
        );
    }

    #[tokio::test]
    async fn newer_deltas_for_a_parked_view_land_after_the_parked_ones_in_order() {
        let calls = Arc::new(Mutex::new(0));
        let written = Arc::new(Mutex::new(Vec::new()));
        let sink = FlakySink {
            fail_flushes: MAX_EDGE_CARRY + 1,
            calls: Arc::clone(&calls),
            written: Arc::clone(&written),
        };
        let (tx, rx) = mpsc::unbounded_channel::<Vec<ViewDelta>>();
        let svc = tokio::spawn(run_edge_update_service_with(
            rx,
            sink,
            Arc::new(NoopScheduler),
            Duration::from_millis(1),
            0,
            TEST_RETRY_WINDOWS,
        ));

        tx.send(vec![add_delta("view:v", "row:first")]).unwrap();
        // Let it fail through the carry budget and get parked.
        tokio::time::sleep(Duration::from_millis((MAX_EDGE_CARRY as u64 + 4) * 3)).await;
        // While parked, a newer delta for the same view and one for another
        // view arrive. The other view must not wait; the same view must queue
        // behind the parked delta.
        tx.send(vec![
            add_delta("view:v", "row:second"),
            add_delta("view:free", "row:x"),
        ])
        .unwrap();
        tokio::time::sleep(Duration::from_millis((TEST_RETRY_WINDOWS as u64 + 5) * 3)).await;
        drop(tx);
        svc.await.unwrap();

        let w = written.lock().unwrap();
        let v: Vec<&str> = w
            .iter()
            .filter(|(q, _)| q == "view:v")
            .map(|(_, r)| r.as_str())
            .collect();
        assert_eq!(
            v,
            vec!["row:first", "row:second"],
            "parked view must land in order: {w:?}"
        );
        let free_pos = w
            .iter()
            .position(|(q, _)| q == "view:free")
            .expect("free view written");
        let first_pos = w
            .iter()
            .position(|(q, r)| q == "view:v" && r == "row:first")
            .unwrap();
        assert!(
            free_pos < first_pos,
            "an unparked view must not wait for the parked one: {w:?}"
        );
    }
}

#[cfg(test)]
mod publication_tests {
    use super::*;
    use std::sync::{Mutex, atomic::{AtomicBool, Ordering}};
    use crate::ports::{DbError, NoopTelemetry, TimerKind};

    /// Verbatim from whitepawn's SSP log, 2026-11-21.
    const POISONED: &str = "A record of table '_00_list_ref_user_eb0wzu5qq1a3z666tfi9' names generation 47, \
        outside the table's generations 48 to 48";
    /// A refusal a schema change could still lift.
    const REFUSED: &str = "Found field 'extra', but no such field exists for table '_00_list_ref'";

    #[derive(Default)]
    struct TestDb {
        fail: AtomicBool,
        source_started: tokio::sync::Notify,
        source_release: tokio::sync::Notify,
        block_source: AtomicBool,
        hold_all_sources: AtomicBool,
        source_delay_ms: std::sync::atomic::AtomicU64,
        source_gates: Mutex<HashMap<String, Arc<tokio::sync::Semaphore>>>,
        /// Fail any statement containing this, on top of `fail`.
        fail_marker: Mutex<Option<String>>,
        /// Refuse any statement containing this, for a reason that could pass
        /// ([`REFUSED`]).
        refuse_marker: Mutex<Option<String>>,
        /// Refuse any statement containing this as one that reads an edge of a
        /// retired generation ([`POISONED`]).
        unreadable_marker: Mutex<Option<String>>,
        /// Statements answered with an error, either way.
        failed: std::sync::atomic::AtomicUsize,
        active_probes: std::sync::atomic::AtomicUsize,
        max_probes: std::sync::atomic::AtomicUsize,
        sql: Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl Db for TestDb {
        async fn query(&self, sql: &str, binds: &[(&str, Value)]) -> Result<Vec<Value>, DbError> {
            if sql.contains("SELECT VALUE version") {
                struct Active<'a>(&'a std::sync::atomic::AtomicUsize);
                impl Drop for Active<'_> { fn drop(&mut self) { self.0.fetch_sub(1, Ordering::AcqRel); } }
                let active = self.active_probes.fetch_add(1, Ordering::AcqRel) + 1;
                let _active = Active(&self.active_probes);
                self.max_probes.fetch_max(active, Ordering::AcqRel);
                if self.hold_all_sources.load(Ordering::Acquire) { std::future::pending::<()>().await; }
                let source_gate = binds.iter().find(|(key, _)| *key == "rid")
                    .and_then(|(_, id)| id.as_str())
                    .and_then(|id| self.source_gates.lock().unwrap().get(id).cloned());
                if let Some(gate) = source_gate { gate.acquire().await.unwrap().forget(); }
                let delay = self.source_delay_ms.load(Ordering::Acquire);
                if delay > 0 { tokio::time::sleep(Duration::from_millis(delay)).await; }
                if self.block_source.swap(false, Ordering::AcqRel) {
                    self.source_started.notify_one();
                    self.source_release.notified().await;
                }
                return Ok(vec![json!(99)]);
            }
            if sql.starts_with("SELECT VALUE id FROM ONLY") { return Ok(vec![json!("_00_query:q")]); }
            if self.fail.load(Ordering::Acquire) && sql.contains("thread:a") {
                self.failed.fetch_add(1, Ordering::AcqRel);
                return Err(DbError::Transport("offline".into()));
            }
            if let Some(marker) = self.fail_marker.lock().unwrap().as_deref() {
                if sql.contains(marker) { return Err(DbError::Transport("offline".into())); }
            }
            for (marker, error) in [(&self.refuse_marker, REFUSED), (&self.unreadable_marker, POISONED)] {
                if marker.lock().unwrap().as_deref().is_some_and(|m| sql.contains(m)) {
                    self.failed.fetch_add(1, Ordering::AcqRel);
                    return Err(DbError::Query(error.into()));
                }
            }
            self.sql.lock().unwrap().push(sql.into());
            Ok(vec![])
        }
        async fn version(&self) -> Result<String, DbError> { Ok("test".into()) }
    }
    struct FastScheduler;
    #[async_trait::async_trait]
    impl Scheduler for FastScheduler {
        async fn schedule(&self, _: TimerKind, _: u64) {}
        async fn cancel(&self, _: &TimerKind) {}
        async fn sleep(&self, duration: Duration) { tokio::time::sleep(duration).await; }
    }
    fn circuit() -> Arc<RwLock<Circuit>> {
        let mut c = Circuit::new();
        c.add_query(ssp::operator::QueryPlan { id: "q".into(), root: ssp::operator::OperatorPlan::Scan { table: "thread".into() } }, None, None);
        Arc::new(RwLock::new(c))
    }
    fn delta(id: &str, add: bool) -> ViewDelta {
        ViewDelta { query_id: "q".into(), additions: if add { vec![id.into()] } else { vec![] },
            removals: if add { vec![] } else { vec![id.into()] }, updates: vec![], row_count: 0,
            result_hash: String::new(), subquery_items: vec![], auth_id: String::new(), initial: false }
    }
    struct TestSpawner;
    impl crate::ports::Spawner for TestSpawner {
        fn spawn(&self, fut: crate::ports::LocalBoxFuture) { tokio::spawn(fut); }
    }
    fn start(p: EdgePublisher, db: Arc<TestDb>, c: Arc<RwLock<Circuit>>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move { p.run(db.clone(), c, Arc::new(tokio::sync::Mutex::new(())), RefMode::Single,
            Arc::new(FastScheduler), Arc::new(NoopTelemetry), Duration::ZERO, db, Arc::new(TestSpawner)).await })
    }
    /// Every statement the publisher sent, in order, across transactions.
    fn statements(db: &TestDb) -> Vec<String> {
        db.sql.lock().unwrap().iter()
            .flat_map(|sql| sql.split(";\n").map(|s| s.trim_end_matches(';').to_string()).collect::<Vec<_>>())
            .filter(|s| !s.starts_with("BEGIN") && !s.starts_with("COMMIT") && !s.starts_with("LET "))
            .collect()
    }
    fn position_of(statements: &[String], needle: &str) -> usize {
        statements.iter().position(|s| s.contains(needle)).unwrap_or_else(|| panic!("no statement contains {needle}: {statements:#?}"))
    }
    async fn drained(p: &EdgePublisher) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while p.snapshot().pending_batches > 0 { tokio::task::yield_now().await; }
        }).await.expect("publication queue drained");
    }
    #[test]
    fn publication_admission_bounds_slots_and_input_and_releases_unused_permits() {
        let p = EdgePublisher::new(PublicationLimits { slots: 1, bytes: 128, operations: 10 });
        assert!(p.try_reserve(129).is_none());
        let permit = p.try_reserve(128).unwrap();
        assert!(p.try_reserve(0).is_none());
        assert_eq!(p.snapshot().pending_bytes, 128);
        assert_eq!(p.snapshot().overload_total, 2);
        drop(permit);
        assert!(p.try_reserve(0).is_some());
    }
    #[test]
    fn registrations_fill_half_the_queue_and_live_changes_keep_the_rest() {
        let p = EdgePublisher::new(PublicationLimits { slots: 4, bytes: 1024, operations: 100 });
        let regs: Vec<_> = (0..2).map(|_| p.try_reserve_registration(0).unwrap()).collect();
        assert!(p.try_reserve_registration(0).is_none(), "a burst stops at half the slots");
        let live: Vec<_> = (0..2).map(|_| p.try_reserve(0).unwrap()).collect();
        assert!(p.try_reserve(0).is_none(), "live changes still stop at the full limit");
        drop(regs);
        assert!(p.try_reserve_registration(0).is_none(), "live work counts against the registration share too");
        drop(live);
        assert!(p.try_reserve_registration(0).is_some());
        assert!(p.try_reserve_registration(513).is_none(), "and half the bytes");
    }
    #[tokio::test]
    async fn publication_measured_operations_stop_further_admission() {
        let p = EdgePublisher::new(PublicationLimits { slots: 2, bytes: 4096, operations: 1 });
        let c = circuit();
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        assert_eq!(p.snapshot().pending_operations, 1);
        assert!(p.try_reserve(0).is_none());
        assert_eq!(p.snapshot().worst_views[0].query_id, "q");
    }
    #[tokio::test]
    async fn batch_source_identifiers_count_against_publication_byte_admission() {
        let p = EdgePublisher::new(PublicationLimits { slots: 8, bytes: 4096, operations: 100 });
        let c = circuit();
        let sources = vec![(format!("thread:{}", "x".repeat(4096)), 9)];
        p.enqueue_sources(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)],
            &*c.read().await, sources, false, vec![]);
        assert!(p.snapshot().pending_bytes >= 4096);
        assert!(p.try_reserve(0).is_none(), "source waits consume the byte budget too");
    }

    #[tokio::test]
    async fn publication_registration_barrier_and_commit_wait_preserve_add_delete_order() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        db.block_source.store(true, Ordering::Release);
        let ready = p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await,
            Some(("thread:a".into(), 9)), true, vec![]).unwrap();
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", false)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c.clone());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(db.sql.lock().unwrap().is_empty(), "metadata must precede initial publication");
        ready.complete();
        db.source_started.notified().await;
        assert!(c.try_write().is_ok(), "source commit wait must not hold the circuit");
        assert!(db.sql.lock().unwrap().is_empty(), "delete cannot overtake the blocked add");
        assert_eq!(p.snapshot().pending_batches, 2);
        db.source_release.notify_one();
        drained(&p).await;
        let st = statements(&db);
        assert_eq!(st.len(), 2, "{st:#?}");
        assert!(st[0].starts_with("IF $cid0 != NONE { RELATE "), "{}", st[0]);
        assert!(st[1].starts_with("DELETE (SELECT"));
        task.abort();
    }
    #[tokio::test]
    async fn publication_source_wait_allows_unrelated_view_and_preserves_same_view_order() {
        let p = EdgePublisher::default();
        let c = circuit();
        c.write().await.add_query(ssp::operator::QueryPlan { id: "other".into(), root: ssp::operator::OperatorPlan::Scan { table: "thread".into() } }, None, None);
        let db = Arc::new(TestDb::default());
        db.block_source.store(true, Ordering::Release);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await,
            Some(("thread:a".into(), 9)), false, vec![]);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", false)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c.clone());
        db.source_started.notified().await;
        let mut other = delta("thread:b", true);
        other.query_id = "other".into();
        other.initial = true;
        p.enqueue(p.try_reserve(0).unwrap(), vec![other], &*c.read().await, None, false, vec![]);
        tokio::time::timeout(Duration::from_millis(500), async {
            while db.sql.lock().unwrap().is_empty() { tokio::task::yield_now().await; }
        }).await.expect("unrelated registration publishes while source DB remains blocked");
        // Use real elapsed time: the five-second visibility fallback must not
        // fire early, and the same-view delete must still wait for the add.
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(db.sql.lock().unwrap().len(), 1);
        assert!(db.sql.lock().unwrap()[0].contains("thread:b"));
        assert_eq!(p.snapshot().pending_batches, 2);
        db.source_release.notify_one();
        drained(&p).await;
        let st = statements(&db);
        assert!(position_of(&st, "->_00_list_ref->thread:a") < position_of(&st, "thread:a<-_00_list_ref WHERE in"));
        task.abort();
    }
    #[tokio::test]
    async fn publication_batch_waits_for_all_sources_and_allows_unrelated_view() {
        let p = EdgePublisher::default();
        let c = circuit();
        c.write().await.add_query(ssp::operator::QueryPlan { id: "other".into(), root: ssp::operator::OperatorPlan::Scan { table: "thread".into() } }, None, None);
        let db = Arc::new(TestDb::default());
        let first = Arc::new(tokio::sync::Semaphore::new(0));
        let second = Arc::new(tokio::sync::Semaphore::new(0));
        db.source_gates.lock().unwrap().extend([
            ("thread:a".into(), first.clone()), ("thread:b".into(), second.clone()),
        ]);
        p.enqueue_sources(p.try_reserve(0).unwrap(), vec![delta("thread:a", true), delta("thread:b", true)],
            &*c.read().await, vec![("thread:a".into(), 9), ("thread:b".into(), 9)], false, vec![]);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", false)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c.clone());
        tokio::time::timeout(Duration::from_secs(1), async {
            while db.active_probes.load(Ordering::Acquire) < 2 { tokio::task::yield_now().await; }
        }).await.expect("both sources are probed concurrently");
        assert!(c.try_write().is_ok(), "batch commit waits release the circuit");

        let mut other = delta("thread:free", true);
        other.query_id = "other".into();
        p.enqueue(p.try_reserve(0).unwrap(), vec![other], &*c.read().await, None, false, vec![]);
        tokio::time::timeout(Duration::from_secs(1), async {
            while db.sql.lock().unwrap().is_empty() { tokio::task::yield_now().await; }
        }).await.expect("an unrelated view publishes during a batch visibility wait");
        first.add_permits(1);
        tokio::time::timeout(Duration::from_secs(1), async {
            while db.active_probes.load(Ordering::Acquire) != 1 { tokio::task::yield_now().await; }
        }).await.expect("the first source becomes visible");
        tokio::time::sleep(Duration::from_millis(50)).await;
        let st = statements(&db);
        assert_eq!(st.len(), 1, "a partial source commit cannot release the batch: {st:#?}");
        assert!(st[0].contains("thread:free"));
        assert_eq!(p.snapshot().pending_batches, 2, "same-view deletion remains behind the batch");

        second.add_permits(1);
        drained(&p).await;
        let st = statements(&db);
        assert!(position_of(&st, "->_00_list_ref->thread:a") < position_of(&st, "thread:a<-_00_list_ref WHERE in"));
        assert!(position_of(&st, "->_00_list_ref->thread:b") < position_of(&st, "thread:a<-_00_list_ref WHERE in"));
        assert_eq!(db.active_probes.load(Ordering::Acquire), 0);
        task.abort();
    }
    #[tokio::test]
    async fn publication_batch_invalidation_cancels_active_and_waiting_probes() {
        let p = EdgePublisher::new(PublicationLimits { slots: 1, ..Default::default() });
        let c = circuit();
        let db = Arc::new(TestDb::default());
        db.hold_all_sources.store(true, Ordering::Release);
        let sources = (0..32).map(|i| (format!("thread:r{i}"), 9)).collect();
        p.enqueue_sources(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await,
            sources, false, vec![]);
        let task = start(p.clone(), db.clone(), c);
        tokio::time::timeout(Duration::from_secs(1), async {
            while db.active_probes.load(Ordering::Acquire) < 16 { tokio::task::yield_now().await; }
        }).await.expect("batch fills the shared probe capacity while other sources wait");
        assert!(p.try_reserve(0).is_none());
        p.invalidate_all();
        drained(&p).await;
        assert!(p.try_reserve(0).is_some(), "the batch lease is released only after all probe futures drop");
        assert_eq!(db.max_probes.load(Ordering::Acquire), 16);
        assert_eq!(db.active_probes.load(Ordering::Acquire), 0);
        assert!(db.sql.lock().unwrap().is_empty(), "invalidated batch never publishes");
        task.abort();
    }
    #[tokio::test]
    async fn publication_source_burst_probes_concurrently_with_hard_probe_bound() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        db.source_delay_ms.store(100, Ordering::Release);
        for i in 0..32 {
            let id = format!("thread:r{i}");
            p.enqueue(p.try_reserve(0).unwrap(), vec![delta(&id, true)], &*c.read().await,
                Some((id, 9)), false, vec![]);
        }
        let begin = web_time::Instant::now();
        let task = start(p.clone(), db.clone(), c);
        tokio::time::timeout(Duration::from_secs(1), drained(&p)).await
            .expect("32 real100ms source probes must overlap, not take3.2 seconds");
        assert!(begin.elapsed() >= Duration::from_millis(200));
        assert_eq!(db.max_probes.load(Ordering::Acquire), 16);
        assert_eq!(db.active_probes.load(Ordering::Acquire), 0);
        let st = statements(&db);
        assert_eq!(st.len(), 32, "{st:#?}");
        for i in 1..32 {
            assert!(position_of(&st, &format!("->thread:r{} ", i - 1)) < position_of(&st, &format!("->thread:r{i} ")));
        }
        task.abort();
    }
    #[tokio::test]
    async fn publication_source_deadline_includes_probe_capacity_and_network_wait() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        db.hold_all_sources.store(true, Ordering::Release);
        for i in 0..32 {
            let id = format!("thread:r{i}");
            p.enqueue(p.try_reserve(0).unwrap(), vec![delta(&id, true)], &*c.read().await,
                Some((id, 9)), false, vec![]);
        }
        let begin = web_time::Instant::now();
        let task = start(p.clone(), db.clone(), c);
        tokio::time::timeout(Duration::from_secs(6), async {
            while p.snapshot().pending_batches > 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("all source deadlines expire together, including probes waiting for capacity");
        assert!(begin.elapsed() >= Duration::from_secs(5));
        assert_eq!(db.max_probes.load(Ordering::Acquire), 16);
        assert_eq!(db.active_probes.load(Ordering::Acquire), 0);
        let st = statements(&db);
        assert_eq!(st.len(), 32, "{st:#?}");
        for i in 1..32 {
            assert!(position_of(&st, &format!("->thread:r{} ", i - 1)) < position_of(&st, &format!("->thread:r{i} ")));
        }
        task.abort();
    }
    #[tokio::test]
    async fn publication_invalidated_source_wait_cancels_and_releases_shared_lease() {
        let p = EdgePublisher::new(PublicationLimits { slots: 1, ..Default::default() });
        let c = circuit();
        let db = Arc::new(TestDb::default());
        db.block_source.store(true, Ordering::Release);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await,
            Some(("thread:a".into(), 9)), false, vec![]);
        let task = start(p.clone(), db.clone(), c);
        db.source_started.notified().await;
        assert!(p.try_reserve(0).is_none());
        p.invalidate_all();
        drained(&p).await;
        assert!(p.try_reserve(0).is_some());
        assert_eq!(db.active_probes.load(Ordering::Acquire), 0);
        assert!(db.sql.lock().unwrap().is_empty());
        task.abort();
    }
    #[tokio::test]
    async fn publication_parked_work_keeps_permit_until_recovery() {
        let p = EdgePublisher::new(PublicationLimits { slots: 1, ..Default::default() });
        let c = circuit();
        let db = Arc::new(TestDb::default());
        db.fail.store(true, Ordering::Release);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c);
        tokio::time::timeout(Duration::from_secs(2), async {
            while p.snapshot().parked_batches == 0 { tokio::task::yield_now().await; }
        }).await.unwrap();
        assert!(p.try_reserve(0).is_none());
        assert_eq!(p.snapshot().pending_operations, 1);
        db.fail.store(false, Ordering::Release);
        drained(&p).await;
        assert!(p.snapshot().last_success_at_ms.is_some());
        assert!(p.try_reserve(0).is_some());
        assert_eq!(db.sql.lock().unwrap().len(), 1);
        task.abort();
    }
    #[tokio::test]
    async fn publication_poisoned_view_does_not_block_unrelated_registration() {
        let p = EdgePublisher::default();
        let c = circuit();
        c.write().await.add_query(ssp::operator::QueryPlan { id: "other".into(), root: ssp::operator::OperatorPlan::Scan { table: "thread".into() } }, None, None);
        let db = Arc::new(TestDb::default());
        db.fail.store(true, Ordering::Release);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", false)], &*c.read().await, None, false, vec![]);
        let mut other = delta("thread:b", true);
        other.query_id = "other".into();
        other.initial = true;
        p.enqueue(p.try_reserve(0).unwrap(), vec![other], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c);
        tokio::time::timeout(Duration::from_secs(2), async {
            while db.sql.lock().unwrap().is_empty() { tokio::task::yield_now().await; }
        }).await.unwrap();
        assert!(db.sql.lock().unwrap()[0].contains("thread:b"));
        assert!(!db.sql.lock().unwrap()[0].contains("thread:a"));
        // The delete is held behind the failed add, so both are parked.
        assert_eq!(p.snapshot().parked_batches, 2);
        db.fail.store(false, Ordering::Release);
        drained(&p).await;
        let st = statements(&db);
        assert!(position_of(&st, "->_00_list_ref->thread:a") < position_of(&st, "thread:a<-_00_list_ref WHERE in"));
        task.abort();
    }
    #[tokio::test]
    async fn publication_empty_registration_still_blocks_dependent_ingest() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        let empty = c.read().await.snapshot_delta("q", String::new()).unwrap();
        assert!(empty.additions.is_empty());
        let ready = p.enqueue(p.try_reserve(0).unwrap(), vec![empty], &*c.read().await, None, true, vec![]).unwrap();
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(db.sql.lock().unwrap().is_empty());
        ready.complete();
        drained(&p).await;
        assert!(db.sql.lock().unwrap().last().unwrap().contains("thread:a"));
        task.abort();
    }
    #[tokio::test]
    async fn publication_lifecycle_discards_old_registration_and_reset_work() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:old", true)], &*c.read().await, None, false, vec![]);
        p.invalidate_view("_00_query:q");
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:middle", true)], &*c.read().await, None, false, vec![]);
        let obsolete = p.try_reserve(0).unwrap();
        p.invalidate_all();
        assert!(!p.is_current(&obsolete));
        drop(obsolete);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:new", true)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c);
        drained(&p).await;
        let sql = db.sql.lock().unwrap();
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("thread:new"));
        task.abort();
    }
    #[tokio::test]
    async fn publication_canceled_registration_discards_dependent_work() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        let ready = p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, true, vec![]).unwrap();
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", false)], &*c.read().await, None, false, vec![]);
        drop(ready);
        let task = start(p.clone(), db.clone(), c);
        drained(&p).await;
        assert!(db.sql.lock().unwrap().is_empty());
        task.abort();
    }

    #[tokio::test]
    async fn publication_reports_pending_views_until_they_land() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        assert!(!p.has_pending("q"));
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        assert!(p.has_pending("q"));
        assert!(p.has_pending("_00_query:q"), "either id spelling");
        assert!(!p.has_pending("other"));
        let task = start(p.clone(), db.clone(), c);
        drained(&p).await;
        assert!(!p.has_pending("q"));
        task.abort();
    }

    /// Deleting a big collection is one ingest per row, each with its edge
    /// cleanup. Published one by one that was ~3 round trips per row; a round
    /// folds the cleanup per table and the removals into a single transaction.
    #[tokio::test]
    async fn publication_bulk_delete_folds_cleanup_and_deltas_into_few_round_trips() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        for i in 0..200 {
            let id = format!("thread:d{i}");
            p.enqueue(p.try_reserve(0).unwrap(), vec![delta(&id, false)], &*c.read().await, None, false, vec![
                PublicationCleanup::DropEdgesTo { table: "_00_list_ref_user_u".into(), record: id.clone() },
                PublicationCleanup::DropEdgesTo { table: "_00_list_ref_anon".into(), record: id },
            ]);
        }
        let task = start(p.clone(), db.clone(), c);
        drained(&p).await;
        let sql = db.sql.lock().unwrap().clone();
        assert_eq!(sql.len(), 3, "200 deletes: two cleanup statements and one transaction, got {sql:#?}");
        assert!(sql[0].contains("(SELECT VALUE id FROM [thread:d0, thread:d1, "));
        assert!(sql[0].contains("]<-_00_list_ref_user_u)"));
        assert!(sql[1].contains("]<-_00_list_ref_anon)"));
        for i in 0..200 {
            assert!(sql[0].contains(&format!("thread:d{i}]")) || sql[0].contains(&format!("thread:d{i},")));
        }
        assert_eq!(sql[2].matches("DELETE (SELECT").count(), 200);
        assert!(p.snapshot().last_success_at_ms.is_some());
        task.abort();
    }

    /// Table lifecycle is not folded into a round: the delta queued before it
    /// is written before it, and the delta after it after it.
    #[tokio::test]
    async fn publication_lifecycle_cleanup_keeps_a_round_of_its_own() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        p.enqueue(p.try_reserve(0).unwrap(), vec![], &*c.read().await, None, false,
            vec![PublicationCleanup::Statement("REMOVE TABLE lifecycle_marker".into())]);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:b", true)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c);
        drained(&p).await;
        let sql = db.sql.lock().unwrap().clone();
        assert_eq!(sql.len(), 3, "{sql:#?}");
        assert!(sql[0].contains("thread:a"));
        assert_eq!(sql[1], "REMOVE TABLE lifecycle_marker");
        assert!(sql[2].contains("thread:b"));
        task.abort();
    }

    /// In a merged round, a later delta of a view must not land while an
    /// earlier one of the same view is waiting for a retry: the delete would
    /// go first and the retried add would bring the edge back.
    #[tokio::test]
    async fn publication_failed_add_holds_the_later_delete_of_its_view() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        *db.fail_marker.lock().unwrap() = Some("->thread:a SET".into());
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", false)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c);
        tokio::time::timeout(Duration::from_secs(2), async {
            while p.snapshot().parked_batches < 2 { tokio::task::yield_now().await; }
        }).await.expect("both items parked");
        assert!(statements(&db).is_empty(), "nothing of the view may land: {:#?}", statements(&db));
        *db.fail_marker.lock().unwrap() = None;
        drained(&p).await;
        let st = statements(&db);
        assert!(position_of(&st, "->thread:a SET") < position_of(&st, "thread:a<-_00_list_ref WHERE in"));
        task.abort();
    }
    #[tokio::test]
    async fn standby_drops_publications_and_returns_their_capacity() {
        let p = EdgePublisher::new(PublicationLimits { slots: 1, bytes: 4096, operations: 100 });
        let c = circuit();
        p.set_standby(true);
        let cleanup = vec![PublicationCleanup::DropEdgesTo { table: "_00_list_ref".into(), record: "thread:a".into() }];
        let ready = p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, true, cleanup);
        assert!(ready.is_none(), "no registration barrier for dropped work");
        assert!(p.is_drained(), "nothing outstanding");
        assert!(p.try_reserve(0).is_some(), "the slot came back at once");

        p.set_standby(false);
        let db = Arc::new(TestDb::default());
        let task = start(p.clone(), db.clone(), c.clone());
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:b", true)], &*c.read().await, None, false, vec![]);
        drained(&p).await;
        let sent = statements(&db);
        assert!(sent.iter().any(|s| s.contains("thread:b")), "published once out of standby: {sent:#?}");
        assert!(!sent.iter().any(|s| s.contains("thread:a")), "standby work never reaches the database");
        task.abort();
    }
    #[tokio::test]
    async fn wait_drained_wakes_on_the_last_release_and_honours_its_deadline() {
        let p = EdgePublisher::default();
        assert!(p.wait_drained(&FastScheduler, Duration::ZERO).await, "an idle queue is drained");
        let held = p.try_reserve(0).unwrap();
        assert!(!p.wait_drained(&FastScheduler, Duration::from_millis(20)).await, "deadline with work outstanding");
        let waiter = {
            let p = p.clone();
            tokio::spawn(async move { p.wait_drained(&FastScheduler, Duration::from_secs(30)).await })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        let started = web_time::Instant::now();
        drop(held);
        assert!(waiter.await.unwrap());
        assert!(started.elapsed() < Duration::from_secs(5), "woken by the release, not the deadline");
    }
    #[test]
    fn only_a_statement_the_database_refused_counts_toward_quarantine() {
        assert!(is_refusal(&DbError::Query(POISONED.into())));
        assert!(is_refusal(&DbError::Query(REFUSED.into())));
        assert!(is_unreadable(POISONED) && !is_unreadable(REFUSED));
        assert!(is_refusal(&DbError::Query("Cannot execute DELETE statement using value: NONE".into())));
        for transient in [
            DbError::Query("Transaction conflict: Resource busy: . This transaction can be retried".into()),
            DbError::Query("The query was not executed due to a failed transaction".into()),
            DbError::Query("The query was not executed because it exceeded the timeout".into()),
            DbError::Transport("SurrealDB call timed out after 15s".into()),
            DbError::Transport("connection refused".into()),
            DbError::Auth("token expired".into()),
        ] {
            assert!(!is_refusal(&transient), "{transient}");
        }
    }

    /// The whitepawn outage: a view whose edges the database could no longer
    /// read was parked at the front of the queue and retried forever, and the
    /// cleanup queued behind it (a global barrier), with everything behind
    /// that, never ran. Bounded now: the view is quarantined and the rest
    /// lands.
    #[tokio::test]
    async fn publication_a_view_the_database_keeps_refusing_is_quarantined_and_frees_the_queue() {
        let p = EdgePublisher::default();
        let c = circuit();
        c.write().await.add_query(ssp::operator::QueryPlan { id: "other".into(), root: ssp::operator::OperatorPlan::Scan { table: "thread".into() } }, None, None);
        let db = Arc::new(TestDb::default());
        *db.refuse_marker.lock().unwrap() = Some("->thread:a SET".into());
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        p.enqueue(p.try_reserve(0).unwrap(), vec![], &*c.read().await, None, false,
            vec![PublicationCleanup::Statement("REMOVE TABLE lifecycle_marker".into())]);
        let mut other = delta("thread:b", true);
        other.query_id = "other".into();
        p.enqueue(p.try_reserve(0).unwrap(), vec![other], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c.clone());
        drained(&p).await;

        let error = p.quarantined("q").expect("the refused view is quarantined");
        assert!(error.contains(REFUSED), "{error}");
        assert!(p.quarantined("_00_query:q").is_some(), "either id spelling");
        assert!(p.quarantined("other").is_none());
        assert_eq!(db.failed.load(Ordering::Acquire), QUARANTINE_AFTER_REFUSED_ROUNDS as usize,
            "one refused write per round, and no more rounds after the bound");
        assert!(!c.read().await.is_registered("q"), "released from the circuit");
        assert!(c.read().await.is_registered("other"));
        let sql = db.sql.lock().unwrap().clone();
        let at = |needle: &str| sql.iter().position(|s| s.contains(needle))
            .unwrap_or_else(|| panic!("no statement contains {needle}: {sql:#?}"));
        assert!(at("SET quarantinedAt = time::now()") < at("REMOVE TABLE lifecycle_marker"),
            "the verdict is persisted, then the barrier behind the view runs");
        assert!(at("REMOVE TABLE lifecycle_marker") < at("thread:b"), "and the other view after it");

        // Nothing more is admitted for it.
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:c", true)], &*c.read().await, None, false, vec![]);
        assert_eq!(p.snapshot().pending_batches, 0, "a quarantined view's delta is dropped at the door");
        // Until its row is deleted.
        p.release_quarantine("_00_query:q");
        assert!(p.quarantined("q").is_none());
        task.abort();
    }

    /// whitepawn, 2026-12-29: the user's own row still hung in an old view by
    /// an edge the database cannot read. Every update of that row, in every
    /// list of theirs, walked all edges of the row and was refused. Found from
    /// the view, the write lands in the same round.
    #[tokio::test]
    async fn publication_a_row_with_an_unreadable_edge_is_written_from_the_view() {
        let p = EdgePublisher::default();
        let c = circuit();
        c.write().await.add_query(ssp::operator::QueryPlan { id: "other".into(), root: ssp::operator::OperatorPlan::Scan { table: "thread".into() } }, None, None);
        let db = Arc::new(TestDb::default());
        *db.unreadable_marker.lock().unwrap() = Some("FROM thread:a<-".into());
        let mut update = delta("thread:b", false);
        update.updates = vec!["thread:a".into()];
        let mut other = update.clone();
        other.query_id = "other".into();
        for d in [update, other] {
            p.enqueue(p.try_reserve(0).unwrap(), vec![d], &*c.read().await, None, false, vec![]);
        }
        let task = start(p.clone(), db.clone(), c.clone());
        drained(&p).await;
        assert!(p.quarantined_ids().is_empty());
        assert_eq!(db.failed.load(Ordering::Acquire), 1, "refused once for the whole round, no split");
        let sent = statements(&db);
        for idx in 0..2 {
            assert!(sent.iter().any(|s| s.starts_with(&format!("UPDATE ($edges{idx}[<string>thread:a] ?? []) SET version"))), "{sent:#?}");
            assert!(sent.iter().any(|s| s.starts_with(&format!("DELETE ($edges{idx}[<string>thread:b] ?? [])"))), "{sent:#?}");
        }
        task.abort();
    }

    /// Nothing can write these, so nobody waits for them: the verdict falls in
    /// the first round instead of after a minute at the head of the queue.
    #[tokio::test]
    async fn publication_what_stays_unreadable_is_given_up_in_one_round() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        *db.unreadable_marker.lock().unwrap() = Some("thread:a".into());
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c.clone());
        drained(&p).await;
        assert!(p.quarantined("q").is_some_and(|e| is_unreadable(&e)));
        assert_eq!(db.failed.load(Ordering::Acquire), 2, "from the row, then from the view");

        // Two edge drops fold into one statement: refused together, then the
        // bad one alone, once.
        for record in ["thread:a", "thread:ok"] {
            p.enqueue(p.try_reserve(0).unwrap(), vec![], &*c.read().await, None, false,
                vec![PublicationCleanup::DropEdgesTo { table: "_00_list_ref".into(), record: record.into() }]);
        }
        drained(&p).await;
        assert!(db.failed.load(Ordering::Acquire) <= 4, "{}", db.failed.load(Ordering::Acquire));
        assert!(db.sql.lock().unwrap().iter().any(|s| s.contains("FROM [thread:ok]<-_00_list_ref")));
        task.abort();
    }

    /// A database that is away (or slow) fails every view alike, and must not
    /// quarantine any of them: the work waits and lands once it is back.
    #[tokio::test]
    async fn publication_a_database_outage_never_quarantines_a_view() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        db.fail.store(true, Ordering::Release);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c.clone());
        let rounds = 3 * QUARANTINE_AFTER_REFUSED_ROUNDS as usize;
        tokio::time::timeout(Duration::from_secs(5), async {
            while db.failed.load(Ordering::Acquire) < rounds { tokio::task::yield_now().await; }
        }).await.expect("the write keeps being retried");
        assert!(p.quarantined("q").is_none(), "a transport failure is no verdict on the view");
        assert!(c.read().await.is_registered("q"));
        db.fail.store(false, Ordering::Release);
        drained(&p).await;
        assert!(statements(&db).iter().any(|s| s.contains("->thread:a SET")));
        task.abort();
    }

    /// Cleanup is a global barrier, so one the database refuses for good used
    /// to hold every publication behind it forever. It is given up after the
    /// same bound, and the work behind it lands.
    #[tokio::test]
    async fn publication_a_cleanup_the_database_keeps_refusing_is_given_up() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        *db.refuse_marker.lock().unwrap() = Some("poisoned_marker".into());
        p.enqueue(p.try_reserve(0).unwrap(), vec![], &*c.read().await, None, false,
            vec![PublicationCleanup::Statement("DELETE poisoned_marker".into())]);
        p.enqueue(p.try_reserve(0).unwrap(), vec![delta("thread:a", true)], &*c.read().await, None, false, vec![]);
        let task = start(p.clone(), db.clone(), c.clone());
        drained(&p).await;
        assert_eq!(db.failed.load(Ordering::Acquire), QUARANTINE_AFTER_REFUSED_ROUNDS as usize);
        assert!(statements(&db).iter().any(|s| s.contains("->thread:a SET")), "the delta behind it landed");
        assert!(p.quarantined("q").is_none(), "a refused cleanup quarantines no view");
        task.abort();
    }

    /// Edge drops of many rows fold into one statement, so one refused row
    /// refuses the fold. Each item then runs alone: the refusal is pinned on
    /// the row that causes it, and the others land.
    #[tokio::test]
    async fn publication_a_refused_edge_drop_is_isolated_from_the_ones_folded_with_it() {
        let p = EdgePublisher::default();
        let c = circuit();
        let db = Arc::new(TestDb::default());
        *db.refuse_marker.lock().unwrap() = Some("thread:bad".into());
        for record in ["thread:bad", "thread:ok"] {
            p.enqueue(p.try_reserve(0).unwrap(), vec![], &*c.read().await, None, false,
                vec![PublicationCleanup::DropEdgesTo { table: "_00_list_ref".into(), record: record.into() }]);
        }
        let task = start(p.clone(), db.clone(), c.clone());
        drained(&p).await;
        assert_eq!(db.failed.load(Ordering::Acquire), 1 + QUARANTINE_AFTER_REFUSED_ROUNDS as usize,
            "the folded statement once, then the bad drop alone until it is given up");
        let sql = db.sql.lock().unwrap().clone();
        assert!(sql.iter().any(|s| s.contains("FROM [thread:ok]<-_00_list_ref")), "{sql:#?}");
        assert!(!sql.iter().any(|s| s.contains("thread:bad")));
        task.abort();
    }
}

#[cfg(test)]
mod edge_drop_tests {
    use super::*;
    use crate::ports::DbError;
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use surrealdb::engine::local::{Db as MemEngine, Mem};
    use surrealdb::Surreal;

    /// A real database that counts drop steps and refuses the first few with
    /// the conflict SurrealDB answers while it packs edges.
    struct StepDb {
        raw: Surreal<MemEngine>,
        steps: AtomicUsize,
        conflicts: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Db for StepDb {
        async fn query(&self, sql: &str, binds: &[(&str, Value)]) -> Result<Vec<Value>, DbError> {
            if sql.contains("DELETE $ids") {
                if self.conflicts.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
                    return Err(DbError::Query("Transaction conflict: Transaction write conflict. This transaction can be retried".into()));
                }
                self.steps.fetch_add(1, Ordering::SeqCst);
            }
            let mut q = self.raw.query(sql);
            for (name, value) in binds {
                q = q.bind(((*name).to_string(), value.clone()));
            }
            let mut response = q.await.map_err(|e| DbError::Transport(e.to_string()))?;
            (0..response.num_statements())
                .map(|i| response.take::<surrealdb::types::Value>(i).map(|v| v.into_json_value()).map_err(|e| DbError::Query(e.to_string())))
                .collect()
        }
        async fn version(&self) -> Result<String, DbError> {
            Ok("mem".into())
        }
    }

    const TABLE: &str = "_00_list_ref_user_drops";

    /// View `a` with 250 edges and view `b` with 30, to the same records.
    async fn seeded(conflicts: usize) -> StepDb {
        let raw = Surreal::new::<Mem>(()).await.unwrap();
        raw.use_ns("t").use_db("t").await.unwrap();
        raw.query(format!(
            "DEFINE TABLE {TABLE} SCHEMALESS; \
             FOR $i IN 0..250 {{ LET $u = type::record('user', $i); RELATE _00_query:a->{TABLE}->$u; IF $i < 30 {{ RELATE _00_query:b->{TABLE}->$u; }} }};"
        )).await.unwrap().check().unwrap();
        StepDb { raw, steps: AtomicUsize::new(0), conflicts: AtomicUsize::new(conflicts) }
    }

    async fn left(db: &StepDb) -> usize {
        let mut r = db.raw.query(format!("SELECT VALUE type::string(id) FROM {TABLE}")).await.unwrap();
        r.take::<Vec<String>>(0).unwrap().len()
    }

    /// Dropping a big view goes in steps of [`EDGE_DROP_ROWS`], leaves the
    /// other views' edges alone, and a conflict repeats one step, not the
    /// whole drop.
    #[tokio::test]
    async fn a_big_view_is_dropped_in_small_transactions() {
        let db = seeded(2).await;
        assert_eq!(left(&db).await, 280);
        let mut drops = EdgeDrops::default();
        EdgeDrops::add(&mut drops.of_views, TABLE, "_00_query:a");
        flush_edge_drops(&db, &mut drops).await.unwrap();
        assert_eq!(left(&db).await, 30, "only the other view's edges are left");
        assert_eq!(db.steps.load(Ordering::SeqCst), 3, "100, 100 and 50 edges");
    }

    /// Edges to deleted records go the same way, over every view that held
    /// them.
    #[tokio::test]
    async fn edges_to_deleted_records_are_dropped_in_small_transactions() {
        let db = seeded(0).await;
        let mut drops = EdgeDrops::default();
        for i in 0..120 {
            EdgeDrops::add(&mut drops.to_records, TABLE, &format!("user:{i}"));
        }
        flush_edge_drops(&db, &mut drops).await.unwrap();
        assert_eq!(left(&db).await, 130, "120 edges of view a and all 30 of view b are gone");
        assert_eq!(db.steps.load(Ordering::SeqCst), 2, "100 and 50 edges");
    }

    /// Edges the database lists but does not delete must not keep the
    /// publisher in this loop.
    #[tokio::test]
    async fn a_drop_that_makes_no_progress_ends() {
        struct Stuck(AtomicUsize);
        #[async_trait::async_trait]
        impl Db for Stuck {
            async fn query(&self, _: &str, _: &[(&str, Value)]) -> Result<Vec<Value>, DbError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(vec![Value::Null, Value::Null, json!([EDGE_DROP_ROWS, "edge:same"])])
            }
            async fn version(&self) -> Result<String, DbError> {
                Ok("stuck".into())
            }
        }
        let db = Stuck(AtomicUsize::new(0));
        drop_edges(&db, "x->y", &[]).await.unwrap();
        assert_eq!(db.0.load(Ordering::SeqCst), 2);
    }
}
