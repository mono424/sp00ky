//! The portable node: shared HTTP dispatch over the platform ports.
//!
//! `SspNode::route` is the single entry both shells converge on. Routes
//! migrate here from the VM shell's axum handlers one at a time (the shell
//! mounts the node as its axum FALLBACK, so a route removed from the axum
//! table falls through to the core — every intermediate commit stays green).
//!
//! Migrated so far: `/version`, `/log`, `/reset`, `/job/kill`, `/job/retry`,
//! `/job/recover`. Still in the VM shell: `/ingest`, `/view/*`,
//! `/debug/*`, `/health`, `/info`, `/info/text`, `/backends`, `/backup/*`.

use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{debug, error, info, warn};

use ssp::circuit::{Circuit, ViewDelta};

use crate::api::{ApiRequest, ApiResponse, RouteId};
use crate::jobs::{
    enqueue_recovered, fail_if_pending_helper, load_job_record, reset_for_retry_helper,
    set_assignee_helper, JobConfig, JobControl, JobDispatcher, JobEntry,
};
use crate::platform::Platform;
use crate::db_retry::query_retrying;
use crate::ports::{BackendHealth, Db, Telemetry};
use crate::status::SspStatus;

mod ingest_batch;

/// How long a cold `/view/register` waits for the edge publisher to commit its
/// initial edges before it answers. The client reads the view back in the same
/// request (`registerSelect`), right after this answer: without the wait that
/// read always lost the race to the publisher and came back `materializing`,
/// which cost a follow-up re-read. A view that fits one transaction commits in
/// tens of milliseconds, well inside the bound. The wait holds the caller's
/// `http::post` in SurrealDB and one of the client's remote slots, so it stays
/// short and is skipped where it cannot pay off: see `waits_for_initial_publish`.
const INITIAL_PUBLISH_WAIT: std::time::Duration = std::time::Duration::from_millis(200);

/// Whether a cold registration should wait for its initial publication. Not a
/// view bigger than one transaction (it lands in several, slower than the
/// bound), and not while the publication queue is short of room (the view sits
/// behind other work and the wait would only pin the caller).
fn waits_for_initial_publish(initial_state: &str, initial_row_count: i64, queue_has_room: bool) -> bool {
    initial_state == "materializing"
        && initial_row_count <= crate::edges::MAX_TX_STATEMENTS as i64
        && queue_has_room
}

/// How long a registration holds the circuit read lock for one step of a first
/// index build before it lets writers in; see the prewarm loop in
/// `register_view_handler`.
pub(crate) const INDEX_BUILD_STEP: std::time::Duration = std::time::Duration::from_millis(25);

/// Give the executor one turn. tokio's own `yield_now` needs its `rt` feature,
/// which this crate leaves out so it still builds for wasm32.
pub(crate) fn yield_now() -> impl std::future::Future<Output = ()> {
    let mut yielded = false;
    std::future::poll_fn(move |cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
}

/// Everything the migrated handlers need, platform-independent. Constructed
/// once by the shell and shared with its framework layer.
pub struct SspNode {
    pub platform: Platform,
    pub status: Arc<RwLock<SspStatus>>,
    pub processor: Arc<RwLock<Circuit>>,
    /// Publication and lifecycle cleanup ordering, independent of ingest.
    pub publication_gate: Arc<tokio::sync::Mutex<()>>,
    pub job_config: Arc<JobConfig>,
    pub job_control: JobControl,
    /// Admission control for job execution. Everything that wants to run a job
    /// goes through here rather than holding the queue sender directly, so no
    /// path can push a table past its configured concurrency.
    pub job_dispatcher: Arc<JobDispatcher>,
    pub ssp_id: String,
    /// Bearer secret for authenticated routes (`NodeConfig.auth_secret`).
    pub auth_secret: String,
    pub ref_mode: ssp_protocol::RefMode,
    /// Share one operator graph across registrations computing the same thing
    /// (`NodeConfig.merge_views`, env `SPKY_SSP_MERGE_VIEWS`).
    pub merge_views: bool,
    /// The shell binary's version string (surfaced via `/version` + `/info`).
    pub version: &'static str,
    /// Upstream SurrealDB server version, queried once at startup by the shell.
    pub surrealdb_version: String,
    /// Externally reachable IP for this node (`SPKY_SSP_ADVERTISE_ADDR` host),
    /// surfaced via `/info`. `None` when unset.
    pub advertise_ip: Option<String>,
    /// Deployment env vars surfaced verbatim in `/info` (key, value). The shell
    /// collects these — the core never reads the process environment.
    pub info_env: Vec<(String, String)>,
    /// Epoch-ms when the node started, for the `/info` uptime field.
    pub start_epoch_ms: u64,
    /// Bootstrap anomalies worth an operator's eye, surfaced via `/info`. Today:
    /// tables the bootstrap source served zero rows for while upstream has
    /// rows (a drifted scheduler replica). Replaced on every bootstrap.
    pub bootstrap_warnings: Arc<RwLock<Vec<String>>>,
    /// Backend health monitor — standalone mode only (`None` in cluster mode,
    /// where the scheduler owns backend health + `PUT /backends`).
    pub backend_health: Option<Arc<dyn BackendHealth>>,
    /// `@crdt` edit-log tracker and fold (the only writer of canonical
    /// documents). Fed from ingest, driven by `CrdtFoldTick`/`CrdtSweep`.
    pub crdt: Arc<crate::crdt::CrdtFold>,
    /// Per-view latency state, keyed by view id.
    pub view_metrics: Arc<crate::view_metrics::ViewMetrics>,
    /// Bounded publication admission and ordered work queue. Reservations
    /// cover preparation, source-commit waiting, publication and parked retries;
    /// lifecycle epochs prevent superseded work from reaching replacement views.
    pub edge_update_tx: crate::edges::EdgePublisher,
    /// When true, anonymous (empty auth) registrations route to the shared
    /// world-readable `_00_list_ref_anon` table.
    pub anonymous_live_queries: bool,
    /// Serve `POST /impersonate/mint` (`NodeConfig.impersonation`). Off: 404.
    pub impersonation: bool,
    /// Query allowlist state + gate (`NodeConfig.query_allowlist`).
    pub query_allowlist: Arc<crate::allowlist_state::QueryAllowlist>,
    /// When each index is wanted, counted from registrations (see
    /// [`crate::index_demand`]). The shell decides what to do with it.
    pub index_demand: Arc<crate::index_demand::IndexDemand>,
    /// `true` when no scheduler fronts this SSP (standalone mode): this node
    /// handles all jobs and owns the recovery sweep.
    pub standalone: bool,
    /// Declarative-schedule engine — standalone mode only (`None` in cluster
    /// mode, where the scheduler service is the single ticker).
    pub schedule_engine: Option<Arc<schedule_core::ScheduleEngine>>,
    /// Web Push engine: standalone mode only (`None` in cluster mode, where the
    /// scheduler hosts it). Built by the shell, which also drives its `tick`.
    pub push_engine: Option<Arc<push_core::PushEngine>>,
    /// View TTL cleanup cadence (seconds) — the `TtlCleanup` timer re-arm.
    pub ttl_cleanup_interval_secs: u64,
    /// Flush cadence for the per-view metrics on `_00_query` (see
    /// `flush_view_metrics`).
    pub view_metrics_flush_ms: u64,
    /// Rows per bootstrap page (keyset pagination) for cold-start rebuild.
    pub bootstrap_page_size: usize,
    /// Periodic circuit-checkpoint cadence; `None` disables (VM).
    pub checkpoint_interval_secs: Option<u64>,
    /// Max age of a restored snapshot before `bootstrap()` rebuilds instead.
    pub max_snapshot_age_secs: u64,
    /// `SchemaPoll` cadence (seconds); 0 leaves schema changes to the
    /// registration-triggered refresh alone. See [`crate::schema`].
    pub schema_poll_secs: u64,
    /// State of following upstream's table set (see [`crate::schema`]).
    pub schema_watch: crate::schema::SchemaWatch,
    /// Last `_00_heartbeat` probe this node ingested: `(hb_seq, epoch_ms
    /// received)`. Written at the end of `ingest_handler`, read by
    /// `GET /debug/heartbeat` — the scheduler's e2e probe polls it to measure
    /// DB event → ingest → broadcast → circuit-step latency. std Mutex on
    /// purpose: held for nanoseconds, never across an await.
    pub last_heartbeat_seen: Arc<std::sync::Mutex<Option<(u64, u64)>>>,
    /// The admin API's settings and memory (`crate::admin`).
    pub admin: crate::admin::AdminState,
}

/// Standalone job-recovery sweep cadence + staleness windows (were shell consts).
/// Row ceiling for `/debug/catchup-rows/:table`.
///
/// The endpoint materializes every row it returns as a JSON tree and then
/// serializes that into a response body, so an unbounded dump costs roughly
/// twice the table — and it is reached on a persistent catch-up mismatch,
/// when the SSP is already in trouble. 50k rows is far above any real
/// divergence (the scheduler logs at most 20 differing rows) while keeping the
/// worst case bounded.
pub const CATCHUP_ROWS_DUMP_LIMIT: usize = 50_000;

pub const JOB_RECOVERY_INTERVAL_SECS: u64 = 60;
/// How long a fresh `pending` row is left to the live pickup before the recovery
/// sweep may take it.
pub const JOB_RECOVERY_PENDING_GRACE_SECS: u64 = 30;
/// How late an on-demand recovery wake fires after the moment a row becomes the
/// sweep's, so the sweep's strict comparisons see it due.
pub const JOB_WAKE_SLACK_MS: u64 = 1_000;
// A `processing` row is reclaimed when its LEASE expires, not at a fixed age — see
// `schedule_core::sql::LEASE_EXPIRED`. The old fixed 600s window survives only as
// that predicate's fallback for a table deployed before the lease fields existed.
/// Rows one sweep pass reads per table per category. A concurrency-limited
/// table can hold an arbitrarily deep pending backlog, and the sweep is a
/// safety net, not the pickup path — the drain is.
const JOB_RECOVERY_PAGE: usize = 200;

/// Drain-timer cadence while any table still has a known backlog. Only armed
/// while there is one, so a quiet deployment never wakes for this.
pub const JOB_DRAIN_INTERVAL_SECS: u64 = 2;

/// Projection for recovery row reads: `type::string(id) AS id` keeps the
/// RecordId out of the flattened JSON.
/// `created_at` / `updated_at` are selected only so the sweep can ORDER BY
/// them: SurrealDB v3 rejects an order idiom that the projection does not
/// select. `from_record` ignores both.
const RECOVERY_FIELDS: &str = "type::string(id) AS id, status, path, payload, retries, \
                               max_retries, retry_strategy, timeout, created_at, updated_at, \
                               lease_until, lease_epoch";

#[derive(Deserialize, Debug)]
struct LogRequest {
    message: String,
    #[serde(default)]
    level: String,
    #[serde(default)]
    data: Option<Value>,
}

#[derive(Deserialize, Debug)]
struct JobActionRequest {
    id: String,
}

fn ok_json(json: Value) -> ApiResponse {
    ApiResponse::json(200, json)
}

/// Bytes of wasm linear memory, `None` on a native build.
fn linear_memory_bytes() -> Option<u64> {
    #[cfg(target_arch = "wasm32")]
    {
        Some(core::arch::wasm32::memory_size(0) as u64 * 65_536)
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        None
    }
}

fn err_json(status: u16, code: &str, message: impl Into<String>) -> ApiResponse {
    ApiResponse::json(status, json!({ "code": code, "message": message.into() }))
}

/// What [`OWNER_GUARD`] throws when a registration does not prove it owns an
/// anonymous view.
pub const OWNER_MISMATCH: &str = "owner_mismatch";

/// The first SET clause of both registration UPSERTs (cold and warm): proof
/// that the caller owns the anonymous row it is about to subscribe to.
///
/// Every signed-out visitor shares the identity `anon`, and anonymous view ids
/// are readable by anyone on `_00_list_ref_anon`, so an id and a matching
/// `auth_id` prove nothing there. Without this a guest could register another
/// guest's id, land its own session in that row's `subscribers` (which the
/// `_00_query` permission then honours: it could DELETE the row, and the
/// delete event unregisters the view) and overwrite `clientId`, which every
/// later edge of the view is stamped with.
///
/// `$ownerHash` is `sha256` of a secret the registering page minted and keeps
/// for the life of its views (across a reconnect, and across a reload that
/// keeps its query salt). The first registration that brings one stores it;
/// after that, an anonymous row answers only to that hash. A row without one
/// predates this check (or its client) and is joinable as before. The caller
/// passes '' for a row that is not anonymous, so nothing is stored there:
/// every tab of a signed-in user shares its views, and each has its own
/// secret.
///
/// A guard inside the write rather than a read before it, so ownership is
/// decided atomically with the subscription it grants. It is placed first
/// because SET clauses apply in order: `auth_id` here is the stored identity,
/// before the warm path's `auth_id ?? $authId` fills a new row. `'anon'` is
/// [`ssp_protocol::ANON_AUTH_ID`].
pub const OWNER_GUARD: &str = "ownerHash = IF auth_id = 'anon' AND ownerHash AND ownerHash != $ownerHash \
                               { THROW 'owner_mismatch' } ELSE { ownerHash OR $ownerHash OR NONE }";

/// The `$ownerHash` binding for a registration under `auth_id`: the hash the
/// request carried for an anonymous view, '' (store nothing) for any other.
fn owner_hash_binding(auth_id: &str, metadata: &Value) -> Value {
    if auth_id != ssp_protocol::ANON_AUTH_ID {
        return json!("");
    }
    json!(metadata.get("ownerHash").and_then(Value::as_str).unwrap_or(""))
}

fn is_owner_mismatch(e: &crate::ports::DbError) -> bool {
    e.to_string().contains(OWNER_MISMATCH)
}

fn owner_mismatch_response() -> ApiResponse {
    err_json(409, OWNER_MISMATCH, "This anonymous query id belongs to another visitor")
}

/// `_00_query` rows per metadata query in [`SspNode::republish_restored_views`].
pub const VIEW_METADATA_BATCH: usize = 100;

/// The `_00_query` metadata statements of a restored-view publish, one per
/// delta, as a single multi-statement query with its bindings. Pure.
///
/// Each view's row goes to `materializing` with its row count; the edge
/// publish that follows ends every full publish with `state = 'ready'`.
pub fn view_metadata_batch(deltas: &[ViewDelta]) -> (String, Vec<(String, Value)>) {
    let mut sql = String::with_capacity(deltas.len() * 96);
    let mut binds = Vec::with_capacity(deltas.len() * 2);
    for (i, delta) in deltas.iter().enumerate() {
        sql.push_str(&format!(
            "UPDATE type::record('_00_query', $q{i}) SET rowCount = $c{i}, state = 'materializing';\n"
        ));
        binds.push((format!("q{i}"), json!(crate::edges::incantation_key(&delta.query_id))));
        binds.push((format!("c{i}"), json!(delta.row_count)));
    }
    (sql, binds)
}

impl SspNode {
    pub(crate) fn publication_admission(&self, bytes: usize) -> Option<crate::edges::PublicationPermit> {
        self.start_publisher();
        self.edge_update_tx.try_reserve(bytes)
    }

    /// [`Self::publication_admission`] for a view registration: refused while
    /// the queue is half full, so a registration burst can never refuse ingest.
    fn registration_admission(&self, bytes: usize) -> Option<crate::edges::PublicationPermit> {
        self.start_publisher();
        self.edge_update_tx.try_reserve_registration(bytes)
    }

    /// [`crate::edges::EdgePublisher::reserve_cleanup`], with the publisher
    /// running to take the work.
    fn cleanup_admission(&self) -> crate::edges::PublicationPermit {
        self.start_publisher();
        self.edge_update_tx.reserve_cleanup()
    }

    fn start_publisher(&self) {
        self.edge_update_tx.start(&self.platform, self.platform.db.clone(), self.processor.clone(),
            self.publication_gate.clone(), self.ref_mode, std::time::Duration::ZERO);
    }


    /// Dispatch one request. `None` = the route is not (yet) served by the
    /// core — the shell keeps handling it in its own framework layer.
    pub async fn route(&self, req: ApiRequest) -> Option<ApiResponse> {
        self.route_with(req, &crate::handover::RouteOptions::default()).await
    }

    /// [`Self::route`] with host-supplied options (values a shell reads from
    /// its environment, which the core never does).
    pub async fn route_with(&self, req: ApiRequest, opts: &crate::handover::RouteOptions) -> Option<ApiResponse> {
        // The admin API authenticates its own sessions (`crate::admin`).
        if crate::admin::is_admin_path(&req.path) {
            return Some(self.admin_route(&req).await);
        }
        let route = RouteId::match_path(req.method, &req.path)?;

        // Bearer auth, identical to the shell middleware it replaces: the
        // presented token must equal the configured secret exactly.
        let requires_auth = route.requires_auth();
        if requires_auth && req.bearer.as_deref() != Some(self.auth_secret.as_str()) {
            return Some(ApiResponse::json(401, Value::Null));
        }

        let mut response = match route {
            RouteId::Version => self.version_handler(),
            RouteId::Log => self.log_handler(&req)?,
            RouteId::Reset => self.reset_handler().await,
            RouteId::Reload => self.reload_handler().await,
            RouteId::JobKill => self.job_kill_handler(&req).await?,
            RouteId::JobRetry => self.job_retry_handler(&req).await?,
            RouteId::JobRecover => self.job_recover_handler(&req).await?,
            RouteId::ImpersonateMint => self.impersonate_mint_handler(&req),
            RouteId::ImpersonateUsers => self.impersonate_users_handler(&req).await,
            RouteId::Health => self.health_handler().await,
            RouteId::Info => self.info_handler().await,
            RouteId::InfoText => self.info_text_handler().await,
            RouteId::BackendsUpdate => self.update_backends_handler(&req).await?,
            RouteId::DebugView { view_id } => self.debug_view_handler(&view_id).await,
            RouteId::DebugDeps => self.debug_deps_handler().await,
            RouteId::DebugHeartbeat => self.debug_heartbeat_handler(),
            RouteId::DebugCatchupRows { table } => self.debug_catchup_rows_handler(&table).await,
            RouteId::DebugMemory => self.debug_memory_handler().await,
            RouteId::ViewUnregister => self.unregister_view_handler(&req).await?,
            RouteId::ViewRegister => self.register_view_handler(&req).await?,
            RouteId::Ingest => self.ingest_handler(&req).await?,
            RouteId::IngestBatch => self.ingest_batch_handler(&req).await?,
            RouteId::HandoverRetire => self.handover_retire_handler(&req, opts.retire_drain).await,
            RouteId::HandoverCatchUp => self.handover_catch_up_handler().await,
            RouteId::HandoverPromote => self.handover_promote_handler(&req).await,
            RouteId::HandoverResume => self.handover_resume().await,
            // Known route, not migrated yet — the shell's framework layer
            // still owns it.
            _ => return None,
        };

        if !requires_auth {
            // Public routes carry a permissive CORS header so browser
            // DevTools can read them cross-origin (simple GETs, no preflight).
            response.headers.push(("Access-Control-Allow-Origin", "*".to_string()));
        }
        Some(response)
    }

    /// `POST /impersonate/mint`. The bearer check above already ran; an empty
    /// secret is refused by the signer itself (the derived key would be public).
    fn impersonate_mint_handler(&self, req: &ApiRequest) -> ApiResponse {
        use ssp_protocol::impersonation::{mint, MintError, MintRequest};
        if !self.impersonation {
            return err_json(404, "not_found", "impersonation is disabled");
        }
        let Ok(body) = serde_json::from_slice::<MintRequest>(&req.body) else {
            return err_json(422, "bad_body", "invalid mint payload");
        };
        match mint(&self.auth_secret, &body, crate::now_epoch_ms() / 1000) {
            Ok(out) => {
                info!(
                    session = %body.session,
                    admin = %body.admin,
                    target = %body.target,
                    exp = out.exp,
                    "impersonation token minted"
                );
                ok_json(json!(out))
            }
            Err(MintError::Disabled) => {
                err_json(404, "not_found", "impersonation needs SPKY_AUTH_SECRET")
            }
            Err(MintError::Invalid(why)) => err_json(400, "invalid", why),
        }
    }

    /// `POST /impersonate/users`: the picker's search, run with this node's
    /// root connection because an admin session cannot read other users.
    async fn impersonate_users_handler(&self, req: &ApiRequest) -> ApiResponse {
        use ssp_protocol::impersonation::{derive_key, users_query, MintError, UsersRequest};
        if !self.impersonation || derive_key(&self.auth_secret).is_none() {
            return err_json(404, "not_found", "impersonation is disabled");
        }
        let Ok(body) = serde_json::from_slice::<UsersRequest>(&req.body) else {
            return err_json(422, "bad_body", "invalid users payload");
        };
        let (surql, q) = match users_query(&body) {
            Ok(v) => v,
            Err(MintError::Invalid(why)) => return err_json(400, "invalid", why),
            Err(MintError::Disabled) => return err_json(404, "not_found", "impersonation is disabled"),
        };
        match self.platform.db.query(&surql, &[("q", json!(q))]).await {
            Ok(mut results) => ok_json(results.drain(..).next().unwrap_or_else(|| json!([]))),
            Err(e) => err_json(500, "query_failed", e.to_string()),
        }
    }

    fn version_handler(&self) -> ApiResponse {
        ok_json(json!({
            "version": self.version,
            "mode": "streaming"
        }))
    }

    fn log_handler(&self, req: &ApiRequest) -> Option<ApiResponse> {
        let Ok(payload) = serde_json::from_slice::<LogRequest>(&req.body) else {
            return Some(err_json(422, "bad_body", "invalid log payload"));
        };
        let msg = if let Some(data) = &payload.data {
            format!("{} | data: {}", payload.message, data)
        } else {
            payload.message.clone()
        };

        match payload.level.to_lowercase().as_str() {
            "error" => error!(remote = true, "{}", msg),
            "warn" => warn!(remote = true, "{}", msg),
            "debug" => debug!(remote = true, "{}", msg),
            "trace" => tracing::trace!(remote = true, "{}", msg),
            _ => info!(remote = true, "{}", msg),
        }

        Some(ok_json(Value::Null))
    }

    async fn reset_handler(&self) -> ApiResponse {
        // Deletes every edge in the database: never from a standby (writes
        // nothing) or a retired SSP (its successor owns the edges now).
        if let Some(refused) = self.handover_gate().await {
            return refused;
        }
        let _publication = self.publication_gate.lock().await;
        self.edge_update_tx.invalidate_all();
        info!("Resetting circuit state");
        wipe_circuit_and_edges(
            self.platform.db.as_ref(),
            &self.processor,
            self.platform.telemetry.as_ref(),
            self.ref_mode,
        )
        .await;
        ok_json(Value::Null)
    }

    /// `POST /admin/reload` — re-scan the DB schema and reload data into a
    /// fresh circuit. Picks up tables/permissions defined AFTER the last
    /// bootstrap (view registration reads permissions captured at bootstrap, so
    /// a schema change is invisible until a reload). Gates ingest (status →
    /// Bootstrapping) for the duration, exactly like a cold start.
    async fn reload_handler(&self) -> ApiResponse {
        // A reload republishes everything and rebuilds from upstream rather
        // than from the scheduler's stream: neither fits a standby or a
        // retired SSP.
        if let Some(refused) = self.handover_gate().await {
            return refused;
        }
        match self.reload().await {
            Ok(()) => ok_json(json!({ "status": "ready" })),
            Err(e) => err_json(500, "reload_failed", e.to_string()),
        }
    }

    /// Fresh rebuild-from-DB into a new circuit. Shares the cold-start REBUILD
    /// path ([`crate::bootstrap::rebuild_from_db`]) so schema discovery, view
    /// re-registration from `_00_query`, and reseed all match bootstrap.
    /// Push this node's configuration into the circuit.
    ///
    /// The circuit carries the merge policy so both the live register path and
    /// boot re-registration read ONE source, but neither `Circuit::new` nor
    /// `Circuit::restore` carries configuration — so this must run after every
    /// circuit construction, before anything registers into it.
    pub async fn apply_circuit_policy(&self) {
        let mut circuit = self.processor.write().await;
        circuit.set_merge_views(self.merge_views);
        // Server side only: an ingested body whose `_00_rv` is missing or does
        // not advance gets one that does, so subscribers refetch. The browser
        // circuit must keep versions exactly as its durable store has them.
        circuit.set_monotonic_row_versions(true);
    }

    /// Restored graphs can differ from persisted edges after missed writes.
    /// Replace each graph's memberships, including subscribers and empty views,
    /// before accepting registrations. Never assume surviving edges are current.
    /// (Re)load the query allowlist from `_00_query_allowlist` against the
    /// circuit's current link map. Runs on every Ready transition (entries are
    /// compiled with the link map, so a schema change must recompile them)
    /// and on the table's ingest notification.
    pub async fn refresh_query_allowlist(&self) {
        if !self.query_allowlist.enabled() {
            return;
        }
        let links = self.processor.read().await.link_targets().clone();
        self.query_allowlist
            .reload(self.platform.db.as_ref(), &links)
            .await;
    }

    /// Publish every restored view's whole membership again, as one batch.
    ///
    /// The views came back from `_00_query` and were primed from the rows;
    /// their `_00_list_ref` edges upstream may be stale, missing or
    /// duplicated (a scheduler restart, a half-reclaimed view), so each gets
    /// a full publish, which replaces its edges. One `_00_query` metadata
    /// statement per view rides in a few multi-statement queries, and every
    /// delta goes through one `write_deltas_unlocked` call, which packs them
    /// into transactions of at most `MAX_TX_STATEMENTS`. Per view this used
    /// to be two round trips and one commit: 33 views took 3.5 s on
    /// whitepawn, with ~250 members between them.
    pub async fn republish_restored_views(&self) -> anyhow::Result<()> {
        self.refresh_query_allowlist().await;
        // A standby writes nothing: `POST /handover/promote` republishes what
        // its predecessor's digests do not vouch for.
        if self.is_standby() {
            return Ok(());
        }
        let started = web_time::Instant::now();
        self.set_aside_quarantined_views().await;
        let (views, deltas): (usize, Vec<ViewDelta>) = {
            let circuit = self.processor.read().await;
            let ids = circuit.view_ids();
            let deltas = ids.iter().flat_map(|id| circuit.snapshot_deltas_for_view(id)).collect();
            (ids.len(), deltas)
        };
        let members: usize = deltas.iter().map(|d| d.row_count).sum();
        for chunk in deltas.chunks(VIEW_METADATA_BATCH) {
            let (sql, binds) = view_metadata_batch(chunk);
            let binds: Vec<(&str, Value)> = binds.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
            query_retrying(self.platform.db.as_ref(), &sql, &binds)
                .await
                .map_err(|e| anyhow::anyhow!("view metadata repair failed: {e}"))?;
        }
        let delta_count = deltas.len();
        let (left, failures) = crate::edges::write_deltas_unlocked(
            self.platform.db.as_ref(), deltas, &self.processor, &self.publication_gate, self.ref_mode,
            self.platform.telemetry.as_ref(),
        ).await;
        // A view whose membership the database refuses is quarantined instead
        // of failing the boot: one such view (edges in a retired generation,
        // whitepawn 2026-11-21) otherwise keeps the whole SSP out of service.
        // Anything else left unwritten (a conflict, the database away) still
        // fails it, to be retried.
        let mut refused: Vec<(String, String)> = Vec::new();
        for delta in &left {
            let id = ssp::canonical_query_id(&delta.query_id);
            match failures.get(&id) {
                Some(f) if f.refused => {
                    if !refused.iter().any(|(r, _)| *r == id) {
                        refused.push((id, f.error.clone()));
                    }
                }
                _ => anyhow::bail!("restored view membership repair failed"),
            }
        }
        for (id, error) in &refused {
            self.edge_update_tx.quarantine(id, error, self.platform.db.as_ref(), &self.processor,
                self.platform.telemetry.as_ref()).await;
        }
        info!(
            views,
            deltas = delta_count,
            members,
            ms = started.elapsed().as_millis() as u64,
            "Republished restored views"
        );
        Ok(())
    }

    /// Views an earlier process quarantined (`_00_query.quarantinedAt`, see
    /// [`crate::edges::EdgePublisher::quarantine`]): the publisher learns them,
    /// so their registrations are refused, and they leave the circuit, which a
    /// snapshot restore brings them back into. A cold boot never registered
    /// them (`register_views_from_db` skips the flag). Views this process
    /// quarantined leave it too, should their flag not have been written.
    async fn set_aside_quarantined_views(&self) {
        let rows = match self.platform.db.query(
            "SELECT VALUE [<string>id, <string>(quarantineError ?? '')] FROM _00_query WHERE quarantinedAt != NONE",
            &[],
        ).await {
            Ok(rows) => rows.into_iter().next().and_then(|v| v.as_array().cloned()).unwrap_or_default(),
            Err(e) => {
                warn!(target: "ssp::edges", error = %e, "Could not read quarantined views");
                Vec::new()
            }
        };
        for row in &rows {
            let Some(id) = row.get(0).and_then(|v| v.as_str()) else { continue };
            let error = row.get(1).and_then(|v| v.as_str()).unwrap_or_default();
            // Registered again on the way up, see `prepare_persisted_view`.
            if crate::edges::is_unreadable(error) {
                let key = crate::edges::incantation_key(id);
                if let Err(e) = query_retrying(self.platform.db.as_ref(),
                    "UPDATE type::record('_00_query', $key) SET quarantinedAt = NONE, quarantineError = NONE RETURN NONE",
                    &[("key", json!(key))]).await {
                    warn!(target: "ssp::edges", view_id = %id, error = %e, "Could not lift a quarantine");
                }
                continue;
            }
            self.edge_update_tx.mark_quarantined(id, error);
            warn!(target: "ssp::edges", view_id = %id, error = %error, "View stays quarantined");
        }
        let quarantined = self.edge_update_tx.quarantined_ids();
        if quarantined.is_empty() {
            return;
        }
        let mut circuit = self.processor.write().await;
        for id in quarantined {
            if circuit.is_registered(&id) {
                circuit.detach_subscriber(&id);
            }
        }
    }

    /// Take the node out of service for a warm re-bootstrap: no ingest, no
    /// registrations, every view and graph dropped, every queued edge write
    /// invalidated, and the rows kept. The cluster shell then re-registers
    /// with the scheduler and verifies those rows table by table against its
    /// replica, which is what makes a scheduler restart or a resync directive
    /// cost a hash check instead of a full re-page.
    ///
    /// Views come back from `_00_query` on the way up and operator state is
    /// primed from the rows again, the same as on a cold boot, so nothing
    /// view-shaped has to be trusted across the gap.
    pub async fn reset_views_keep_rows(&self) {
        *self.status.write().await = SspStatus::Bootstrapping;
        {
            let _publication = self.publication_gate.lock().await;
            let mut circuit = self.processor.write().await;
            self.edge_update_tx.invalidate_all();
            let store = std::mem::take(&mut circuit.store);
            *circuit = Circuit::new();
            circuit.store = store;
        }
        self.apply_circuit_policy().await;
    }

    pub async fn reload(&self) -> anyhow::Result<()> {
        *self.status.write().await = SspStatus::Bootstrapping;
        {
            let _publication = self.publication_gate.lock().await;
            let mut circuit = self.processor.write().await;
            self.edge_update_tx.invalidate_all();
            *circuit = Circuit::new();
        }
        self.apply_circuit_policy().await;
        match crate::bootstrap::rebuild_from_db(
            self.platform.db.as_ref(),
            &self.processor,
            self.bootstrap_page_size,
        )
        .await
        {
            Ok(()) => {
                if let Err(e) = self.republish_restored_views().await {
                    *self.status.write().await = SspStatus::Failed;
                    return Err(e);
                }
                *self.status.write().await = SspStatus::Ready;
                Ok(())
            }
            Err(e) => {
                *self.status.write().await = SspStatus::Failed;
                Err(e)
            }
        }
    }

    /// `POST /job/kill` — stop a job.
    ///
    /// - `processing` and in-flight on this SSP: fire the cancellation and let
    ///   the runner write the terminal status (single-writer invariant).
    /// - `pending`/queued (or `processing` owned elsewhere): set a kill flag
    ///   the runner honors at dequeue.
    /// - `success`/`failed`: idempotent no-op.
    pub(crate) async fn job_kill_handler(&self, req: &ApiRequest) -> Option<ApiResponse> {
        // A standby runs no jobs and writes nothing. A retired SSP still may:
        // its in-flight jobs run to completion and stay cancellable.
        if self.is_standby() {
            return self.handover_gate().await;
        }
        let Ok(action) = serde_json::from_slice::<JobActionRequest>(&req.body) else {
            return Some(err_json(422, "bad_body", "invalid job action payload"));
        };
        if !valid_record_id(&action.id) {
            return Some(err_json(400, "bad_id", "id must be 'table:key'"));
        }

        let record = match load_job_record(self.platform.db.as_ref(), &action.id).await {
            Ok(Some(r)) => r,
            Ok(None) => {
                return Some(err_json(404, "not_found", format!("job '{}' not found", action.id)));
            }
            Err(e) => return Some(err_json(500, "db_error", e.to_string())),
        };

        let status = record.get("status").and_then(|v| v.as_str()).unwrap_or("");
        let resp = match status {
            "success" | "failed" => ok_json(
                json!({ "id": action.id, "status": status, "message": "already terminal; no-op" }),
            ),
            "processing" => {
                if self.job_control.cancel_inflight(&action.id) {
                    ok_json(json!({ "id": action.id, "status": "cancelling", "message": "cancelling in-flight request" }))
                } else {
                    // Processing, but not in-flight on this SSP (cluster:
                    // another SSP owns it, or a stale row). Flag it so any
                    // later re-enqueue is dropped, and report it wasn't local.
                    self.job_control.mark_killed_pending(&action.id);
                    ok_json(json!({ "id": action.id, "status": "processing", "message": "not in-flight on this ssp; kill flag set" }))
                }
            }
            _ => {
                // pending / unknown. Two cooperating actions, in this order:
                //  1. Set the drop-flag first, so a queued copy fails at dequeue
                //     (runner is the sole status writer there — no clobber).
                //  2. Also terminalize the row directly *iff* still pending
                //     (pickup is CREATE-only; an orphaned pending row is never
                //     enqueued, so the flag alone would be a no-op forever).
                self.job_control.mark_killed_pending(&action.id);
                let error_entry = json!({ "code": "killed", "reason": "killed by operator" });
                match fail_if_pending_helper(self.platform.db.as_ref(), &action.id, error_entry).await {
                    Ok(true) => ok_json(
                        json!({ "id": action.id, "status": "failed", "message": "killed pending job" }),
                    ),
                    Ok(false) => ok_json(
                        // Not pending at write time (raced to 'processing', or
                        // already terminal). The flag still guards a queued copy.
                        json!({ "id": action.id, "status": status, "message": "kill flag set; will fail at dequeue" }),
                    ),
                    Err(e) => err_json(500, "db_error", e.to_string()),
                }
            }
        };
        Some(resp)
    }

    /// `POST /job/retry` — re-run a terminal (`failed`/`success`) job. Resets
    /// the row and re-enqueues a fresh `JobEntry` directly, because a plain
    /// `UPDATE` would not re-trigger the CREATE-gated ingest path.
    pub(crate) async fn job_retry_handler(&self, req: &ApiRequest) -> Option<ApiResponse> {
        // A new execution is a new claim: not on a standby or a retired SSP.
        if let Some(refused) = self.handover_gate().await {
            return Some(refused);
        }
        let Ok(action) = serde_json::from_slice::<JobActionRequest>(&req.body) else {
            return Some(err_json(422, "bad_body", "invalid job action payload"));
        };
        let Some((table, _)) = action.id.split_once(':') else {
            return Some(err_json(400, "bad_id", "id must be 'table:key'"));
        };

        let Some(backend) = self.job_config.job_tables.get(table).cloned() else {
            return Some(err_json(
                404,
                "unknown_table",
                format!("no job backend configured for table '{}'", table),
            ));
        };

        let record = match load_job_record(self.platform.db.as_ref(), &action.id).await {
            Ok(Some(r)) => r,
            Ok(None) => {
                return Some(err_json(404, "not_found", format!("job '{}' not found", action.id)));
            }
            Err(e) => return Some(err_json(500, "db_error", e.to_string())),
        };

        let status = record.get("status").and_then(|v| v.as_str()).unwrap_or("");
        if status != "failed" && status != "success" {
            return Some(err_json(
                409,
                "not_terminal",
                format!("cannot retry job in '{}' state; only 'failed'/'success'", status),
            ));
        }

        // Clear any stale kill flag so the re-enqueued job isn't dropped at
        // dequeue. Order matters: remove the flag BEFORE re-enqueueing.
        self.job_control.take_killed_pending(&action.id);

        if let Err(e) = reset_for_retry_helper(self.platform.db.as_ref(), &action.id).await {
            return Some(err_json(500, "db_error", e.to_string()));
        }

        // Rebuild the JobEntry. `from_record` copies `retries` from the
        // (pre-reset) snapshot, so force it to 0 to honor the retry budget.
        let timeout_override = record.get("timeout").and_then(|v| v.as_u64()).map(|v| v as u32);
        let mut job = JobEntry::from_record(
            action.id.clone(),
            backend.base_url.clone(),
            backend.auth_token.clone(),
            &record,
            backend.effective_timeout(timeout_override),
        );
        job.retries = 0;

        // Through admission, which also carries the `mark_enqueued` guard
        // against a concurrent retry or recovery sweep taking the same id.
        // Refused means the table is at its limit: the row is `pending` again
        // after the reset above, so the drain picks it up in its turn.
        let message = if self.job_dispatcher.try_admit(job).await {
            "re-enqueued"
        } else {
            self.job_dispatcher.note_backlog(table);
            "queued"
        };

        Some(ok_json(json!({ "id": action.id, "status": "pending", "message": message })))
    }

    /// `POST /job/recover` — cluster recovery entry point. This SSP takes
    /// ownership (`assignee = ssp_id`) and re-enqueues through the same
    /// `enqueue_recovered` path as the singlenode sweep, so `mark_enqueued`
    /// still guarantees a job already moving here is never double-executed.
    /// Only acts on rows that are still `pending`.
    async fn job_recover_handler(&self, req: &ApiRequest) -> Option<ApiResponse> {
        if let Some(refused) = self.handover_gate().await {
            return Some(refused);
        }
        let Ok(action) = serde_json::from_slice::<JobActionRequest>(&req.body) else {
            return Some(err_json(422, "bad_body", "invalid job action payload"));
        };
        let Some((table, _)) = action.id.split_once(':') else {
            return Some(err_json(400, "bad_id", "id must be 'table:key'"));
        };

        let Some(backend) = self.job_config.job_tables.get(table).cloned() else {
            return Some(err_json(
                404,
                "unknown_table",
                format!("no job backend configured for table '{}'", table),
            ));
        };

        let record = match load_job_record(self.platform.db.as_ref(), &action.id).await {
            Ok(Some(r)) => r,
            Ok(None) => {
                return Some(err_json(404, "not_found", format!("job '{}' not found", action.id)));
            }
            Err(e) => return Some(err_json(500, "db_error", e.to_string())),
        };

        // Only recover rows still pending. Anything else (terminal, or
        // processing the scheduler hasn't reset) is left alone so we never
        // re-run a finished or killed job on a race.
        let status = record.get("status").and_then(|v| v.as_str()).unwrap_or("");
        if status != "pending" {
            return Some(ok_json(
                json!({ "id": action.id, "status": status, "message": "not pending; recover skipped" }),
            ));
        }

        // Take ownership before enqueueing so the scheduler sweep sees this
        // SSP as the new owner on its next pass and stops re-dispatching.
        if let Err(e) =
            set_assignee_helper(self.platform.db.as_ref(), &action.id, &self.ssp_id).await
        {
            warn!(job_id = %action.id, error = %e, "Failed to persist assignee on recover");
        }

        let message = if enqueue_recovered(&self.job_dispatcher, &backend, &action.id, &record).await
        {
            "re-enqueued"
        } else {
            // Already queued or in-flight on this SSP (idempotent no-op), or the
            // table is at its limit. Either way the row keeps its place in the
            // backlog and needs no further action from the caller.
            self.job_dispatcher.note_backlog(table);
            "already queued"
        };
        Some(ok_json(json!({ "id": action.id, "status": "pending", "message": message })))
    }

    fn status_str(status: SspStatus) -> &'static str {
        match status {
            SspStatus::Bootstrapping => "bootstrapping",
            SspStatus::Ready => "ready",
            SspStatus::Failed => "failed",
            SspStatus::Stopping => "stopping",
            SspStatus::Retired => "retired",
        }
    }

    /// Health check. In standalone mode with a backend health monitor active,
    /// mirrors the scheduler's aggregation: healthy / degraded / unavailable
    /// derived from SSP readiness plus backend health counts.
    async fn health_handler(&self) -> ApiResponse {
        let status = *self.status.read().await;
        let ssp_ready = status == SspStatus::Ready;
        let status_str = Self::status_str(status);
        let standby = self.is_standby();

        // `status` deliberately still reflects only bootstrap state. The
        // scheduler's bootstrap handshake compares it to the literal "ready"
        // and the cloud autoheal destroys a container whose probe fails, so a
        // wedged database must NOT flip this field or 503 the endpoint —
        // otherwise a slow SurrealDB gets "healed" by having its SSP deleted.
        // It is reported alongside instead, where an operator and the admin
        // dashboard can see it. `Lagging` on the scheduler side remains the
        // signal that actually takes an SSP out of rotation.
        let db_stall = match self.platform.db.connection() {
            crate::ports::DbConnection::Stalled {
                consecutive_timeouts,
            } => Some(consecutive_timeouts),
            _ => None,
        };

        let Some(backend_health) = &self.backend_health else {
            // Cluster mode (or no monitor): historical shape, plus `db` only
            // when there is something wrong to report.
            //
            // A retired SSP answers 200: it is alive and deliberately not
            // serving, waiting to be stopped. A failing probe would have the
            // cloud's autoheal recreate it, and a recreated predecessor
            // registers all over again.
            let http_status = if ssp_ready || status == SspStatus::Retired { 200 } else { 503 };
            let mut body = json!({ "status": status_str });
            if standby {
                body["standby"] = json!(true);
            }
            if let Some(consecutive_timeouts) = db_stall {
                body["db"] = json!({
                    "status": "stalled",
                    "consecutive_timeouts": consecutive_timeouts,
                });
            }
            return ApiResponse::json(http_status, body);
        };

        let c = backend_health.counts().await;
        let all_backends_ok = c.total == 0 || c.healthy == c.total;
        let all_backends_down = c.total > 0 && (c.unreachable + c.unhealthy) == c.total;

        // Same classification as the scheduler's /health, with this SSP's
        // readiness standing in for the pool's ready count.
        let (http_status, aggregate) = if ssp_ready && all_backends_ok {
            (200, "healthy")
        } else if !ssp_ready || all_backends_down {
            (503, "unavailable")
        } else {
            (200, "degraded")
        };

        let mut body = json!({
            "status": aggregate,
            "ssp": { "status": status_str },
            "backends": {
                "healthy": c.healthy,
                "unhealthy": c.unhealthy,
                "unreachable": c.unreachable,
                "total": c.total,
            }
        });
        if standby {
            body["ssp"]["standby"] = json!(true);
        }
        if let Some(consecutive_timeouts) = db_stall {
            body["db"] = json!({
                "status": "stalled",
                "consecutive_timeouts": consecutive_timeouts,
            });
        }
        ApiResponse::json(http_status, body)
    }

    /// Update backend health check configs at runtime (standalone only — in
    /// cluster mode the scheduler owns `PUT /backends`).
    async fn update_backends_handler(&self, req: &ApiRequest) -> Option<ApiResponse> {
        let Some(backend_health) = &self.backend_health else {
            return Some(err_json(
                409,
                "no_monitor",
                "backend health monitor not active (cluster mode — use the scheduler's /backends)",
            ));
        };
        let Ok(specs) = serde_json::from_slice::<Vec<crate::ports::BackendSpec>>(&req.body) else {
            return Some(err_json(422, "bad_body", "invalid backends payload"));
        };
        info!(count = specs.len(), "Updating backend configs via PUT /backends");
        backend_health.update(specs).await;
        Some(ok_json(Value::Null))
    }

    /// Build the single-entity `/info` array (shared by `/info` and
    /// `/info/text`).
    pub(crate) async fn info_value(&self) -> Value {
        let status_str = Self::status_str(*self.status.read().await);
        let circuit = self.processor.read().await;

        let circuit_tables: serde_json::Map<String, Value> = circuit
            .table_record_counts()
            .into_iter()
            .map(|(t, c)| (t, Value::from(c)))
            .collect();

        // Per-table content hashes — bit-identical to scheduler hashes when
        // the circuit is in sync with the frozen snapshot. Used by `spky
        // verify` and the bootstrap integrity check. The `x3:` set-hash the
        // circuit already maintains per collection: O(tables) to read, where
        // the sorted digest walked every row on each status call.
        let circuit_hashes: serde_json::Map<String, Value> = circuit
            .compute_catchup_hashes()
            .into_iter()
            .map(|(t, h)| (t, Value::String(h)))
            .collect();

        // Per-table incremental XOR set-hashes (`x3:`), maintained per ingest.
        // The scheduler reconstructs these at the catch-up cut M to verify a
        // rejoining SSP before routing live traffic to it.
        let catchup_hashes: serde_json::Map<String, Value> = circuit
            .compute_catchup_hashes()
            .into_iter()
            .map(|(t, h)| (t, Value::String(h)))
            .collect();

        let ref_mode_str = match self.ref_mode {
            ssp_protocol::RefMode::Single => "single",
            ssp_protocol::RefMode::Dedicated => "dedicated",
        };

        let env_vars: serde_json::Map<String, Value> = self
            .info_env
            .iter()
            .map(|(k, v)| (k.clone(), Value::String(v.clone())))
            .collect();

        let uptime_seconds = crate::now_epoch_ms().saturating_sub(self.start_epoch_ms) / 1000;
        let standby = self.is_standby();
        let bootstrap_warnings = self.bootstrap_warnings.read().await.clone();
        let query_allowlist = self.query_allowlist.info().await;

        let mut info = json!([
            {
                "entity": "ssp",
                "id": self.ssp_id,
                "ip": self.advertise_ip,
                "status": status_str,
                "views": circuit.view_count(),
                "version": self.version,
                "surrealdb_version": self.surrealdb_version,
                "uptime_seconds": uptime_seconds,
                // Wasm linear memory (the high-water mark a Durable Object's
                // 128 MB counts), `null` off wasm. Public like the rest of
                // `/info`, so memory growth shows without the admin secret.
                "linear_memory_bytes": linear_memory_bytes(),
                "publication": publication_summary(&self.edge_update_tx.snapshot()),
                "last_heartbeat_seconds_ago": null,
                "circuit_tables": circuit_tables,
                "circuit_hashes": circuit_hashes,
                "catchup_hashes": catchup_hashes,
                "ref_mode": ref_mode_str,
                "env": env_vars,
                "bootstrap_warnings": bootstrap_warnings,
                "query_allowlist": query_allowlist,
                "push": self.push_engine.as_ref().map(|e| serde_json::to_value(e.status()).unwrap_or(Value::Null)),
                "crdt": self.crdt.info(),
            }
        ]);
        if standby {
            info[0]["standby"] = json!(true);
        }
        info
    }

    async fn info_handler(&self) -> ApiResponse {
        ok_json(self.info_value().await)
    }

    /// `/info/text` — the same entity list serialized to a JSON string and
    /// served as `text/plain`. SurrealDB's `/spooky` custom API proxies this
    /// via `http::get` and passes the body through verbatim, so it must
    /// already be valid JSON text.
    async fn info_text_handler(&self) -> ApiResponse {
        let body = serde_json::to_string(&self.info_value().await).unwrap_or_else(|_| "[]".into());
        ApiResponse::text(200, "text/plain", body)
    }

    /// Debug: cache state for one view.
    async fn debug_view_handler(&self, view_id: &str) -> ApiResponse {
        let circuit = self.processor.read().await;
        if let Some(view) = circuit.get_view(view_id) {
            let cache_summary: Vec<_> = view
                .cache
                .iter()
                .map(|(k, &w)| json!({ "key": k, "weight": w }))
                .collect();
            ok_json(json!({
                "view_id": view_id,
                "cache_size": view.cache.len(),
                "last_hash": view.last_hash,
                "format": format!("{:?}", view.format),
                "cache": cache_summary,
                "subquery_tables": view.subquery_tables,
                "referenced_tables": view.referenced_tables,
                "content_generation": view.content_generation,
                "subquery_cache": view.subquery_cache.iter()
                    .map(|(k, (pk, alias))| json!({"key": k, "parent_key": pk, "alias": alias}))
                    .collect::<Vec<_>>(),
            }))
        } else {
            ok_json(json!({ "error": "View not found" }))
        }
    }

    /// Debug: dump one table's circuit rows as `{ raw_id: json }`. The
    /// scheduler fetches this on a persistent catch-up hash mismatch to diff
    /// its reconstructed projection against the circuit row-by-row.
    ///
    /// Bounded by [`CATCHUP_ROWS_DUMP_LIMIT`] and sorted by id, with
    /// `truncated` and `max_id` telling the caller how far the answer is
    /// authoritative. See `Circuit::dump_table_rows` for why an unordered
    /// truncation would be actively misleading here.
    async fn debug_catchup_rows_handler(&self, table: &str) -> ApiResponse {
        let (rows, truncated) = {
            let circuit = self.processor.read().await;
            circuit.dump_table_rows(table, CATCHUP_ROWS_DUMP_LIMIT)
        };
        let max_id = rows.last().map(|(id, _)| id.clone());
        let rows: serde_json::Map<String, Value> = rows.into_iter().collect();
        ok_json(json!({
            "table": table,
            "rows": rows,
            "truncated": truncated,
            "max_id": max_id,
        }))
    }

    /// Debug: last `_00_heartbeat` probe seen (e2e heartbeat observation
    /// point). Nulls until the first probe write arrives after boot.
    fn debug_heartbeat_handler(&self) -> ApiResponse {
        let seen = *self.last_heartbeat_seen.lock().unwrap();
        match seen {
            Some((hb_seq, received_at_ms)) => ok_json(json!({
                "hb_seq": hb_seq,
                "received_at_ms": received_at_ms,
            })),
            None => ok_json(json!({
                "hb_seq": Value::Null,
                "received_at_ms": Value::Null,
            })),
        }
    }

    /// Debug: dependency map + store overview.
    async fn debug_deps_handler(&self) -> ApiResponse {
        let circuit = self.processor.read().await;
        ok_json(json!({
            "dependency_map": circuit.dependency_map_dump(),
            "tables_in_store": circuit.table_names(),
            "view_count": circuit.view_count(),
        }))
    }

    /// Debug: estimated heap footprint, attributed per table and per view.
    ///
    /// Deliberately not folded into `/info`: that route is unauthenticated,
    /// and this one walks every row in the store to produce its numbers.
    ///
    /// The estimates come from `ssp::size` and are meant to be read as deltas
    /// (which component moved, and by how much) rather than as allocator-exact
    /// totals — see that module for the reasoning.
    async fn debug_memory_handler(&self) -> ApiResponse {
        let (report, graphs, subscribers, merging) = {
            let circuit = self.processor.read().await;
            (
                circuit.size_report(),
                circuit.graph_count(),
                circuit.subscriber_count(),
                circuit.merge_views(),
            )
        };
        ok_json(json!({
            "total_bytes": report.total_bytes(),
            // What a wasm host is charged for (a Cloudflare Durable Object's
            // 128 MB counts it): linear memory only grows, so this is the high
            // water mark of everything the node ever held at once, not an
            // estimate. `null` off wasm.
            "linear_memory_bytes": linear_memory_bytes(),
            // The merge win, measured rather than inferred: `views` counts
            // registrations, `graphs` counts operator DAGs, and the gap is what
            // sharing saved. Equal counts with `merging` true means nothing
            // merged, which is a finding, not a formality.
            "merging": merging,
            "graphs": graphs,
            "subscribers": subscribers,
            "store_bytes": report.store_bytes,
            "query_bytes": report.query_bytes,
            "tables": report.tables.iter().map(|t| json!({
                "table": t.table,
                "rows": t.rows,
                "rows_bytes": t.rows_bytes,
                "index_bytes": t.index_bytes,
                "zset_bytes": t.zset_bytes,
                "secondary_indexes": t.secondary_indexes,
                "secondary_index_bytes": t.secondary_index_bytes,
                "total_bytes": t.total_bytes(),
                "bytes_per_row": t.bytes_per_row(),
            })).collect::<Vec<_>>(),
            "views": report.views.iter().map(|v| json!({
                "query_id": v.query_id,
                "auth_id": v.auth_id,
                "cached_records": v.cached_records,
                "view_bytes": v.view_bytes,
                "operator_bytes": v.operator_bytes,
                "total_bytes": v.total_bytes(),
            })).collect::<Vec<_>>(),
        }))
    }

    /// 503 with the `SspError` shape when the SSP isn't `Ready`.
    async fn ready_gate(&self) -> Option<ApiResponse> {
        let status = *self.status.read().await;
        if status == SspStatus::Retired {
            return Some(err_json(
                503,
                crate::status::error_codes::RETIRED,
                "SSP is retired; its successor serves this tenant",
            ));
        }
        if status != SspStatus::Ready {
            return Some(ApiResponse::json(
                503,
                json!({
                    "code": crate::status::error_codes::NOT_READY,
                    "message": format!("SSP is in {:?} state", status),
                }),
            ));
        }
        None
    }

    /// `POST /view/unregister` — remove a view + delete its `_00_list_ref` edges.
    async fn unregister_view_handler(&self, req: &ApiRequest) -> Option<ApiResponse> {
        if let Some(gate) = self.ready_gate().await {
            return Some(gate);
        }
        let Ok(payload) = serde_json::from_slice::<ssp_protocol::ViewUnregisterRequest>(&req.body)
        else {
            return Some(err_json(422, "bad_body", "invalid unregister payload"));
        };
        debug!("Unregistering view: {}", payload.id);
        // Circuit keys are the bare `<hash>` (see `ssp::canonical_query_id`);
        // callers may send either spelling. `view_metrics` is keyed the same.
        let view_key = ssp::canonical_query_id(&payload.id);
        // A standby follows the registration set (the scheduler forwards it a
        // shadow of every unregister) but the edges are its predecessor's.
        let permit = (!self.is_standby()).then(|| self.cleanup_admission());
        // Its row is gone, so whatever kept a quarantined view's edges
        // unwritable has been dealt with: a new registration of the id starts
        // afresh. The row's delete took its edges, and the quarantine already
        // released it from the circuit.
        let quarantined = self.edge_update_tx.quarantined(&view_key).is_some();
        self.edge_update_tx.release_quarantine(&view_key);
        // No publication gate and no database call here. The caller is the
        // `_00_query` row's delete event (TIMEOUT 10s): behind a slow
        // publication round it timed out, the delete failed, and the TTL sweep
        // paid 10 s per expired view. The edges go through the publication
        // queue instead, behind any round already writing them, and the
        // epoch moved here drops whatever the queue still holds for the view.
        {
            let mut circuit = self.processor.write().await;
            self.edge_update_tx.invalidate_view(&view_key);
            // Read before the release, so the drop targets the right per-user
            // `_00_list_ref_user_<id>`.
            let auth_id = circuit.registration(&view_key).map(|(_, auth)| auth).unwrap_or_default();
            // Release rather than destroy: this graph may be shared with other
            // registrations computing the same thing, and tearing it down would
            // blank their lists. `detach_subscriber` removes it only when this
            // was the last holder. With merging disabled there is never more
            // than one holder, so this is exactly `remove_query`.
            circuit.detach_subscriber(&view_key);
            if let Some(permit) = permit.filter(|_| !quarantined) {
                let cleanup = crate::edges::PublicationCleanup::DropViewEdges {
                    table: crate::tables::list_ref_table(self.ref_mode, &auth_id),
                    view: crate::edges::format_incantation_id(&payload.id),
                };
                self.edge_update_tx.enqueue(permit, Vec::new(), &circuit, None, false, vec![cleanup]);
            }
        }
        self.view_metrics.write().await.remove(&view_key);
        if !quarantined {
            self.platform.telemetry.gauge_add("view_count", -1);
        }

        Some(ok_json(Value::Null))
    }

    /// `POST /view/register` — create/refresh a view and seed its edges.
    /// Drop a view that was registered with no identity, so the caller's own
    /// registration can rebuild it.
    ///
    /// Returns `true` when the view was discarded and the cold path should
    /// run. `false` leaves the warm path to handle the registration as usual:
    /// the view already has an identity, or another registration shares its
    /// operator graph and tearing it down would take that one with it.
    ///
    /// Relabelling is NOT an option here. `prepare_registration_dbsp` bakes
    /// `params.auth.id` into the plan's permission injection, so a view built
    /// with `''` resolved every `$auth.id` predicate against the empty string.
    /// It does not just have its edges in the wrong table, it holds the wrong
    /// rows: `permission = true` tables come out correct while everything
    /// gated on the caller comes out empty. Handing that to a real user
    /// exchanges a blank page for a page that looks populated and is quietly
    /// missing their data, which is strictly harder to notice.
    ///
    /// The stranded edges go too. They carry `auth_id = ''`, so nobody can
    /// read them (`_00_list_ref` is gated `auth_id = $auth.id`) and nothing
    /// would ever clean them up once the row is rebuilt under a real identity.
    async fn discard_view_without_identity(&self, view_id: &str) -> bool {
        // Nearly every join meets a view that has its identity. Checked before
        // the gate: the publisher holds it for a whole round of edge writes,
        // and taking it here put every signed-in warm join behind publication
        // (registrations of 5 to 8 s on Cloudflare under load, 2026-10-22).
        // Checked again under the gate below.
        let without_identity = {
            let circuit = self.processor.read().await;
            matches!(circuit.registration(view_id), Some((_, auth)) if auth.is_empty())
        };
        if !without_identity {
            return false;
        }
        let _publication = self.publication_gate.lock().await;
        let stale_table = {
            let mut circuit = self.processor.write().await;
            match circuit.registration(view_id) {
                Some((_, auth)) if auth.is_empty() => {}
                _ => return false,
            }
            let table = crate::tables::list_ref_table(self.ref_mode, "");
            if circuit.get_view(view_id).is_some() {
                // Merging is off by default, but when it is on another
                // registration may be reading this graph. Leave it alone rather
                // than tear it out from under them; that view is readable by
                // whoever owns it and this caller can wait for its own cold
                // build on the next distinct id.
                if !circuit.subscribers_of(view_id).is_empty() {
                    return false;
                }
                self.edge_update_tx.invalidate_view(view_id);
                circuit.remove_query(view_id);
            } else {
                // A merged subscriber: it holds a claim on someone else's
                // graph, not a graph of its own, so releasing it costs nobody
                // anything. Joining with the caller's identity instead would
                // keep serving it rows computed for the empty one.
                self.edge_update_tx.invalidate_view(view_id);
                circuit.detach_subscriber(view_id);
            }
            table
        };
        self.platform.telemetry.gauge_add("view_count", -1);

        info!(
            target: "ssp::edges",
            view_id = %view_id,
            "View was registered without an identity - rebuilding it for the caller who has one"
        );
        if self.is_standby() {
            return true;
        }

        let cleanup = format!(
            "LET $from = type::record('_00_query', $qid); \
             DELETE {stale_table} WHERE in = $from;"
        );
        if let Err(e) = self
            .platform
            .db
            .query(&cleanup, &[("qid", json!(view_id))])
            .await
        {
            warn!(
                target: "ssp::edges",
                view_id = %view_id,
                table = %stale_table,
                error = %e,
                "Failed to clear edges stranded under the empty identity"
            );
        }
        true
    }

    /// Republish a warm-path view whose `_00_list_ref` rows have gone missing.
    ///
    /// The warm path is deliberately metadata-only, on the stated assumption
    /// that a joiner reads current membership itself out of `_00_list_ref*`.
    /// That holds only while the DB side still matches the circuit, and it
    /// stops matching when a TTL sweep releases a row and its edges while
    /// another holder keeps the graph alive. The next registration then finds
    /// the view in the circuit. Restoring metadata alone would leave no edges
    /// behind the row, so the join must also repair its published membership.
    ///
    /// Verify-then-heal rather than republish-always, because
    /// `edges::build_edge_batch` writes additions with a bare `RELATE`, so
    /// republishing over live edges would duplicate every row. One `SELECT`
    /// per warm registration buys the difference between a transient gap and a
    /// permanent one.
    ///
    /// `view_id` is already canonical (`<hash>`), `incantation_id` is the
    /// `_00_query:<hash>` record id.
    async fn repair_stranded_view(
        &self,
        view_id: &str,
        incantation_id: &str,
        meta: &Value,
        auth_id: &str,
        permit: crate::edges::PublicationPermit,
        metadata_created: bool,
    ) {
        // Read the row count and the STORED auth id: the latter is what
        // `build_edge_batch` routes on, so the probe has to look in the same
        // table a republish would write to.
        // A merged subscriber reads its owner's graph but publishes under its
        // own identity, so the two come from different places.
        let (graph, expected_rows, view_auth) = {
            let circuit = self.processor.read().await;
            let Some((graph, auth)) = circuit.registration(view_id) else { return };
            match circuit.get_view(&graph) {
                Some(v) => (graph, v.cache.len() as i64, auth),
                None => return,
            }
        };
        let list_ref = crate::tables::list_ref_table(self.ref_mode, &view_auth);
        let probe = format!(
            "LET $from = type::record('_00_query', $qid); \
             SELECT VALUE count() FROM {list_ref} WHERE in = $from GROUP ALL; \
             SELECT VALUE count() FROM _00_query WHERE id = $from GROUP ALL;"
        );
        let count_at = |results: &Vec<Value>, idx: usize| -> i64 {
            results
                .get(idx)
                .and_then(|v| v.as_array())
                .and_then(|rows| rows.first())
                .and_then(|v| v.as_i64())
                .unwrap_or(0)
        };
        let (edge_count, row_present) = match self
            .platform
            .db
            .query(&probe, &[("qid", json!(view_id))])
            .await
        {
            Ok(results) => (count_at(&results, 1), count_at(&results, 2) > 0),
            Err(e) => {
                // Unknown state. Do NOT republish blind: duplicate edges are a
                // worse failure than the stall this is guarding against.
                warn!(
                    target: "ssp::edges",
                    view_id = %view_id,
                    error = %e,
                    "Stranded-view probe failed; leaving the view untouched"
                );
                return;
            }
        };
        // Healthy: the row is there, and either it has edges or the view is
        // genuinely empty (`rowCount = 0` is then the truth, not a default
        // standing in for one).
        if !metadata_created && row_present && (expected_rows == 0 || edge_count > 0) {
            return;
        }
        // No edges yet, but a publication for this view is already queued or
        // being written: that is the repair. Queuing another full snapshot on
        // every re-registration piled them up behind a slow queue. A missing
        // row is different: deleting it dropped its edges, so it needs one.
        if row_present && self.edge_update_tx.has_pending(view_id) {
            return;
        }

        warn!(
            target: "ssp::edges",
            view_id = %view_id,
            expected_rows,
            edge_count,
            row_present,
            list_ref = %list_ref,
            "Re-registered view is not backed by the DB - republishing from the live view"
        );

        // Rebuild the row after a sweep removed its edges while the graph
        // remained live. The warm metadata UPSERT preserves existing fields;
        // this repair also restores the truthful row count and publish state.
        // Rebuild the whole row,
        // with the same fields the cold path writes (minus `registrationTime`,
        // which belongs to a real registration).
        //
        // `rowCount` rides along in the same statement: it is how the client
        // tells "no results" from "edges still flushing", so it must be true
        // before the edges land, never after.
        let meta_str = |key: &str| meta.get(key).and_then(|v| v.as_str()).unwrap_or_default();
        let stmt = "UPSERT type::record($id) SET clientId = <string>$clientId, \
                    auth_id = <string>$authId, surql = <string>$surql, params = $params, \
                    ttl = (IF ttl = NONE OR <duration>$ttl > ttl { <duration>$ttl } ELSE { ttl }), \
                    lastActiveAt = <datetime>$lastActiveAt, \
                    rowCount = <int>$rowCount, state = <string>$state, \
                    subscribers = array::append( \
                        array::filter(subscribers ?? [], |$s| \
                            <string>$s.id != $sid \
                            AND <datetime>$s.seenAt + (IF ttl = NONE OR <duration>$ttl > ttl { <duration>$ttl } ELSE { ttl }) > time::now()), \
                        { id: $sid, seenAt: time::now() })";
        if let Err(e) = query_retrying(
                self.platform.db.as_ref(), stmt,
                &[
                    ("id", json!(incantation_id)),
                    ("clientId", json!(meta_str("clientId"))),
                    ("sid", json!(meta_str("clientId"))),
                    ("authId", json!(if view_auth.is_empty() { auth_id } else { &view_auth })),
                    ("surql", json!(meta_str("sql"))),
                    ("params", meta.get("safe_params").cloned().unwrap_or(Value::Null)),
                    ("ttl", json!(meta_str("ttl"))),
                    ("lastActiveAt", json!(meta_str("lastActiveAt"))),
                    ("rowCount", json!(expected_rows)),
                    // The republished snapshot below is a full publish, so the
                    // flusher flips this to `ready` once the edges are in.
                    // Nothing to republish for an empty view: ready now.
                    ("state", json!(if expected_rows == 0 { "ready" } else { "materializing" })),
                ],
            )
            .await
        {
            error!(
                view_id = %view_id,
                error = %e,
                "Failed to rebuild the _00_query row for a stranded view"
            );
            return;
        }

        if expected_rows == 0 {
            return;
        }

        // Snapshot the live view rather than rebuilding it: `snapshot_delta`
        // clones the cache and leaves the graph and dependency map alone,
        // which is exactly what the early return above exists to protect.
        {
            let circuit = self.processor.read().await;
            if !self.edge_update_tx.is_current(&permit) { return; }
            if let Some(delta) = circuit.snapshot_delta_from(&graph, view_id.to_string(), view_auth) {
                self.edge_update_tx.enqueue(permit, vec![delta], &circuit, None, false, vec![]);
            }
        }
        self.platform.telemetry.counter("stranded_view_repaired", 1);
    }

    /// Parse a registration and inject each scanned table's permission,
    /// against the circuit's current schema.
    async fn prepare_registration(&self, payload: Value, stages: &mut crate::view_metrics::RegistrationStages) -> anyhow::Result<ssp::service::view::DbspRegistrationData> {
        let wait = web_time::Instant::now();
        let circuit = self.processor.read().await;
        stages.lock_wait_ms += wait.elapsed().as_secs_f64() * 1000.0;
        let hold = web_time::Instant::now();
        let prepared = ssp::service::view::prepare_registration_dbsp(
            payload,
            circuit.permissions(),
            circuit.link_targets(),
            circuit.opaque_fields(),
        );
        stages.lock_hold_ms += hold.elapsed().as_secs_f64() * 1000.0;
        prepared
    }

    async fn join_registered_view(
        &self,
        data: &ssp::service::view::DbspRegistrationData,
        auth_id: &str,
        incantation_id: &str,
        permit: crate::edges::PublicationPermit,
        mut stages: crate::view_metrics::RegistrationStages,
        request_start: web_time::Instant,
    ) -> Option<ApiResponse> {
        let standby = self.is_standby();
        let meta_str = |k: &str| data.metadata.get(k).and_then(|v| v.as_str()).unwrap_or("").to_string();
        // A second (or tenth) session subscribing to a view that already
        // exists. This is the SHARED path and it is deliberately
        // metadata-only: calling `add_query_with_auth` again would
        // `views.insert` over the live view, discarding its cache and
        // subquery state, and push the query id onto the dependency map a
        // second time so every ingest stepped it twice.
        //
        // The joiner does not need a re-publish. It reads current
        // membership itself with a SELECT over `_00_list_ref*`, and the
        // `rowCount` written below on the cold path is what lets it tell
        // "no results" from "edges still flushing".
        let wait = web_time::Instant::now();
        let existing_registration = {
            let circuit = self.processor.read().await;
            stages.lock_wait_ms += wait.elapsed().as_secs_f64() * 1000.0;
            let hold = web_time::Instant::now();
            let existing = circuit.registration(&data.plan.id).map(|(owner, auth)| {
                let (rows, shape) = circuit.get_view(&owner).map_or((0, data.shape.clone()), |view| {
                    (view.cache.len(), ssp::allowlist::Shape::of(&view.plan.root))
                });
                (auth, rows, shape, circuit.view_index_uses(&data.plan.id))
            });
            stages.lock_hold_ms += hold.elapsed().as_secs_f64() * 1000.0;
            existing
        };

        // Query ids are derived from (surql, params, auth), so a caller
        // arriving at someone else's view means the id was guessed or
        // forged. Refuse rather than adopt it: the view's plan was
        // permission-injected for the OTHER user's identity, so serving it
        // here would hand them that user's rows.
        //
        // An EMPTY `auth_id` is not such a caller and must not be refused.
        // It means the registration asserted no identity at all, which
        // happens routinely: `fn::query::register` sends
        // `<string>($auth.id OR '')`, so any re-registration issued while
        // the session's auth is not (yet) established carries ''. Observed
        // in production after a SurrealDB restart — every client re-registered
        // with '' mid-reconnect, every one was refused 409, and their views
        // never came back, which rendered as "not found" on a page that had
        // been working. Treat '' as "no assertion" and let it join; the
        // stored `auth_id` is write-once and the per-user
        // `_00_list_ref_user_<uid>` table still gates what can actually be
        // read back.
        //
        // The converse — an identity-asserting caller meeting a view that
        // holds none — never reaches here: `identity_upgrade` above has
        // already discarded that view so the cold path can rebuild it
        // under the caller's own permission injection.
        if let Some((existing, _, _, _)) = &existing_registration {
            if !auth_id.is_empty() && !existing.is_empty() && existing != auth_id {
                warn!(
                    target: "ssp::edges",
                    view_id = %incantation_id,
                    existing = %existing,
                    attempted = %auth_id,
                    "Refusing to share a view across identities"
                );
                return Some(err_json(
                    409,
                    "auth_mismatch",
                    "This query id belongs to a different identity",
                ));
            }
        }

        info!(target: "ssp::edges", view_id = %incantation_id, "View already existed - joining as an additional subscriber");
        if standby {
            return Some(ok_json(Value::Null));
        }
        // Record this session as a watcher and refresh liveness.
        //
        // A warm join may beat the creating request's metadata write. UPSERT
        // keeps that watcher rather than silently updating no row; fill only
        // absent metadata using the live registration's identity and row count.
        // Existing auth/query/state stay write-once on this path.
        //
        // `ttl` is max-wins so a subscriber asking for a shorter TTL
        // cannot shorten a view another tab is depending on. The bare `ttl`
        // reads below are correct: the field is `TYPE duration`, so
        // `<datetime> + ttl` is valid arithmetic. (`$ttl` the PARAMETER is
        // a string off the register payload, hence the explicit
        // `<duration>` cast on that side only.)
        //
        // `OWNER_GUARD` goes first: an anonymous row joins only the page that
        // owns it, so a guest who read this id off `_00_list_ref_anon` is
        // refused here instead of being appended to `subscribers`.
        let (stored_auth, row_count, shape, index_uses) = existing_registration
            .unwrap_or_else(|| (auth_id.to_string(), 0, data.shape.clone(), Vec::new()));
        let stmt = ["UPSERT type::record($id) SET ", OWNER_GUARD, ", clientId = <string>$clientId, \
                    auth_id = auth_id ?? <string>$authId, surql = surql ?? <string>$surql, \
                    params = params ?? $params, rowCount = rowCount ?? <int>$rowCount, \
                    state = state ?? <string>$state, \
                    lastActiveAt = <datetime>$lastActiveAt, \
                    ttl = (IF ttl = NONE OR <duration>$ttl > ttl { <duration>$ttl } ELSE { ttl }), \
                    subscribers = array::append( \
                        array::filter(subscribers ?? [], |$s| \
                            <string>$s.id != $sid \
                            AND <datetime>$s.seenAt + ttl > time::now()), \
                        { id: $sid, seenAt: time::now() }) RETURN BEFORE"].concat();
        let metadata_start = web_time::Instant::now();
        let previous = query_retrying(
                self.platform.db.as_ref(), &stmt,
                &[
                    ("id", json!(incantation_id)),
                    ("clientId", json!(meta_str("clientId"))),
                    ("sid", json!(meta_str("clientId"))),
                    ("ownerHash", owner_hash_binding(&stored_auth, &data.metadata)),
                    ("authId", json!(stored_auth)),
                    ("surql", json!(meta_str("sql"))),
                    ("params", data.metadata.get("safe_params").cloned().unwrap_or(Value::Null)),
                    ("rowCount", json!(row_count)),
                    ("state", json!(if row_count == 0 { "ready" } else { "materializing" })),
                    ("ttl", json!(meta_str("ttl"))),
                    ("lastActiveAt", json!(meta_str("lastActiveAt"))),
                ],
            )
            .await;
        let metadata_created = match previous {
            Ok(rows) => rows.first().map_or(true, |row| row.is_null() || row.as_array().is_some_and(|rows| rows.iter().all(Value::is_null))),
            Err(e) if is_owner_mismatch(&e) => {
                warn!(
                    target: "ssp::policy",
                    view_id = %incantation_id,
                    "Refusing to join an anonymous view without its owner's secret"
                );
                return Some(owner_mismatch_response());
            }
            Err(e) => {
                error!("Failed to update incantation metadata: {}", e);
                false
            }
        };

        // The metadata write above is all the warm path used to do. That
        // assumes the DB still holds the edges this view published when it
        // was cold — see `repair_stranded_view` for when it does not.
        self.repair_stranded_view(&data.plan.id, &incantation_id, &data.metadata, &auth_id, permit, metadata_created)
            .await;
        stages.metadata_db_ms += metadata_start.elapsed().as_secs_f64() * 1000.0;
        self.record_registration_metrics(&data.plan.id, &shape, &index_uses, row_count as i64, stages, request_start).await;

        Some(ok_json(Value::Null))
    }

    async fn record_registration_metrics(
        &self,
        view_id: &str,
        shape: &ssp::allowlist::Shape,
        indexes: &[(String, String)],
        row_count: i64,
        mut stages: crate::view_metrics::RegistrationStages,
        request_start: web_time::Instant,
    ) {
        stages.request_ms = request_start.elapsed().as_secs_f64() * 1000.0;
        self.index_demand.note(indexes, crate::now_epoch_ms());
        {
            let mut metrics = self.view_metrics.write().await;
            let state = metrics.entry(view_id.to_string()).or_insert_with(|| {
                let mut state = crate::view_metrics::ViewMetricsState::default();
                state.row_count = row_count.max(0) as usize;
                state
            });
            state.registration = Some(stages.clone());
            state.dirty = true;
        }
        if stages.request_ms >= crate::view_metrics::SLOW_REGISTRATION_MS {
            let evidence = crate::view_metrics::slow_registration_evidence(
                shape, self.version, indexes, row_count, &stages,
            );
            crate::view_metrics::spawn_slow_evidence(&self.platform, evidence);
        }
    }

    async fn register_view_handler(&self, req: &ApiRequest) -> Option<ApiResponse> {
        use ssp::circuit::view::OutputFormat;
        let request_start = web_time::Instant::now();
        let mut stages = crate::view_metrics::RegistrationStages::default();

        if let Some(gate) = self.ready_gate().await {
            return Some(gate);
        }
        let Some(mut permit) = self.registration_admission(req.body.len()) else {
            return Some(err_json(503, "publication_backlog", "Publication backlog is full; retry this request"));
        };
        let Ok(payload) = serde_json::from_slice::<Value>(&req.body) else {
            return Some(err_json(422, "bad_body", "invalid register payload"));
        };

        // Parse + validate under the read lock (permission injection). Failures
        // are 400 with the offending table named.
        let mut prepared = self.prepare_registration(payload.clone(), &mut stages).await;
        // A table this circuit holds no schema for is, right after a deploy,
        // most likely one the deploy just added and the schema poll has not
        // seen yet: a root scan on it was default-denied, a subquery on it
        // degraded to empty for the life of the view. Refresh the schema and
        // prepare once more if that changed anything. The publication place is
        // released meanwhile; a refresh must never wait behind our own permit.
        let unknown = match &prepared {
            Ok(d) => !self.unknown_tables(&d.plan.root).await.is_empty(),
            Err(_) => true,
        };
        if unknown {
            drop(permit);
            if self.refresh_schema_on_miss().await {
                prepared = self.prepare_registration(payload, &mut stages).await;
            }
            permit = match self.registration_admission(req.body.len()) {
                Some(p) => p,
                None => return Some(err_json(503, "publication_backlog", "Publication backlog is full; retry this request")),
            };
        }
        let data = match prepared {
            Ok(d) => d,
            Err(e) => {
                error!(target: "ssp::policy", error = %e, "Rejected view registration");
                return Some(err_json(400, "rejected", e.to_string()));
            }
        };
        // A live client's id arrives as `_00_query:<hash>` (SurrealDB
        // stringifies a record id with its table), while boot re-registration
        // and the TTL sweep speak the bare `<hash>`. Canonicalise once here so
        // the circuit lookup, the merge index and `view_metrics` all agree —
        // the circuit enforces this too, but only the value we carry downstream
        // makes the comparisons below correct. See `ssp::canonical_query_id`.
        let mut data = data;
        stages.parse_ms = data.parse_ms;
        data.plan.id = ssp::canonical_query_id(&data.plan.id);

        // A view the publisher quarantined: its edges cannot be written, and
        // admitting it again would only park the same work at the front of
        // the queue. The client gets a definite answer for this one view.
        if let Some(error) = self.edge_update_tx.quarantined(&data.plan.id) {
            warn!(target: "ssp::edges", view_id = %data.plan.id, "Refusing a registration of a quarantined view");
            return Some(err_json(
                409,
                "view_quarantined",
                format!("This view's edges cannot be written ({error}). It stays out of sync until its _00_query row is repaired and deleted."),
            ));
        }

        // Query allowlist: refuse (or log) a shape the app does not ship.
        // Decided on the pre-injection shape, before any DB write, so a
        // refused registration leaves no `_00_query` row behind.
        if self.query_allowlist.enabled() {
            let surql = data.metadata.get("sql").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let (columns, links) = {
                let circuit = self.processor.read().await;
                (circuit.columns().clone(), circuit.link_targets().clone())
            };
            let decision = self
                .query_allowlist
                .decide_with_refresh(&data.shape, &columns, &surql, self.platform.db.as_ref(), &links)
                .await;
            if let ssp::allowlist::Decision::Refused { reason } = decision {
                let table = data.shape.root_table().unwrap_or_default();
                if self.query_allowlist.mode == ssp::allowlist::Mode::Enforce {
                    warn!(target: "ssp::policy", table = %table, surql = %surql, reason = %reason, "Refusing non-allowlisted view registration");
                    return Some(err_json(
                        403,
                        "not_allowlisted",
                        format!("{reason}. Regenerate the allowlist (spky generate) and redeploy."),
                    ));
                }
                warn!(target: "ssp::policy", table = %table, surql = %surql, reason = %reason, "allowlist miss (warn mode): admitted");
            }
        }

        // Auth identity for per-user routing (anon remap when enabled).
        let auth_id = {
            let raw = data.metadata.get("authId").and_then(|v| v.as_str()).unwrap_or("");
            if raw.is_empty() && self.anonymous_live_queries {
                ssp_protocol::ANON_AUTH_ID.to_string()
            } else {
                raw.to_string()
            }
        };

        // A standby (blue/green) computes the registration and writes
        // nothing: no tables, no `_00_query` row, no edges. Its predecessor
        // does all of that for the same registration, which the scheduler
        // forwards to both.
        let standby = self.is_standby();

        // Lazy-define per-user tables (idempotent; no-op in Single mode).
        let tables_start = web_time::Instant::now();
        // Under the publication gate when it issues DDL, so it never runs
        // beside a round writing that table's edges.
        let tables = if standby {
            Ok(())
        } else {
            crate::tables::ensure_user_tables_gated(
                self.platform.db.as_ref(), self.ref_mode, &auth_id, &self.publication_gate,
            ).await
        };
        stages.tables_ms = tables_start.elapsed().as_secs_f64() * 1000.0;
        if let Err(e) = tables {
            // `?` (Debug) prints the whole anyhow chain; `%` showed only the
            // outer context and hid the database's actual reason.
            error!(error = ?e, auth_id = %auth_id, "Failed to ensure per-user tables");
            return Some(err_json(500, "db_error", "Database error"));
        }

        let raw_id = data.metadata.get("id").and_then(|v| v.as_str()).unwrap_or("unknown");
        let incantation_id = crate::edges::format_incantation_id(raw_id);

        // `registration`, not `get_view`: a merged subscriber owns no view of
        // its own, and treating its re-registration as new re-published its
        // whole membership every time (see `Circuit::registration`).
        let view_existed = {
            let circuit = self.processor.read().await;
            circuit.registration(&data.plan.id).is_some()
        };

        // A view registered before its session had an identity is not merely
        // mislabelled. `prepare_registration_dbsp` injects permissions using
        // `params.auth.id`, so its plan resolved every `$auth.id` predicate
        // against '' and it computes the WRONG ROWS: public tables come out
        // right, everything gated on the caller comes out empty. Relabelling
        // such a view would make it readable and silently under-populated,
        // which is harder to notice than the blank page it renders today.
        // Discard it instead and let the cold path below rebuild it with this
        // registration's own, correctly injected plan.
        let identity_start = web_time::Instant::now();
        let identity_upgrade = view_existed
            && !auth_id.is_empty()
            && self.discard_view_without_identity(&data.plan.id).await;
        stages.identity_ms = identity_start.elapsed().as_secs_f64() * 1000.0;

        let meta_str = |k: &str| data.metadata.get(k).and_then(|v| v.as_str()).unwrap_or("").to_string();

        if view_existed && !identity_upgrade {
            stages.prepare_ms = request_start.elapsed().as_secs_f64() * 1000.0;
            return self.join_registered_view(&data, &auth_id, &incantation_id, permit, stages, request_start).await;
        }

        debug!("Registering view: {}", data.plan.id);

        let register_start = web_time::Instant::now();
        stages.prepare_ms = request_start.elapsed().as_secs_f64() * 1000.0;
        // Build a chosen index before taking the exclusive circuit lock, a
        // step at a time. One pass under a single read lock held every write
        // and registration on the SSP for the whole table: a waiting writer
        // queues every later reader behind it, so on staging the first
        // heatmap over 826,719 games held the SSP for 15.8 s. Between steps
        // the lock is free and writes land; they keep the half-built index
        // correct (`Collection::build_index_step`). A first build is still
        // measured separately and must not be mistaken for an inexpensive
        // reused-index registration.
        loop {
            let wait = web_time::Instant::now();
            let circuit = self.processor.read().await;
            stages.lock_wait_ms += wait.elapsed().as_secs_f64() * 1000.0;
            let hold = web_time::Instant::now();
            let (done, built) =
                circuit.prewarm_query_indexes_step(&data.plan, data.safe_params.as_ref(), INDEX_BUILD_STEP);
            drop(circuit);
            stages.index_build_ms += built.index_build_ms;
            stages.indexes_built += built.indexes_built;
            stages.rows_indexed += built.rows_indexed;
            stages.lock_hold_ms += hold.elapsed().as_secs_f64() * 1000.0;
            if done {
                break;
            }
            yield_now().await;
        }
        let wait = web_time::Instant::now();
        let (initial_row_count, initial_state, publication_ready, standby, index_uses) = {
            let mut circuit = self.processor.write().await;
            stages.lock_wait_ms += wait.elapsed().as_secs_f64() * 1000.0;
            let hold = web_time::Instant::now();
            if !self.edge_update_tx.is_current(&permit) || *self.status.read().await != SspStatus::Ready {
                return Some(err_json(503, "publication_epoch", "Circuit restarted; retry registration"));
            }
            // Read again under the lock the enqueue below holds, the lock a
            // promotion flips standby under: the metadata write follows the
            // publication's fate.
            let standby = self.is_standby();
            // The earlier read is only a fast path. Another request may have
            // installed this id or claimed its merge key while we waited.
            // Resolve both under the same writer that installs the graph.
            if let Some((_, existing_auth)) = circuit.registration(&data.plan.id) {
                if !auth_id.is_empty() && !existing_auth.is_empty() && existing_auth != auth_id {
                    return Some(err_json(409, "auth_mismatch", "This query id belongs to a different identity"));
                }
                if !auth_id.is_empty() && existing_auth.is_empty() {
                    return Some(err_json(409, "identity_upgrade", "Identity changed during registration; retry"));
                }
                stages.lock_hold_ms += hold.elapsed().as_secs_f64() * 1000.0;
                drop(circuit);
                return self.join_registered_view(&data, &auth_id, &incantation_id, permit, stages, request_start).await;
            }
            let merge_owner = if circuit.merge_views() {
                circuit.owner_for_merge_key(&data.merge_key)
                    .filter(|owner| *owner != data.plan.id).map(str::to_string)
            } else { None };
            self.edge_update_tx.invalidate_view(&data.plan.id);
            let update = match &merge_owner {
                Some(owner) => {
                    info!(
                        target: "ssp::edges",
                        view_id = %incantation_id,
                        owner = %owner,
                        "Sharing an existing operator graph for an identical computation"
                    );
                    circuit.attach_subscriber(owner, data.plan.id.clone(), auth_id.clone())
                }
                None => {
                    let (delta, timing) = circuit.add_query_with_auth_timed(
                        data.plan.clone(),
                        data.safe_params.clone(),
                        Some(OutputFormat::Streaming),
                        auth_id.clone(),
                    );
                    stages.plan_ms = timing.plan_ms;
                    stages.snapshot_ms = timing.snapshot_ms;
                    stages.index_build_ms += timing.index_build_ms;
                    stages.indexes_built += timing.indexes_built;
                    stages.rows_indexed += timing.rows_indexed;
                    // Claim the key only once the graph exists, or a later
                    // registration would attach to nothing.
                    if circuit.merge_views() {
                        circuit.claim_merge_key(data.merge_key.clone(), data.plan.id.clone());
                    }
                    delta
                }
            };
            // Even an empty registration owns an ordered metadata barrier.
            let update = update.or_else(|| circuit.snapshot_delta(&data.plan.id, auth_id.clone()));
            let row_count = update.as_ref().map(|d| d.row_count as i64).unwrap_or(0);
            let state = crate::edges::publish_state_for(update.as_ref());
            let ready = self.edge_update_tx.enqueue(permit, update.into_iter().collect(), &circuit, None, true, vec![]);
            stages.lock_hold_ms += hold.elapsed().as_secs_f64() * 1000.0;
            let index_uses = circuit.view_index_uses(&data.plan.id);
            (row_count, state, ready, standby, index_uses)
        };
        let registration_time_ms = register_start.elapsed().as_secs_f64() * 1000.0;
        self.platform.telemetry.gauge_add("view_count", 1);

        // Seed an empty per-view metrics slot.
        self.view_metrics
            .write()
            .await
            .entry(data.plan.id.clone())
            .or_insert_with(|| {
                let mut state = crate::view_metrics::ViewMetricsState::default();
                state.row_count = initial_row_count as usize;
                state
            });

        if standby {
            return Some(ok_json(Value::Null));
        }

        let params = data.metadata.get("safe_params").cloned().unwrap_or(Value::Null);
        // Publish state for the client. A delta with anything to write goes to
        // the flusher, which flips the row to `ready` in the same transaction
        // as the edges; a delta with nothing to write is skipped by
        // `build_edge_batch`, so the row has to be born `ready` here or it
        // would say `materializing` forever.

        // createdAt is DEFAULT time::now() READONLY (set only on insert);
        // counters default to 0 if absent.
        // The creating session is also the first subscriber. A warm join may
        // have created the row while this request awaited metadata, so TTL
        // remains max-wins here too and existing watchers are retained.
        //
        // A cold registration can still meet an existing row: the view went
        // with an SSP that died, or the circuit lost it while the row stayed.
        // `OWNER_GUARD` refuses a stranger there too, before this write could
        // hand them the row; the view built above is then rolled back below.
        let stmt = ["UPSERT type::record($id) SET ", OWNER_GUARD, ", clientId = <string>$clientId, \
                    auth_id = <string>$authId, surql = <string>$surql, params = $params, \
                    ttl = (IF ttl = NONE OR <duration>$ttl > ttl { <duration>$ttl } ELSE { ttl }), \
                    lastActiveAt = <datetime>$lastActiveAt, \
                    registrationTime = <float>$registrationTime, rowCount = <int>$rowCount, \
                    state = <string>$state, \
                    subscribers = array::append( \
                        array::filter(subscribers ?? [], |$s| \
                            <string>$s.id != $sid \
                            AND <datetime>$s.seenAt + (IF ttl = NONE OR <duration>$ttl > ttl { <duration>$ttl } ELSE { ttl }) > time::now()), \
                        { id: $sid, seenAt: time::now() }) \
                    WHERE <string>$authId != '' OR auth_id = NONE OR auth_id = ''"].concat();
        let metadata_start = web_time::Instant::now();
        if let Err(e) = query_retrying(
                self.platform.db.as_ref(), &stmt,
                &[
                    ("id", json!(incantation_id)),
                    ("clientId", json!(meta_str("clientId"))),
                    ("sid", json!(meta_str("clientId"))),
                    ("ownerHash", owner_hash_binding(&auth_id, &data.metadata)),
                    ("authId", json!(auth_id)),
                    ("surql", json!(meta_str("sql"))),
                    ("params", params),
                    ("ttl", json!(meta_str("ttl"))),
                    ("lastActiveAt", json!(meta_str("lastActiveAt"))),
                    ("registrationTime", json!(registration_time_ms)),
                    ("rowCount", json!(initial_row_count)),
                    ("state", json!(initial_state)),
                ],
            )
            .await
        {
            let refused = is_owner_mismatch(&e);
            if refused {
                warn!(
                    target: "ssp::policy",
                    view_id = %incantation_id,
                    "Refusing to register an anonymous view id that belongs to another visitor"
                );
            } else {
                error!("Failed to upsert incantation metadata: {}", e);
            }
            // Undo the registration. Detach rather than remove: it may have
            // attached to another registration's graph (merging), and a
            // registration that attached to this one meanwhile keeps it.
            // Nothing was published: the edges wait on `publication_ready`.
            let rolled_back = {
                let _publication = self.publication_gate.lock().await;
                let mut circuit = self.processor.write().await;
                let current = publication_ready.as_ref().map_or(true, |ready| ready.is_current());
                if current {
                    self.edge_update_tx.invalidate_view(&data.plan.id);
                    circuit.detach_subscriber(&data.plan.id);
                }
                current
            };
            if rolled_back {
                self.view_metrics.write().await.remove(&data.plan.id);
                self.platform.telemetry.gauge_add("view_count", -1);
            }
            return Some(if refused { owner_mismatch_response() } else { err_json(500, "db_error", "Database error") });
        }

        stages.metadata_db_ms = metadata_start.elapsed().as_secs_f64() * 1000.0;
        let published = publication_ready.map(crate::edges::PublicationReady::complete_and_track);
        self.record_registration_metrics(&data.plan.id, &data.shape, &index_uses, initial_row_count, stages, request_start).await;
        if waits_for_initial_publish(initial_state, initial_row_count, self.edge_update_tx.has_room()) {
            if let Some(done) = published {
                tokio::select! {
                    _ = done.wait() => {}
                    _ = self.platform.scheduler.sleep(INITIAL_PUBLISH_WAIT) => {}
                }
            }
        }

        Some(ok_json(Value::Null))
    }

    /// `POST /ingest` — the change-push entry. SurrealDB `DEFINE EVENT`s post
    /// each mutation here: route jobs, step the circuit, fan out edge writes.
    async fn ingest_handler(&self, req: &ApiRequest) -> Option<ApiResponse> {
        use ssp::circuit::{Change, ChangeSet, Operation};
        let request_start = web_time::Instant::now();
        let mut ingest_stages = crate::view_metrics::IngestStages::default();

        if let Some(gate) = self.ready_gate().await {
            return Some(gate);
        }
        let Some(permit) = self.publication_admission(req.body.len()) else {
            return Some(err_json(503, "publication_backlog", "Publication backlog is full; retry this request"));
        };
        let Ok(payload) = serde_json::from_slice::<ssp_protocol::IngestRequest>(&req.body) else {
            error!("Invalid ingest JSON payload");
            return Some(ApiResponse::json(400, Value::Null));
        };
        let Some(op) = Operation::from_str(&payload.op) else {
            warn!(op = %payload.op, "Invalid operation type");
            return Some(ApiResponse::json(400, Value::Null));
        };

        // `_00_query_allowlist` never enters the circuit: its only effect on
        // this node is "reload the allowlist". Intercepted before the circuit
        // step so the table never gets a collection (same idea as the
        // scheduler skipping replica apply for excluded meta tables).
        if payload.table == "_00_query_allowlist" {
            drop(permit);
            self.refresh_query_allowlist().await;
            return Some(ok_json(json!({ "status": "ok" })));
        }

        // A direct push (`_00_push_message`) is the push engine's alone and
        // never a synced row: same interception as the allowlist, before the
        // circuit could give it a collection.
        if payload.table == push_core::engine::MESSAGE_TABLE {
            drop(permit);
            if !self.is_standby() {
                self.observe_push(&payload.table, &payload.op, &payload.id, &payload.record);
            }
            return Some(ok_json(json!({ "status": "ok" })));
        }

        let start = crate::now_epoch_ms();
        // Borrowed: `payload.record` is read again further down (job routing,
        // heartbeat seq, owner, job timing), so it has to survive. Cloning it
        // first meant building the tree twice, on every ingested record.
        let clean = ssp::sanitizer::normalize_record_ref(&payload.record);

        // User table lifecycle is ordered with publication below. Dropping a
        // table on this request path could race older queued RELATE statements.

        // A standby only follows: no job pickup, no schedule or push side
        // effects. Its predecessor (or the scheduler) owns all of them.
        let standby = self.is_standby();

        // Job routing.
        if self.job_config.job_tables.contains_key(&payload.table) && !standby {
            if op == Operation::Create {
                self.route_job_create(&payload).await;
            } else {
                self.job_dispatcher.note_job_row();
                if op == Operation::Update {
                    // The runner's terminal status write fires this table's mutation
                    // event, which is how the schedule engine learns a scheduled job
                    // or workflow step finished. Not gated on assignment: the
                    // engine only ever reads the job row, and in cluster mode the
                    // node that RAN the job is not the node that ticks.
                    self.observe_job_terminal(&payload.id, &payload.record).await;
                }
            }
        }

        // Push rules watch synced rows. Spawned: the ingest answer never
        // waits on a push service. A CRDT edit-log row counts toward its
        // document's next fold.
        if !standby {
            self.observe_push(&payload.table, &payload.op, &payload.id, &payload.record);
            self.crdt.observe(&payload.table, &payload.op, &payload.record, crate::now_epoch_ms());
        }

        // Step the circuit.
        let change = match op {
            Operation::Create => Change::create(&payload.table, &payload.id, clean),
            Operation::Update => Change::update(&payload.table, &payload.id, clean),
            Operation::Merge => Change::merge(&payload.table, &payload.id, clean),
            Operation::Delete => Change::delete(&payload.table, &payload.id),
        };
        let step_start = web_time::Instant::now();
        let (record_counts, view_ids, rv_made_up, rv_made_up_total, rv_missing_total, slow_shapes) = {
            let mut circuit = self.processor.write().await;
            ingest_stages.lock_wait_ms = step_start.elapsed().as_secs_f64() * 1000.0;
            let hold = web_time::Instant::now();
            if !self.edge_update_tx.is_current(&permit) || *self.status.read().await != SspStatus::Ready {
                return Some(err_json(503, "publication_epoch", "Circuit restarted; retry ingest"));
            }
            let before = circuit.synthesized_row_versions();
            let (deltas, timing) = circuit.step_timed(ChangeSet { changes: vec![change] });
            ingest_stages.store_apply_ms = timing.store_apply_ms;
            ingest_stages.circuit_step_ms = timing.circuit_step_ms;
            let total = circuit.synthesized_row_versions();
            let record_counts = deltas.iter().map(|d| d.row_count).collect::<Vec<_>>();
            let view_ids = deltas.iter().map(|d| d.query_id.clone()).collect::<Vec<_>>();
            // Deletes only remove membership; their deleted version need not become visible.
            let source = payload.record.get("_00_rv").and_then(|v| v.as_i64()).filter(|v| *v > 0 && op != Operation::Delete)
                .map(|v| (payload.id.clone(), v));
            let mut cleanup = Vec::new();
            if op == Operation::Delete {
                cleanup = delete_cleanup(self.ref_mode, self.anonymous_live_queries, &payload.id, &payload.record);
            }
            if payload.table == "user" {
                if op == Operation::Create {
                    cleanup.push(crate::edges::PublicationCleanup::EnsureUser(payload.id.clone()));
                } else if op == Operation::Delete {
                    let mut released = Vec::new();
                    for id in circuit.view_ids() {
                        if circuit.get_view(&id).is_some_and(|v| v.auth_id == payload.id) { released.push(id.clone()); }
                        released.extend(circuit.subscribers_of(&id).iter().filter(|s| s.auth_id == payload.id).map(|s| s.query_id.clone()));
                    }
                    for id in released {
                        self.edge_update_tx.invalidate_view(&id);
                        circuit.detach_subscriber(&id);
                    }
                    cleanup.push(crate::edges::PublicationCleanup::DropUser(payload.id.clone()));
                }
            }
            cleanup.extend(raise_ledger(circuit.take_made_up_row_versions()));
            let enqueue = web_time::Instant::now();
            self.edge_update_tx.enqueue(permit, deltas, &circuit, source, false, cleanup);
            ingest_stages.enqueue_ms = enqueue.elapsed().as_secs_f64() * 1000.0;
            ingest_stages.lock_hold_ms = hold.elapsed().as_secs_f64() * 1000.0;
            // Only collect masked shapes when this event was slow. Never keep
            // source records or parameter bindings in durable performance data.
            let slow_shapes: Vec<Value> = if request_start.elapsed().as_secs_f64() * 1000.0 >= crate::view_metrics::SLOW_REGISTRATION_MS {
                view_ids.iter().take(8).filter_map(|id| circuit.get_view(id))
                    .map(|view| serde_json::to_value(ssp::allowlist::Shape::of(&view.plan.root)).unwrap_or(Value::Null))
                    .filter(|shape| shape.to_string().len() <= 4096).collect()
            } else { Vec::new() };
            (
                record_counts, view_ids,
                total - before,
                total,
                circuit.synthesized_row_versions_missing(),
                slow_shapes,
            )
        };
        let materialization_time_ms = step_start.elapsed().as_secs_f64() * 1000.0;
        self.platform.telemetry.counter("ingest", 1);
        if rv_made_up > 0 {
            // Each of these is a row whose `_00_rv` could not be trusted:
            // either the DB-side stamp produced nothing, or it produced a
            // version that did not advance. Say so once, then every thousandth
            // time, so the condition shows in the log without flooding it.
            //
            // The two causes are reported apart because only the first
            // implicates `_00_version`. Pooling them made the message name the
            // index unconditionally, which cost real time chasing a healthy
            // index on whitepawn while the actual count of missing stamps was
            // zero.
            self.platform.telemetry.counter("ingest_rv_synthesized", rv_made_up);
            if rv_made_up_total == rv_made_up || rv_made_up_total % 1000 < rv_made_up {
                warn!(
                    target: "ssp::ingest",
                    table = %payload.table,
                    id = %payload.id,
                    total = rv_made_up_total,
                    missing_stamp = rv_missing_total,
                    hint = if rv_missing_total > 0 {
                        "some bodies carried no _00_rv at all — check the _00_version index"
                    } else {
                        "every body carried an _00_rv that did not advance — the stamp works, the versions repeat"
                    },
                    "ingest carried no advancing _00_rv; version synthesized"
                );
            }
        }

        // E2e heartbeat observation point: recorded AFTER the circuit step so
        // a reported seq means the full pipeline (DB event → scheduler ingest
        // → broadcast → circuit) processed the probe, not just received it.
        if payload.table == "_00_heartbeat" {
            if let Some(seq) = payload.record.get("hb_seq").and_then(|v| v.as_u64()) {
                *self.last_heartbeat_seen.lock().unwrap() =
                    Some((seq, crate::now_epoch_ms()));
            }
        }

        if !view_ids.is_empty() {
            note_view_metrics(&self.view_metrics, record_counts, view_ids.clone(), materialization_time_ms).await;
            ingest_stages.request_ms = request_start.elapsed().as_secs_f64() * 1000.0;
            let mut metrics = self.view_metrics.write().await;
            for id in &view_ids {
                if let Some(state) = metrics.get_mut(id) { state.ingest = Some(ingest_stages.clone()); }
            }
        }

        ingest_stages.request_ms = request_start.elapsed().as_secs_f64() * 1000.0;
        if !standby && ingest_stages.request_ms >= crate::view_metrics::SLOW_REGISTRATION_MS {
            let evidence = json!({
                "at_ms": crate::now_epoch_ms(), "kind": "ingest", "version": self.version,
                "table": payload.table.chars().take(128).collect::<String>(),
                "affected_views": view_ids.len(), "shapes": slow_shapes, "stages": ingest_stages,
            });
            crate::view_metrics::spawn_slow_evidence(&self.platform, evidence);
        }

        // Orphan cleanup is queued with the deletion above, so it cannot
        // overtake a later recreation and erase its freshly published edges.

        self.platform
            .telemetry
            .histogram_ms("ingest_duration", crate::now_epoch_ms().saturating_sub(start) as f64);
        Some(ApiResponse::json(200, Value::Null))
    }

    /// Hand a job-table CREATE to the job queue when it is a `pending` row this
    /// node owns. Needs no circuit, so a host that queues a change notice while
    /// its circuit is not in memory (cold, bootstrapping, failed) calls it to run
    /// the job now; the notice's replay routes it again, which the enqueued mark
    /// and the claim make a no-op.
    pub async fn route_job_create(&self, payload: &ssp_protocol::IngestRequest) {
        if self.is_standby() || !payload.op.eq_ignore_ascii_case("CREATE") {
            return;
        }
        let Some(backend_info) = self.job_config.job_tables.get(&payload.table).cloned() else { return };
        self.job_dispatcher.note_job_row();
        let is_assigned = self.standalone || payload.job_assignee.as_deref() == Some(self.ssp_id.as_str());
        if is_assigned && payload.record.get("status").and_then(|v| v.as_str()) == Some("pending") {
            self.route_pending_job(payload, &backend_info).await;
        }
    }

    /// Queue a pending job created via ingest (with optional delay window).
    async fn route_pending_job(
        &self,
        payload: &ssp_protocol::IngestRequest,
        backend_info: &crate::jobs::BackendInfo,
    ) {
        let timeout_override = payload.record.get("timeout").and_then(|v| v.as_u64()).map(|v| v as u32);
        let job_entry = crate::jobs::JobEntry::from_record(
            payload.id.clone(),
            backend_info.base_url.clone(),
            backend_info.auth_token.clone(),
            &payload.record,
            backend_info.effective_timeout(timeout_override),
        );
        let delay_ms = payload.record.get("delay").and_then(|v| v.as_u64()).unwrap_or(0);
        let job_id = job_entry.id.clone();
        let table = job_entry.table.clone();

        let delay = std::time::Duration::from_millis(delay_ms);
        if delay_ms == 0 {
            self.admit_or_backlog(job_entry).await;
        } else if self.platform.scheduler.max_job_sleep().is_some_and(|max| delay > max) {
            // Too long to wait in memory on this host: the row stays `pending`
            // and the recovery sweep admits it once due. The ingest that brought
            // it arms that wake (`Runtime::after_request`).
            debug!(job_id = %job_id, delay_ms, "Delayed job left to the recovery wake");
        } else {
            // Delayed: sleep on a port timer, THEN ask for a slot. Admitting up
            // front would let a job with `delay: 1h` hold the table's only
            // execution slot for an hour without running anything.
            //
            // The enqueued mark is taken at the same moment as the slot (inside
            // admission), so a duplicate CREATE during the sleep can produce a
            // second sleeper; the mark still lets exactly one of them through.
            let dispatcher = Arc::clone(&self.job_dispatcher);
            let scheduler = Arc::clone(&self.platform.scheduler);
            let standalone = self.standalone;
            let ssp_id = self.ssp_id.clone();
            let db = Arc::clone(&self.platform.db);
            self.platform.spawner.spawn(Box::pin(async move {
                scheduler.sleep(delay).await;
                if dispatcher.try_admit(job_entry).await {
                    if !standalone {
                        if let Err(e) = crate::jobs::set_assignee_helper(db.as_ref(), &job_id, &ssp_id).await {
                            warn!(job_id = %job_id, error = %e, "Failed to persist job assignee");
                        }
                    }
                } else {
                    dispatcher.note_backlog(&table);
                    debug!(job_id = %job_id, "Delayed job deferred to the backlog");
                }
            }));
        }
    }

    /// Admit a job, or leave its row `pending` for the drain to pick up.
    ///
    /// The assignee stamp only happens on success. Stamping a job this node
    /// then refused would tell the cluster sweep "a live owner has this",
    /// so the row would wait out the full orphan window before anyone looked
    /// at it again.
    async fn admit_or_backlog(&self, entry: JobEntry) {
        let job_id = entry.id.clone();
        let table = entry.table.clone();
        if !self.job_dispatcher.try_admit(entry).await {
            self.job_dispatcher.note_backlog(&table);
            debug!(job_id = %job_id, "Job deferred to the backlog");
            return;
        }
        if !self.standalone {
            if let Err(e) =
                crate::jobs::set_assignee_helper(self.platform.db.as_ref(), &job_id, &self.ssp_id).await
            {
                warn!(job_id = %job_id, error = %e, "Failed to persist job assignee");
            }
        }
    }

    /// A job row was updated — tell the schedule engine if it just terminalized.
    ///
    /// This is the fast path for advancing scheduled runs and workflow DAGs. It
    /// is deliberately best-effort: the event is an `http::post` from a DB event,
    /// so a restart can drop it, and the engine's heal pass reaches the same
    /// conclusion within one sweep. Runs on the `Spawner` so a slow DAG
    /// advancement never holds up the ingest response.
    async fn observe_job_terminal(&self, id: &str, record: &Value) {
        let Some(engine) = self.schedule_engine.clone() else { return };
        let status = record.get("status").and_then(|v| v.as_str()).unwrap_or("");
        if !matches!(status, "success" | "failed") {
            return;
        }
        let job_id = id.to_string();
        let status = status.to_string();
        self.platform.spawner.spawn(Box::pin(async move {
            if let Err(e) = engine.observe_job_terminal(&job_id, &status).await {
                warn!(job_id = %job_id, error = %e, "schedule engine could not observe job completion");
            }
        }));
    }

    /// Hand an ingested row to the push engine when it wants it.
    fn observe_push(&self, table: &str, op: &str, id: &str, record: &Value) {
        let Some(engine) = self.push_engine.clone() else { return };
        let Some(op) = push_core::Op::parse(op) else { return };
        if !engine.wants(table, op) {
            return;
        }
        let change = push_core::ObservedChange {
            table: table.to_string(),
            op,
            id: id.to_string(),
            record: record.clone(),
            origin: push_core::Origin::Live,
            // Taken here, in ingest order, not inside the spawned task.
            seq: engine.next_seq(),
        };
        self.platform.spawner.spawn(Box::pin(async move {
            engine.observe(change).await;
        }));
        // A throttled or failed send waits for a tick. A periodic shell ticks
        // every second anyway; an on-demand one has no tick unless armed.
        let at = crate::now_epoch_ms() + 1_000;
        let sched = Arc::clone(&self.platform.scheduler);
        self.platform.spawner.spawn(Box::pin(async move {
            sched.ensure(crate::TimerKind::PushTick, at).await;
        }));
    }

    // --- Timer-driven sweeps (invoked from Runtime::on_timer) ----------------

    /// Recover stuck `pending` + orphaned `processing` job rows across every
    /// configured job table (standalone recovery). Over the `Db` port.
    pub async fn job_recovery_sweep(&self) {
        for (table, backend) in &self.job_config.job_tables {
            if let Err(e) = self.recover_job_table(table, backend).await {
                warn!(target: "ssp::job_recovery", table = %table, error = %e, "Recovery sweep failed for table");
            }
        }
    }

    async fn recover_job_table(
        &self,
        table: &str,
        backend: &crate::jobs::BackendInfo,
    ) -> Result<(), crate::ports::DbError> {
        let db = self.platform.db.as_ref();

        // 1. Due pending rows older than the grace window.
        //
        // Bounded and ordered, unlike before: with a concurrency limit a table
        // can legitimately hold a very large pending backlog, and this used to
        // SELECT all of it into memory once a minute. Oldest first, so what the
        // sweep does pick up matches the order the drain would have used.
        let pending_q = format!(
            "SELECT {fields} FROM {table} \
             WHERE status = 'pending' AND updated_at < time::now() - {grace}s AND {due} \
             ORDER BY created_at ASC LIMIT {limit}",
            fields = RECOVERY_FIELDS,
            grace = JOB_RECOVERY_PENDING_GRACE_SECS,
            due = crate::jobs::PENDING_DUE_CLAUSE,
            limit = JOB_RECOVERY_PAGE,
        );
        let mut deferred = false;
        for row in rows_of(db.query(&pending_q, &[]).await?) {
            if let Some(id) = row.get("id").and_then(|v| v.as_str()) {
                if crate::jobs::enqueue_recovered(&self.job_dispatcher, backend, id, &row).await {
                    warn!(target: "ssp::job_recovery", job_id = %id, "Re-enqueued stuck pending job");
                } else {
                    deferred = true;
                }
            }
        }

        // 2. `processing` rows whose LEASE has expired.
        //
        // The lease, not the owner. This used to skip any row still marked in-flight
        // on this node, which meant a request hung inside the HTTP call — the exact
        // thing that needs recovering — was skipped on every pass forever. An
        // in-flight mark now says "cancel it first", not "leave it alone".
        let stale_q = format!(
            "SELECT {fields} FROM {table} WHERE status = 'processing' \
             AND {expired} \
             ORDER BY updated_at ASC LIMIT {limit}",
            fields = RECOVERY_FIELDS,
            expired = schedule_core::sql::LEASE_EXPIRED,
            limit = JOB_RECOVERY_PAGE,
        );
        for row in rows_of(db.query(&stale_q, &[]).await?) {
            let Some(id) = row.get("id").and_then(|v| v.as_str()) else { continue };
            // Still running here: the lease says it has had long enough, so stop it
            // rather than leaving a zombie holding a backend connection while its
            // replacement runs. Same mechanism `/job/kill` uses.
            if self.job_control.cancel_inflight(id) {
                warn!(target: "ssp::job_recovery", job_id = %id, "Cancelling a local request past its lease");
            }
            // Guarded on `processing` AND on the expiry, so a row that finished (or
            // renewed) between the SELECT and here is left alone — the previous
            // unguarded reset could flip a `success` row back to `pending`. It also
            // clears the assignee and bumps the fence; see `reclaim_expired_lease`.
            match crate::jobs::reclaim_expired_lease(db, id).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    warn!(target: "ssp::job_recovery", job_id = %id, error = %e, "Failed to reclaim a job past its lease");
                    continue;
                }
            }
            if crate::jobs::enqueue_recovered(&self.job_dispatcher, backend, id, &row).await {
                warn!(target: "ssp::job_recovery", job_id = %id, "Recovered a job past its lease");
            } else {
                deferred = true;
            }
        }

        // Anything the limit turned away is a known backlog: flag it so the
        // drain timer keeps working through it rather than waiting for the next
        // sweep a minute from now.
        if deferred {
            self.job_dispatcher.note_backlog(table);
        }
        Ok(())
    }


    /// One TTL sweep over this node's ports (see [`ttl_cleanup_sweep`]).
    /// Timer entry: flush the dirty per-view metrics (see `flush_view_metrics`).
    pub async fn flush_view_metrics(&self) -> usize {
        // A standby's metrics stay in memory (dirty) and flush once promoted.
        if self.is_standby() {
            return 0;
        }
        flush_view_metrics(self.platform.db.as_ref(), &self.view_metrics).await
    }

    pub async fn ttl_cleanup_sweep(&self) -> usize {
        // Not on a standby: the sweep deletes `_00_query` rows and edges.
        if self.is_standby() {
            return 0;
        }
        // No sweep-wide publication gate. Deleting a `_00_query` row fires its
        // `_00_dbsp_cleanup` event, which calls this node's `/view/unregister`
        // (directly, or through the scheduler), and that handler takes the
        // gate. Held across the DELETE, every expired row waited out the
        // event's 10 s timeout and failed, so nothing expired was ever deleted
        // and edge publication starved for as long as the sweep ran: new
        // registrations stayed `materializing` and a page that had just signed
        // in sat on its loading screen. The gate is taken per row instead,
        // after the DELETE, for what the event did not already clean up.
        let removed = ttl_cleanup_sweep_gated(
            self.platform.db.as_ref(),
            &self.processor,
            self.platform.telemetry.as_ref(),
            self.ref_mode,
            Some(&self.publication_gate),
        )
        .await;
        let _publication = self.publication_gate.lock().await;
        self.edge_update_tx.prune_epochs(&*self.processor.read().await);
        removed
    }
}

/// One TTL sweep: delete every expired query view (its `_00_query` row, its
/// per-user `_00_list_ref` edges, the in-memory circuit view) + drop any
/// per-user table that no longer backs a live query. Free fn over the `Db` +
/// `Telemetry` ports so the VM shell (and its DB integration tests) can call it
/// without an `SspNode`, while `SspNode::ttl_cleanup_sweep` delegates here —
/// single implementation, no drift.
pub async fn ttl_cleanup_sweep(
    db: &dyn Db,
    processor: &Arc<RwLock<Circuit>>,
    telemetry: &dyn Telemetry,
    ref_mode: ssp_protocol::RefMode,
) -> usize {
    ttl_cleanup_sweep_gated(db, processor, telemetry, ref_mode, None).await
}

/// [`ttl_cleanup_sweep`] with the node's publication gate, taken per row
/// around the cleanup that follows each DELETE (see
/// `SspNode::ttl_cleanup_sweep` for why never around the DELETE itself).
pub async fn ttl_cleanup_sweep_gated(
    db: &dyn Db,
    processor: &Arc<RwLock<Circuit>>,
    telemetry: &dyn Telemetry,
    ref_mode: ssp_protocol::RefMode,
    gate: Option<&tokio::sync::Mutex<()>>,
) -> usize {
    // Drop subscriber entries that have gone stale, so a row that is
    // heartbeated rarely does not accumulate dead sessions between writes.
    // Purely hygiene: it never expires a row, only prunes the advisory array.
    // The WHERE matches only rows that actually carry a STALE entry, not every
    // row that has subscribers: the matched rows are the write set this
    // statement contends on, and the ingest path is UPDATEing `_00_query` rows
    // continuously. Rewriting an unchanged array bought nothing but conflicts.
    // `subscribers ?? []` in the SET, not just in the WHERE: SurrealDB 3
    // evaluates the SET expression against rows the WHERE excludes, so a single
    // row without a `subscribers` field (every row registered before the field
    // existed, and every row whose registration predates its first heartbeat)
    // failed the WHOLE statement with "Incorrect arguments for function
    // array::filter() … Expected `array` but found `NONE`". Pruning has been
    // dead in production for exactly that reason, warn-logged once per sweep.
    if let Err(e) = query_retrying(
        db,
        "UPDATE _00_query SET subscribers = array::filter(subscribers ?? [], |$s| \
             <datetime>$s.seenAt + ttl > time::now()) \
         WHERE array::len(array::filter(subscribers ?? [], |$s| \
             <datetime>$s.seenAt + ttl <= time::now())) > 0",
        &[],
    )
    .await
    {
        warn!("TTL sweep: pruning stale subscribers failed: {}", e);
    }

    // Expired queries as "<id>|<auth_id>" strings (scalar String reads cleanly).
    //
    // Deliberately keyed on `lastActiveAt`, NOT on an empty `subscribers`
    // array. A view is shared, so any live subscriber's heartbeat refreshes
    // this one timestamp — "nobody heartbeated within one TTL" is exactly
    // "nobody is watching". A client that crashes never removes its entry, so
    // gating expiry on emptiness instead would let one dead tab pin a view
    // (and its ~45MB of operator state) forever. The subscriber set only ever
    // gates the eager release paths in `fn::query::unsubscribe` and
    // `fn::query::leave`; the latter releases through this sweep by pulling
    // `lastActiveAt` back, so a page's pagehide reaches the view here.
    //
    // `reaping` is a row whose edges this sweep has started to remove (see
    // `strip_large_view_edges`), whatever its `lastActiveAt` says by now.
    let rows: Vec<String> = match db
        .query(
            "SELECT VALUE (<string>id + '|' + <string>(auth_id OR '')) \
             FROM _00_query WHERE lastActiveAt + ttl < time::now() OR reaping = true",
            &[],
        )
        .await
    {
        Ok(results) => results
            .into_iter()
            .next()
            .and_then(|v| v.as_array().cloned())
            .map(|a| a.into_iter().filter_map(|v| v.as_str().map(String::from)).collect())
            .unwrap_or_default(),
        Err(e) => {
            error!("TTL cleanup: query failed: {}", e);
            return 0;
        }
    };

    let count = rows.len();
    let strip_deadline = web_time::Instant::now() + TTL_STRIP_BUDGET;
    let mut cleaned: std::collections::HashSet<String> = std::collections::HashSet::new();
    for row in rows {
        let mut parts = row.splitn(2, '|');
        let id = parts.next().unwrap_or_default();
        let auth_id = parts.next().unwrap_or_default().to_string();
        if id.is_empty() {
            continue;
        }
        let raw = id.strip_prefix("_00_query:").unwrap_or(id).to_string();
        cleanup_expired_query(db, processor, telemetry, &raw, &auth_id, ref_mode, gate, strip_deadline).await;
        if !auth_id.is_empty() {
            cleaned.insert(auth_id);
        }
    }

    // A per-user table is removed only under the publication gate, and only
    // while this circuit holds no view of its user. A removal racing an edge
    // write leaves rows SurrealDB can no longer read or delete once the table
    // is defined again (a new generation ring; whitepawn 2026-11-21), and a
    // registration that has already defined the table can be on its way to
    // the circuit while its `_00_query` row does not exist yet. One that gets
    // there after the removal has its initial publish define the table again,
    // under the gate, before writing.
    for auth_id in &cleaned {
        let _publication = match gate {
            Some(g) => Some(g.lock().await),
            None => None,
        };
        if circuit_serves_user(processor, auth_id).await {
            continue;
        }
        if let Err(e) = crate::tables::drop_user_table_if_unused(db, ref_mode, auth_id).await {
            warn!(auth_id = %auth_id, error = %e, "TTL cleanup: drop_user_table_if_unused failed");
        }
    }
    match crate::tables::orphaned_user_tables(db, ref_mode).await {
        Ok(uids) => {
            for uid in uids {
                let _publication = match gate {
                    Some(g) => Some(g.lock().await),
                    None => None,
                };
                if circuit_serves_user(processor, &uid).await {
                    continue;
                }
                crate::tables::remove_user_table(db, &uid).await;
            }
        }
        Err(e) => warn!(error = %e, "TTL cleanup: drop_orphaned_user_tables failed"),
    }
    if count > 0 {
        info!(count, "TTL cleanup sweep completed");
    }
    count
}

/// Whether the circuit holds a registration (view or merged subscriber) of the
/// user behind `auth_id`, given as `user:<id>` or as the bare id a per-user
/// table is named after (`ssp_protocol::sanitize_user_id` strips the same prefix).
async fn circuit_serves_user(processor: &Arc<RwLock<Circuit>>, auth_id: &str) -> bool {
    let uid = auth_id.strip_prefix("user:").unwrap_or(auth_id);
    if uid.is_empty() {
        return false;
    }
    processor.read().await.any_registration_of(|a| a.strip_prefix("user:").unwrap_or(a) == uid)
}

/// Edges one statement of the sweep removes. Deleting a `_00_query` row purges
/// its edges inside that one statement, about 100 microseconds each on an idle
/// laptop and several times that on a loaded database. A view of 39,121 rows
/// outlived the SSP's 15 s call timeout, which does not end the statement on
/// the server, so the next sweep started another beside it. They stacked every
/// 75 s until SurrealDB sat at its CPU cap and ran out of memory, every 20
/// minutes, with nobody online (whitepawn, 2026-11-03). A view this big loses
/// its edges in batches first, each committed, so progress survives a failure.
const TTL_EDGE_BATCH: usize = 1_000;

/// Where a failing batch stops shrinking. Failing at this size means the
/// database is unwell, not that the batch is too big: leave it to the next sweep.
const TTL_EDGE_BATCH_MIN: usize = 50;

/// How long one sweep may spend removing edges. Whatever is left waits for the
/// next one, so a huge view cannot hold up the timer (on Cloudflare, the one
/// alarm every other timer shares). A strip resumes where it stopped.
const TTL_STRIP_BUDGET: std::time::Duration = std::time::Duration::from_secs(20);

/// What an expired row's edges allow next.
enum EdgeStrip {
    /// Few enough edges remain for the row's own DELETE to purge them.
    Ready,
    /// A heartbeat got there first and nothing was removed. The row stays.
    Refreshed,
    /// Edges remain. The row is `reaping` and the next sweep carries on.
    Unfinished,
}

/// Remove a large expired view's edges in batches, ahead of its row's DELETE.
///
/// `reaping` commits the row to deletion before the first edge goes. A heartbeat
/// landing after that cannot save it: `lastActiveAt` would say the view is live
/// while part of its membership is gone, and nothing would ever put it back,
/// since `repair_stranded_view` only heals a view with no edges at all. Deleting
/// the row anyway is what converges, because the client re-registers a row it
/// finds gone and gets a full publish. The flag lives on the row so this holds
/// across sweeps and SSP restarts.
///
/// `$q->(table LIMIT n)` and not `SELECT VALUE id FROM $q->table LIMIT n`: the
/// second reads every edge of the view before it applies the limit (1.2 s at
/// 39,121 edges against 15 ms on 3.3.5), so a smaller batch would not make it
/// any cheaper.
async fn strip_large_view_edges(
    db: &dyn Db,
    query_id: &str,
    list_ref: &str,
    deadline: web_time::Instant,
) -> EdgeStrip {
    let qid = [("qid", json!(query_id))];

    // Nearly every view ends here. A failed probe does too: the DELETE that
    // follows is bounded by its own TIMEOUT and reports the problem.
    let probe = format!(
        "RETURN array::len(type::record('_00_query', $qid)->({list_ref} LIMIT {TTL_EDGE_BATCH}))"
    );
    match db.query(&probe, &qid).await {
        Ok(r) if r.first().and_then(Value::as_u64).unwrap_or(0) >= TTL_EDGE_BATCH as u64 => {}
        Ok(_) => return EdgeStrip::Ready,
        Err(e) => {
            debug!(query_id = %query_id, error = %e, "TTL cleanup: edge probe failed");
            return EdgeStrip::Ready;
        }
    }
    if web_time::Instant::now() >= deadline {
        return EdgeStrip::Unfinished;
    }

    let claim = "UPDATE type::record('_00_query', $qid) SET reaping = true \
                 WHERE reaping = true OR lastActiveAt + ttl < time::now() \
                 RETURN VALUE id TIMEOUT 5s";
    match query_retrying(db, claim, &qid).await {
        Ok(r) if r.first().and_then(Value::as_array).is_some_and(|ids| !ids.is_empty()) => {}
        Ok(_) => return EdgeStrip::Refreshed,
        Err(e) => {
            warn!(query_id = %query_id, error = %e, "TTL cleanup: claiming a large view failed");
            return EdgeStrip::Unfinished;
        }
    }

    let (outcome, removed) = match delete_edges_in_batches(db, query_id, list_ref, deadline).await {
        (Ok(true), removed) => (EdgeStrip::Ready, removed),
        (Ok(false), removed) => (EdgeStrip::Unfinished, removed),
        (Err(e), removed) => {
            warn!(query_id = %query_id, removed, error = %e, "TTL cleanup: edge batch failed, the next sweep resumes");
            (EdgeStrip::Unfinished, removed)
        }
    };
    info!(query_id = %query_id, removed, "TTL cleanup: removed edges of a large view");
    outcome
}

/// Delete `query_id`'s edges a batch at a time, each batch its own committed
/// statement with a server-side TIMEOUT, until none are left (`Ok(true)`),
/// the deadline passes (`Ok(false)`), or a batch fails at the smallest size.
/// A failing batch is halved first. The first batch goes whatever the
/// deadline says, so a sweep that spent its budget still removes the few
/// edges a small view has. Returns the edges removed either way.
async fn delete_edges_in_batches(
    db: &dyn Db,
    query_id: &str,
    list_ref: &str,
    deadline: web_time::Instant,
) -> (Result<bool, crate::ports::DbError>, u64) {
    let qid = [("qid", json!(query_id))];
    let mut batch = TTL_EDGE_BATCH;
    let mut removed = 0u64;
    let mut first = true;
    loop {
        if !std::mem::take(&mut first) && web_time::Instant::now() >= deadline {
            return (Ok(false), removed);
        }
        let strip = format!(
            "LET $ids = type::record('_00_query', $qid)->({list_ref} LIMIT {batch}); \
             DELETE $ids RETURN NONE TIMEOUT 5s; \
             RETURN array::len($ids);"
        );
        match query_retrying(db, &strip, &qid).await {
            Ok(r) => {
                let n = r.get(2).and_then(Value::as_u64).unwrap_or(0);
                removed += n;
                if n < batch as u64 {
                    return (Ok(true), removed);
                }
            }
            Err(e) if batch > TTL_EDGE_BATCH_MIN => {
                batch = (batch / 2).max(TTL_EDGE_BATCH_MIN);
                debug!(query_id = %query_id, batch, error = %e, "TTL cleanup: shrinking the edge batch");
            }
            Err(e) => return (Err(e), removed),
        }
    }
}

/// Delete one expired query iff its TTL is still expired (guards a heartbeat
/// racing the sweep) or its edges are already going, plus its edges + circuit
/// view.
#[allow(clippy::too_many_arguments)]
async fn cleanup_expired_query(
    db: &dyn Db,
    processor: &Arc<RwLock<Circuit>>,
    telemetry: &dyn Telemetry,
    query_id: &str,
    auth_id: &str,
    ref_mode: ssp_protocol::RefMode,
    gate: Option<&tokio::sync::Mutex<()>>,
    strip_deadline: web_time::Instant,
) {
    let list_ref = crate::tables::list_ref_table(ref_mode, auth_id);

    match strip_large_view_edges(db, query_id, &list_ref, strip_deadline).await {
        EdgeStrip::Ready => {}
        EdgeStrip::Refreshed => {
            debug!(query_id = %query_id, "TTL cleanup: query refreshed, skipping");
            return;
        }
        EdgeStrip::Unfinished => return,
    }

    // Conditional delete; `RETURN array::len(...)` reads back the count.
    //
    // TIMEOUT sits inside the SSP's own call timeout on purpose: that one only
    // stops the SSP waiting, while this one ends the statement on the server,
    // cascade included, with nothing committed. The next sweep then retries
    // alone instead of joining the attempts still running.
    let deleted: i64 = match query_retrying(
        db,
        "LET $d = (DELETE type::record('_00_query', $qid) \
         WHERE reaping = true OR lastActiveAt + ttl < time::now() \
         RETURN BEFORE TIMEOUT 10s); \
         RETURN array::len($d);",
        &[("qid", json!(query_id))],
    )
    .await
    {
        Ok(results) => results.get(1).and_then(|v| v.as_i64()).unwrap_or(0),
        Err(e) => {
            // Post-retry. A conflict that survives the budget is not fatal:
            // the row stays expired and the next sweep picks it up again.
            warn!(query_id = %query_id, error = %e, "TTL cleanup: delete failed (retries exhausted)");
            return;
        }
    };
    if deleted == 0 {
        debug!(query_id = %query_id, "TTL cleanup: query refreshed, skipping");
        return;
    }

    // The row's delete event has usually unregistered the view already: the
    // view is released and its edge drop queued in publication order. Then
    // nothing is left here, and the sweep does not wait for the gate behind
    // publication rounds once per expired view (it runs in the one alarm a
    // Durable Object has, holding every other timer while it goes).
    if gate.is_some() && !processor.read().await.is_registered(query_id) {
        telemetry.counter("ttl_cleanup", 1);
        debug!(query_id = %query_id, "TTL cleanup: query expired, released by its delete event");
        return;
    }

    // What follows is for when the event could not (no endpoint reachable, a
    // standby primary), under the publication gate so it cannot interleave
    // with a registration's publish.
    let _publication = match gate {
        Some(g) => Some(g.lock().await),
        None => None,
    };
    // Registered again between the DELETE and the gate: the new registration
    // owns the view and its edges now.
    if gate.is_some() {
        match db.query("SELECT VALUE id FROM ONLY type::record('_00_query', $qid)", &[("qid", json!(query_id))]).await {
            Ok(r) if r.first().is_some_and(|v| !v.is_null()) => {
                debug!(query_id = %query_id, "TTL cleanup: re-registered meanwhile, skipping");
                return;
            }
            _ => {}
        }
    }

    // Usually nothing is left: the row's DELETE purged its edges. A view the
    // event could not unregister may have published more since, so this goes
    // in bounded batches too, never one unbounded statement.
    match delete_edges_in_batches(db, query_id, &list_ref, strip_deadline).await {
        (Ok(true), _) => {}
        (Ok(false), removed) => {
            warn!(query_id = %query_id, removed, "TTL cleanup: edges left after the sweep's time budget")
        }
        (Err(e), removed) => {
            warn!(query_id = %query_id, removed, error = %e, "TTL cleanup: edge delete failed (retries exhausted)")
        }
    }

    // Release, don't destroy: an expired row is one holder leaving, and the
    // graph may still be serving other registrations of the same computation.
    // Each holder has its own `_00_query` row and so its own `lastActiveAt`,
    // which is what makes per-row expiry the right granularity here.
    {
        let mut circuit = processor.write().await;
        if circuit.is_registered(query_id) {
            circuit.detach_subscriber(query_id);
            telemetry.gauge_add("view_count", -1);
        }
    }
    telemetry.counter("ttl_cleanup", 1);
    info!(query_id = %query_id, "TTL cleanup: query expired and removed");
}

/// First statement's rows as owned `Value`s (the flattened SELECT result is an
/// array; a bare object becomes a one-element list).
fn rows_of(results: Vec<Value>) -> Vec<Value> {
    match results.into_iter().next() {
        Some(Value::Array(rows)) => rows,
        Some(other @ Value::Object(_)) => vec![other],
        _ => Vec::new(),
    }
}

/// Poll `_00_version` until the source row reaches `expected_version`, so the
/// deferred list_ref writes land after the source row is readable downstream.
/// Returns `true` if observed within `timeout`, `false` on timeout (caller
/// proceeds anyway). Times through the `Scheduler` port so it is portable.
pub(crate) async fn wait_for_row_committed(
    db: &dyn Db,
    scheduler: &dyn crate::ports::Scheduler,
    row_id: &str,
    expected_version: i64,
    timeout: std::time::Duration,
    probes: &tokio::sync::Semaphore,
) -> bool {
    if !valid_record_id(row_id) {
        return false;
    }
    let start = web_time::Instant::now();
    let mut backoff_ms: u64 = 10;
    while start.elapsed() < timeout {
        let result = {
            let Ok(_probe) = probes.acquire().await else { return false; };
            // The keyed ledger row by key; a row from before keyed rows by
            // its `record_id` (top level, where the index is used).
            db.query(
                "LET $spky_rid = type::record($rid); \
                 RETURN type::record('_00_version', [$spky_rid]).version \
                 ?? (SELECT VALUE version FROM ONLY _00_version WHERE record_id = $spky_rid LIMIT 1);",
                &[("rid", json!(row_id))],
            )
            .await
        };
        if let Ok(rows) = result {
            if let Some(v) = rows.last().and_then(|v| v.as_i64()) {
                if v >= expected_version {
                    return true;
                }
            }
        }
        scheduler.sleep(std::time::Duration::from_millis(backoff_ms)).await;
        if backoff_ms < 80 {
            backoff_ms *= 2;
        }
    }
    false
}

/// Update the in-memory rolling latency window per affected view and persist
/// row count + percentiles onto each `_00_query` row.
/// Note one ingest against every view it touched. Memory only: the flush to
/// `_00_query` runs on its own timer (`flush_view_metrics`), so the ingest
/// path never writes the rows the edge transaction is writing at the same
/// moment.
pub async fn note_view_metrics(
    view_metrics: &crate::view_metrics::ViewMetrics,
    row_counts: Vec<usize>,
    view_ids: Vec<String>,
    materialization_time_ms: f64,
) {
    if view_ids.is_empty() {
        return;
    }
    let mut map = view_metrics.write().await;
    for (view_id, row_count) in view_ids.into_iter().zip(row_counts) {
        map.entry(view_id).or_default().note_ingest(row_count, materialization_time_ms);
    }
}

/// The edge publication queue for `/info`: how much is waiting and for how
/// long, so a view whose membership reaches clients late shows where it waits.
/// No query ids (public route).
fn publication_summary(m: &ssp_protocol::PublicationMetrics) -> Value {
    json!({
        "pending_batches": m.pending_batches,
        "pending_operations": m.pending_operations,
        "oldest_age_ms": m.oldest_age_ms,
        "parked_batches": m.parked_batches,
        "last_success_ms_ago": m.last_success_at_ms.map(|at| crate::now_epoch_ms().saturating_sub(at)),
    })
}

/// Dirty views one [`flush_view_metrics`] request writes.
pub const VIEW_METRICS_FLUSH_BATCH: usize = 50;

/// Tells one flush from every other (see [`view_metrics_statement`]).
static VIEW_METRICS_FLUSH_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// What a flush writes for one dirty view.
struct ViewMetricsSnapshot {
    view_id: String,
    row_count: usize,
    update_count: u64,
    last_ingest_ms: f64,
    percentiles: Option<(f64, f64, f64)>,
    registration: Option<crate::view_metrics::RegistrationStages>,
    ingest: Option<crate::view_metrics::IngestStages>,
}

/// One view's `_00_query` statement, its bindings suffixed with `i` so a batch
/// can carry many. Every statement of a flush shares `$flush`, and
/// `updateCount` grows only on a row that has not seen it yet: a batch that
/// lost a write conflict is sent again whole, and the statements that had
/// already landed must not count their ingests twice.
fn view_metrics_statement(i: usize, snapshot: &ViewMetricsSnapshot) -> (String, Vec<(String, Value)>) {
    let (p55, p90, p99) = match snapshot.percentiles {
        Some(t) => (json!(t.0), json!(t.1), json!(t.2)),
        None => (Value::Null, Value::Null, Value::Null),
    };
    let sql = format!(
        "UPDATE type::record($id_{i}) SET \
         rowCount = <int>$rows_{i}, \
         updateCount = (IF metricsFlush = $flush {{ updateCount }} ELSE {{ (updateCount ?? 0) + <int>$updates_{i} }}), \
         metricsFlush = $flush, \
         lastIngestLatency = (IF $updates_{i} > 0 {{ <float>$latency_{i} }} ELSE {{ lastIngestLatency }}), \
         materializationP55 = $p55_{i} ?? materializationP55, materializationP90 = $p90_{i} ?? materializationP90, \
         materializationP99 = $p99_{i} ?? materializationP99, \
         registrationStages = $registration_{i} ?? registrationStages, ingestStages = $ingest_{i} ?? ingestStages \
         RETURN NONE;\n"
    );
    let binds = vec![
        (format!("id_{i}"), json!(crate::edges::format_incantation_id(&snapshot.view_id))),
        (format!("rows_{i}"), json!(snapshot.row_count as i64)),
        (format!("updates_{i}"), json!(snapshot.update_count as i64)),
        (format!("latency_{i}"), json!(snapshot.last_ingest_ms)),
        (format!("p55_{i}"), p55),
        (format!("p90_{i}"), p90),
        (format!("p99_{i}"), p99),
        (format!("registration_{i}"), json!(snapshot.registration)),
        (format!("ingest_{i}"), json!(snapshot.ingest)),
    ];
    (sql, binds)
}

/// Run `snapshots` as one multi-statement request. Each `UPDATE` is its own
/// transaction, so a conflict on one row loses no other row's write.
async fn write_view_metrics(db: &dyn Db, flush: &str, snapshots: &[ViewMetricsSnapshot]) -> Result<(), crate::ports::DbError> {
    let mut sql = String::new();
    let mut binds = vec![("flush".to_string(), json!(flush))];
    for (i, snapshot) in snapshots.iter().enumerate() {
        let (stmt, b) = view_metrics_statement(i, snapshot);
        sql.push_str(&stmt);
        binds.extend(b);
    }
    let binds: Vec<(&str, Value)> = binds.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
    query_retrying(db, &sql, &binds).await.map(|_| ())
}

/// Write every dirty view's metrics to its `_00_query` row and clear the dirty
/// marks. Returns how many rows were written. Same columns as the old
/// per-ingest write, so the row shape is preserved, with registration/ingest
/// stages added (registration still writes `rowCount` synchronously, so first
/// paint does not wait on this).
///
/// [`VIEW_METRICS_FLUSH_BATCH`] views per request. One request per view put
/// 300 sequential round trips into every flush on Cloudflare (2.5 to 7 s per
/// alarm, holding the TTL sweep, the CRDT fold and the inbox replay behind
/// it). A batch that still fails is retried a view at a time, so one bad row
/// keeps only itself dirty.
pub async fn flush_view_metrics(
    db: &dyn Db,
    view_metrics: &crate::view_metrics::ViewMetrics,
) -> usize {
    let snapshots: Vec<ViewMetricsSnapshot> = {
        let mut map = view_metrics.write().await;
        map.iter_mut()
            .filter(|(_, st)| st.dirty)
            .map(|(view_id, st)| {
                st.dirty = false;
                ViewMetricsSnapshot {
                    view_id: view_id.clone(),
                    row_count: st.row_count,
                    update_count: std::mem::take(&mut st.update_count),
                    last_ingest_ms: st.last_ingest_ms,
                    percentiles: st.percentiles(),
                    registration: st.registration.clone(),
                    ingest: st.ingest.clone(),
                }
            })
            .collect()
    };
    if snapshots.is_empty() {
        return 0;
    }
    let seq = VIEW_METRICS_FLUSH_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let flush = format!("{}-{seq}", crate::now_epoch_ms());
    let mut written = 0usize;
    for (n, chunk) in snapshots.chunks(VIEW_METRICS_FLUSH_BATCH).enumerate() {
        let e = match write_view_metrics(db, &flush, chunk).await {
            Ok(()) => {
                written += chunk.len();
                continue;
            }
            Err(e) => e,
        };
        if matches!(e, crate::ports::DbError::Transport(_)) {
            // The database did not answer (a timeout, a 5xx): another request
            // would not either. Retrying each view of a batch after a 30 s
            // timeout held the Cloudflare alarm, and every timer behind it,
            // for minutes while the shared DB stalled (2026-10-22).
            let left = &snapshots[n * VIEW_METRICS_FLUSH_BATCH..];
            keep_view_metrics_dirty(view_metrics, left).await;
            warn!(target: "ssp::view_metrics", error = %e, views = left.len(), "Failed to persist per-view metrics; kept for the next flush");
            break;
        }
        // A statement the database refused: find the row, one view at a
        // time. Some rows may have landed: `$flush` keeps their counts from doubling.
        for (i, snapshot) in chunk.iter().enumerate() {
            match write_view_metrics(db, &flush, std::slice::from_ref(snapshot)).await {
                Ok(()) => written += 1,
                Err(e) => {
                    let transport = matches!(e, crate::ports::DbError::Transport(_));
                    let kept = if transport { &chunk[i..] } else { std::slice::from_ref(snapshot) };
                    keep_view_metrics_dirty(view_metrics, kept).await;
                    warn!(target: "ssp::view_metrics", error = %e,
                        view_id = %crate::edges::format_incantation_id(&snapshot.view_id), "Failed to persist per-view metrics");
                    if transport {
                        let rest = snapshots.get((n + 1) * VIEW_METRICS_FLUSH_BATCH..).unwrap_or(&[]);
                        keep_view_metrics_dirty(view_metrics, rest).await;
                        return written;
                    }
                }
            }
        }
    }
    written
}

/// Put `snapshots` back as dirty, with their ingest counts: the next flush
/// writes them.
async fn keep_view_metrics_dirty(view_metrics: &crate::view_metrics::ViewMetrics, snapshots: &[ViewMetricsSnapshot]) {
    let mut map = view_metrics.write().await;
    for snapshot in snapshots {
        let state = map.entry(snapshot.view_id.clone()).or_default();
        state.update_count = state.update_count.saturating_add(snapshot.update_count);
        state.dirty = true;
    }
}

fn valid_record_id(id: &str) -> bool {
    matches!(id.split_once(':'), Some((t, k)) if !t.is_empty() && !k.is_empty())
}

/// Raise the ledger rows of `versions` (see `Circuit::take_made_up_row_versions`)
/// to the versions the views name those records with, so the next write of one
/// goes on from there. One statement, in queue order behind the edges that
/// carry them. A ledger row that is gone, still under its old random id, or
/// further by now stays as it is.
pub(crate) fn raise_ledger(versions: Vec<(String, i64)>) -> Option<crate::edges::PublicationCleanup> {
    let rows = versions
        .iter()
        .filter(|(id, _)| valid_record_id(id))
        .map(|(id, version)| format!("{{ key: _00_version:[{id}], version: {version} }}"))
        .collect::<Vec<_>>();
    (!rows.is_empty()).then(|| {
        crate::edges::PublicationCleanup::Statement(format!(
            "FOR $r IN [{}] {{ UPDATE $r.key SET version = $r.version WHERE version < $r.version RETURN NONE }}",
            rows.join(", ")
        ))
    })
}

/// Edge cleanup a deleted row owes beyond its own view deltas: every edge to
/// it in its owner's `_00_list_ref*` table (and the anon table), including
/// edges from views this circuit no longer holds. `row` is the row as it was
/// before the delete; `id` is `table:id`.
pub(crate) fn delete_cleanup(
    ref_mode: ssp_protocol::RefMode,
    anonymous_live_queries: bool,
    id: &str,
    row: &Value,
) -> Vec<crate::edges::PublicationCleanup> {
    let mut cleanup = Vec::new();
    if !valid_record_id(id) {
        return cleanup;
    }
    if let Some(owner) = row.get("owner").and_then(|v| v.as_str()) {
        cleanup.push(crate::edges::PublicationCleanup::DropEdgesTo {
            table: crate::tables::list_ref_table(ref_mode, owner),
            record: id.to_string(),
        });
    }
    if anonymous_live_queries {
        cleanup.push(crate::edges::PublicationCleanup::DropEdgesTo {
            table: "_00_list_ref_anon".to_string(),
            record: id.to_string(),
        });
    }
    cleanup
}

/// Wipe the in-memory circuit and every view edge in the database. Used by
/// the `/reset` route and by the standalone restore path (the restored dump
/// carries pre-restore `_00_list_ref*` rows that no longer match any circuit).
pub async fn wipe_circuit_and_edges(
    db: &dyn Db,
    processor: &Arc<RwLock<Circuit>>,
    telemetry: &dyn Telemetry,
    ref_mode: ssp_protocol::RefMode,
) {
    let old_view_count = {
        let mut circuit = processor.write().await;
        let count = circuit.view_count();
        *circuit = Circuit::new();
        count
    };

    telemetry.gauge_add("view_count", -(old_view_count as i64));

    // Delete all edges. In dedicated mode that's every
    // `_00_list_ref_user_*` table; single mode is just the global one.
    match ref_mode {
        ssp_protocol::RefMode::Single => {
            if let Err(e) = db.query("DELETE _00_list_ref", &[]).await {
                error!("Failed to delete all edges on reset: {}", e);
            }
        }
        ssp_protocol::RefMode::Dedicated => {
            // Walk every per-user list_ref table and wipe it. Cheap because
            // this path is only used in tests / explicit resets / restores.
            match db.query("INFO FOR DB", &[]).await {
                Ok(results) => {
                    let tables = results
                        .first()
                        .and_then(|v| v.get("tables"))
                        .and_then(|t| t.as_object())
                        .cloned()
                        .unwrap_or_default();
                    for name in tables.keys() {
                        if !name.starts_with("_00_list_ref_user_") {
                            continue;
                        }
                        if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                            continue;
                        }
                        let stmt = format!("DELETE {}", name);
                        if let Err(e) = db.query(&stmt, &[]).await {
                            error!(table = %name, "Failed to delete edges on reset: {}", e);
                        }
                    }
                }
                Err(e) => error!("Failed to enumerate edge tables on reset: {}", e),
            }
        }
    }
}

#[cfg(test)]
mod initial_publish_wait_tests {
    use super::waits_for_initial_publish;
    use crate::edges::MAX_TX_STATEMENTS;

    #[test]
    fn waits_only_for_a_one_transaction_view_with_room_in_the_queue() {
        let one_tx = MAX_TX_STATEMENTS as i64;
        assert!(waits_for_initial_publish("materializing", 3, true));
        assert!(waits_for_initial_publish("materializing", one_tx, true));
        assert!(!waits_for_initial_publish("ready", 3, true), "nothing to publish");
        assert!(!waits_for_initial_publish("materializing", one_tx + 1, true), "several transactions");
        assert!(!waits_for_initial_publish("materializing", 3, false), "a backed-up queue");
    }
}
