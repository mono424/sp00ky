use anyhow::Context;
use axum::{
    Router,
    extract::{Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;

use ssp::circuit::{Circuit, Record};
use ssp::circuit::view::OutputFormat;
use tokio::signal;
use tracing::{debug, error, info, warn};

// Expose modules for use in main.rs and tests
mod changefeed;
pub mod adapters;
pub mod edge_updates;
pub mod maintenance_host;
pub mod metrics;
pub mod open_telemetry;
pub mod tables;
pub mod view_metrics;
pub mod warm;

use metrics::Metrics;
use view_metrics::ViewMetrics;

use ssp_node::allowlist_state::QueryAllowlist;
use ssp_node::jobs::{
    JobConfig, JobControl, JobDispatcher, JobEntry, JobRunner,
};
use tokio::sync::mpsc;

/// Shared database connection, shared across tasks without copying.
///
/// `ReconnectingDb` rather than a bare `Surreal<Client>` so that a SurrealDB
/// restart — which wipes the server-side HTTP session every handle is pinned to
/// — is survivable. Reach the live handle with `.handle()`; see
/// [`maintenance::db::ReconnectingDb`] for why re-signin alone cannot recover.
pub type SharedDb = Arc<maintenance::db::ReconnectingDb>;

// Status types live in the portable core; re-exported for compatibility.
pub use ssp_node::{error_codes, SspError, SspStatus};

#[derive(Clone)]
pub struct AppState {
    pub db: SharedDb,
    pub processor: Arc<RwLock<Circuit>>,
    pub status: Arc<RwLock<SspStatus>>,
    pub metrics: Arc<Metrics>,
    pub job_config: Arc<JobConfig>,
    /// Admission control for job execution — the only way onto the runner.
    pub job_dispatcher: Arc<JobDispatcher>,
    /// Shared cancellation/kill state, also held by the `JobRunner`. Lets the
    /// `/job/kill` and `/job/retry` handlers cancel in-flight requests and drop
    /// queued jobs without racing the runner (which stays the sole `status` writer).
    pub job_control: JobControl,
    pub ssp_id: String,
    pub scheduler_url: Option<String>,
    pub start_time: std::time::Instant,
    /// Per-view rolling materialization-latency samples plus running
    /// update/error counters. Persisted onto `_00_query` after each
    /// affected ingest step.
    pub view_metrics: Arc<ViewMetrics>,
    /// `_00_query` / `_00_list_ref` storage layout. See
    /// `ssp_protocol::RefMode` and `crate::tables`.
    pub ref_mode: ssp_protocol::RefMode,
    /// When `true`, anonymous (empty `auth_id`) query registrations are routed
    /// to the world-readable `_00_list_ref_anon` table so logged-out clients
    /// can sync live. See `Config::anonymous_live_queries`.
    pub anonymous_live_queries: bool,
    /// Version of the upstream SurrealDB server, queried once at startup
    /// (`"unknown"` if the query failed). Surfaced via `/info` so the DevTools
    /// can report the SurrealDB backend version.
    pub surrealdb_version: String,
    /// Shared bounded publication queue. Accepted work retains capacity until
    /// publication or lifecycle invalidation, including source-commit waits
    /// and parked retries. The throttle debounces only the start of a burst.
    pub edge_update_tx: ssp_node::edges::EdgePublisher,
    /// Backend health monitoring — standalone mode only (`None` in cluster
    /// mode, where the scheduler owns backend healthchecks). Populated from
    /// `SPKY_BACKENDS` and live-updatable via `PUT /backends`.
    pub backend_health: Option<maintenance::BackendHealthCache>,
    /// Live-updatable backend configs backing the health monitor.
    pub shared_backend_configs: Option<maintenance::SharedBackendConfigs>,
    /// Platform port bundle (see `ssp-node` + `docs/platform-architecture.md`).
    /// Handlers migrate onto these ports incrementally; today it proves
    /// construction/object-safety and carries the VM adapters.
    pub platform: ssp_node::Platform,
    /// Bearer secret for the authenticated route group (`NodeConfig.auth_secret`).
    /// Empty accepts any bearer (dev only).
    pub auth_secret: String,
    /// The portable node — serves every route already migrated out of this
    /// shell (mounted as the axum fallback in `create_app`).
    pub node: Arc<ssp_node::SspNode>,
    /// Env-derived options for the node's routes (`SPKY_SSP_RETIRE_DRAIN_SECS`).
    pub route_options: ssp_node::handover::RouteOptions,
    /// Cluster row checkpoints, for the write a promotion out of standby
    /// schedules (see `node_fallback`). `None` standalone or without a dir.
    pub row_checkpoints: Option<Arc<warm::RowCheckpoints>>,
    /// Files of `BACKEND "r2"` buckets (`/bucket/*`, see `ssp_node::bucket`),
    /// kept under `SPKY_BUCKET_DIR`. `None` when that is unset.
    pub buckets: Option<Arc<ssp_node::bucket::BucketService>>,
}

// --- Request/Response DTOs ---


// --- Configuration ---

/// Node configuration now lives in the portable core (`ssp_node::NodeConfig`)
/// so both shells share one definition; this shell builds it from env vars.
pub use ssp_node::NodeConfig as Config;

/// The view count a heartbeat reports, without waiting on the circuit.
///
/// Liveness must not queue behind the circuit lock: a checkpoint or a long
/// registration holds it for tens of seconds, and tokio's `RwLock` is
/// write-preferring, so once an `/ingest` writer is parked behind that holder
/// a plain `read()` here parks behind the writer too. Past 30 s of silence
/// the scheduler evicts the SSP and it exits — for a view count nobody needed
/// to be exact. When the lock is busy the last observed count is reported.
pub fn heartbeat_view_count(processor: &Arc<RwLock<Circuit>>, last: &mut usize) -> usize {
    if let Ok(circuit) = processor.try_read() {
        *last = circuit.view_count();
    }
    *last
}

/// `@crdt` fold tuning from `SPKY_CRDT_*` (see `ssp_node::crdt::FoldConfig`).
fn crdt_fold_config() -> ssp_node::crdt::FoldConfig {
    fn env<T: std::str::FromStr>(name: &str) -> Option<T> {
        std::env::var(name).ok().and_then(|s| s.parse().ok())
    }
    let d = ssp_node::crdt::FoldConfig::default();
    ssp_node::crdt::FoldConfig {
        cache_size: env("SPKY_CRDT_CACHE_SIZE").unwrap_or(d.cache_size),
        idle_ms: env::<u64>("SPKY_CRDT_FOLD_IDLE_SECS").map_or(d.idle_ms, |s| s * 1000),
        max_rows: env("SPKY_CRDT_FOLD_MAX_ROWS").unwrap_or(d.max_rows),
        max_bytes: env("SPKY_CRDT_FOLD_MAX_BYTES").unwrap_or(d.max_bytes),
        min_gap_ms: env::<u64>("SPKY_CRDT_FOLD_MIN_GAP_SECS").map_or(d.min_gap_ms, |s| s * 1000),
        workers: env::<usize>("SPKY_CRDT_FOLD_WORKERS").filter(|n| *n > 0).unwrap_or(d.workers),
        tick_ms: env::<u64>("SPKY_CRDT_FOLD_TICK_MS").filter(|n| *n > 0).unwrap_or(d.tick_ms),
        presence_ttl_secs: env("SPKY_CRDT_PRESENCE_TTL_SECS").unwrap_or(d.presence_ttl_secs),
        ..d
    }
}

pub fn load_config() -> Config {
    let scheduler_url = std::env::var("SPKY_SCHEDULER_URL").ok();
    Config {
        listen_addr: std::env::var("SPKY_SSP_LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:8667".to_string()),
        // SPKY_DB_URL is canonical; SPKY_DB_WS kept as a legacy fallback
        // (any scheme is accepted — ws:// URLs are normalized to HTTP).
        db_addr: std::env::var("SPKY_DB_URL")
            .or_else(|_| std::env::var("SPKY_DB_WS"))
            .unwrap_or_else(|_| "http://127.0.0.1:8000".to_string()),
        db_user: std::env::var("SPKY_DB_USER").unwrap_or_else(|_| "root".to_string()),
        db_pass: std::env::var("SPKY_DB_PASS").unwrap_or_else(|_| "root".to_string()),
        db_ns: std::env::var("SPKY_DB_NS").unwrap_or_else(|_| "test".to_string()),
        db_db: std::env::var("SPKY_DB_NAME").unwrap_or_else(|_| "test".to_string()),
        scheduler_url,
        ssp_id: std::env::var("SPKY_SSP_ID")
            .unwrap_or_else(|_| format!("ssp-{}", uuid::Uuid::new_v4())),
        heartbeat_interval_ms: std::env::var("HEARTBEAT_INTERVAL_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(5000),
        advertise_addr: std::env::var("SPKY_SSP_ADVERTISE_ADDR").ok(),
        ttl_cleanup_interval_secs: std::env::var("TTL_CLEANUP_INTERVAL_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(60),
        schema_poll_secs: std::env::var("SPKY_SCHEMA_POLL_SECS")
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(15),
        view_metrics_flush_ms: std::env::var("SPKY_SSP_VIEW_METRICS_FLUSH_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(2000),
        register_max_wait_secs: std::env::var("SPKY_SSP_REGISTER_MAX_WAIT_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(180),
        ref_mode: std::env::var("SPKY_SSP_REF_MODE")
            .ok()
            .as_deref()
            .and_then(ssp_protocol::RefMode::parse_str)
            .unwrap_or_default(),
        query_allowlist: std::env::var("SPKY_SSP_QUERY_ALLOWLIST")
            .ok()
            .map(|v| {
                v.parse::<ssp::allowlist::Mode>().unwrap_or_else(|e| {
                    tracing::warn!(error = %e, "SPKY_SSP_QUERY_ALLOWLIST ignored");
                    ssp::allowlist::Mode::Off
                })
            })
            .unwrap_or_default(),
        anonymous_live_queries: std::env::var("SPKY_SSP_ANON_LIVE_QUERIES")
            .map(|v| {
                let v = v.trim().to_ascii_lowercase();
                v == "1" || v == "true"
            })
            .unwrap_or(false),
        impersonation: ssp_protocol::impersonation::env_enabled(
            std::env::var(ssp_protocol::impersonation::ENV_FLAG).ok().as_deref(),
        ),
        // Idle-to-active debounce only: a burst arriving while a publication
        // is in flight is merged into the next round regardless, so a short
        // window keeps the batching and takes most of the fixed delay out of
        // every lone remote edit (100 ms sat in front of each one before).
        query_update_throttle_ms: std::env::var("SPKY_SSP_QUERY_UPDATE_THROTTLE_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(20),
        merge_views: std::env::var("SPKY_SSP_MERGE_VIEWS")
            .map(|v| {
                let v = v.trim().to_ascii_lowercase();
                v == "1" || v == "true"
            })
            .unwrap_or(false),
        auth_secret: std::env::var("SPKY_AUTH_SECRET").unwrap_or_default(),
        // 200 was safe but slow: each page is a WHERE+ORDER BY+LIMIT pass over
        // the scheduler's replica (~0.3-0.6s on a 156k-row table), so a big
        // table took minutes and blew the scheduler's bootstrap budget. 1000
        // keeps pages ~1MB while cutting round-trips 5x.
        bootstrap_page_size: std::env::var("SPKY_SSP_BOOTSTRAP_PAGE_SIZE")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|n: &usize| *n > 0)
            .unwrap_or(1000),
        crdt: crdt_fold_config(),
        health_check_interval_secs: std::env::var("SPKY_HEALTH_CHECK_INTERVAL_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(15),
        // Never. A cluster node bootstraps from the scheduler proxy and keeps
        // its rows as row checkpoints (`warm`); a standalone node rebuilds
        // from its own database, which holds no content hash to verify a
        // snapshot against. The circuit snapshot `Runtime::checkpoint` writes
        // (the whole store as JSON, built in memory under the circuit lock)
        // is read by the portable and Cloudflare shells only; here it was
        // written every five minutes and never read.
        checkpoint_interval_secs: None,
        max_snapshot_age_secs: 3600,
    }
}

// --- Scheduler Registration Helper ---

/// Why a registration attempt failed, used by the caller's retry loop to decide
/// whether retrying can ever succeed.
enum RegisterError {
    /// The scheduler answered 503: it is up and reachable but `Cloning` /
    /// `Restoring` (a cold `--clean` re-clone, or the startup drift re-clone,
    /// which on a large tenant runs for ten minutes). Nothing to do but wait;
    /// see `register_with_retry` for why this does not burn the exit budget.
    NotReady(String),
    /// Transient: another 5xx, a transport/timeout error, or an unparseable
    /// response. Worth retrying, but bounded — a scheduler that never answers
    /// is a supervisor problem, and exiting hands it over.
    Retryable(String),
    /// Permanent for this process: the scheduler rejected the request with a
    /// 4xx (e.g. 400 bad ssp_id/url). Retrying the same payload won't help —
    /// surface it loudly instead of silently spinning.
    Fatal(String),
}

impl std::fmt::Display for RegisterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RegisterError::NotReady(m) => write!(f, "{}", m),
            RegisterError::Retryable(m) => write!(f, "{}", m),
            RegisterError::Fatal(m) => write!(f, "{}", m),
        }
    }
}

/// Whether a failed registration attempt restarts the exit budget instead of
/// spending it. A scheduler that answers "not ready" is alive and will admit us
/// when its clone finishes; exiting on a timer there only re-runs the same
/// wait from zero (observed as two pointless SSP restarts, `RestartCount`
/// climbing, and a ~2-minute gap in registration attempts each time).
fn registration_budget_restarts_on(err: &RegisterError) -> bool {
    matches!(err, RegisterError::NotReady(_))
}

/// Build the SSP registration payload and POST it to the scheduler.
/// Returns the registration response (which carries `snapshot_seq` and the
/// per-table content hashes the SSP must match after bootstrap) or an error
/// classified as retryable vs fatal.
async fn register_with_scheduler(
    client: &reqwest::Client,
    scheduler_url: &str,
    ssp_id: &str,
    listen_addr: &str,
    advertise_addr: Option<&str>,
    replaces: Option<&str>,
) -> Result<ssp_protocol::SspRegistrationResponse, RegisterError> {
    let scheduler_base = scheduler_url.trim_end_matches('/');
    let registration_url = format!("{}/ssp/register", scheduler_base);

    let registration_host = if let Some(addr) = advertise_addr {
        addr.to_string()
    } else {
        let (host, port) = listen_addr.rsplit_once(':').unwrap_or(("0.0.0.0", "8667"));
        if host == "0.0.0.0" || host == "127.0.0.1" {
            let hostname = hostname::get()
                .map(|h| h.to_string_lossy().into_owned())
                .unwrap_or_else(|_| host.to_string());
            format!("{}:{}", hostname, port)
        } else {
            listen_addr.to_string()
        }
    };

    // Collect relevant env vars to send to scheduler
    let env_vars: std::collections::HashMap<String, String> = [
        "SPKY_DB_URL", "SPKY_DB_NS", "SPKY_DB_NAME", "SPKY_DB_USER",
        "SPKY_SCHEDULER_URL", "SPKY_SSP_LISTEN_ADDR", "SPKY_SSP_ADVERTISE_ADDR", "SPKY_SSP_ID",
        "HEARTBEAT_INTERVAL_MS", "TTL_CLEANUP_INTERVAL_SECS",
    ].iter().filter_map(|&key| {
        std::env::var(key).ok().map(|val| (key.to_string(), val))
    }).collect();

    let payload = ssp_protocol::SspRegistration {
        ssp_id: ssp_id.to_string(),
        url: format!("http://{}", registration_host),
        version: env!("CARGO_PKG_VERSION").to_string(),
        ingest_batch_limit: ssp_protocol::MAX_INGEST_BATCH_RECORDS,
        env: if env_vars.is_empty() { None } else { Some(env_vars) },
        replaces: replaces.map(str::to_string),
    };

    match client
        .post(&registration_url)
        .json(&payload)
        // Bound a single attempt so a hung connection can't stall the retry
        // loop. Per-request (not client-wide) so it doesn't shorten the proxy
        // bootstrap queries that reuse the same client. Generous on purpose:
        // the scheduler answers only after its registration section gets
        // `drain_lock`, which a drain in progress legitimately holds for tens
        // of seconds. At 10 s every such wait became a retry, and every retry
        // queued one more registration that froze, drained and bumped the
        // generation (four of them on whitepawn, 2026-10-09).
        .timeout(std::time::Duration::from_secs(60))
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => resp
            .json::<ssp_protocol::SspRegistrationResponse>()
            .await
            // A 2xx with an unparseable body is almost always a transient proxy
            // hiccup — retry rather than give up.
            .map_err(|e| RegisterError::Retryable(format!("Failed to parse registration response: {}", e))),
        // 503: the scheduler is up but Cloning/Restoring → wait it out.
        Ok(resp) if resp.status() == StatusCode::SERVICE_UNAVAILABLE => {
            Err(RegisterError::NotReady(format!("HTTP {}", resp.status())))
        }
        // Any other 5xx: scheduler unhealthy → retry within the budget.
        Ok(resp) if resp.status().is_server_error() => {
            Err(RegisterError::Retryable(format!("HTTP {}", resp.status())))
        }
        // 4xx (e.g. 400 bad ssp_id/url): a real misconfiguration → fatal.
        Ok(resp) => Err(RegisterError::Fatal(format!("HTTP {}", resp.status()))),
        // Connection refused / DNS not ready / timeout: scheduler not up yet → retry.
        Err(e) => Err(RegisterError::Retryable(format!("{}", e))),
    }
}

/// Retry `register_with_scheduler` with exponential backoff, carrying the
/// process-exit policy — only returns on success.
///
/// The scheduler returns 503 while `Cloning`/`Restoring` (e.g. a cold
/// `--clean` re-clone), and may be unreachable for a moment while DNS/the
/// container comes up — both are transient. A single attempt that gave up
/// (the old behaviour) left the SSP a permanently-unregistered zombie: it
/// never exited, so the supervisor's restart-on-failure policy never fired,
/// and the heartbeat loop only runs once status==Ready. So we keep trying
/// within a budget, then exit so the supervisor reruns the whole handshake
/// against a (by then) Ready scheduler.
///
/// Exit codes: 6 = fatal rejection (4xx, retrying won't help); 5 = retry
/// budget exhausted. Distinct from the data-bootstrap exit(2) and heartbeat
/// exit(3)/exit(4) so the failure mode is identifiable in logs.
#[allow(clippy::too_many_arguments)]
async fn register_with_retry(
    client: &reqwest::Client,
    scheduler_url: &str,
    ssp_id: &str,
    listen_addr: &str,
    advertise_addr: Option<&str>,
    replaces: Option<&str>,
    register_max_wait_secs: u64,
    status: &Arc<RwLock<SspStatus>>,
) -> ssp_protocol::SspRegistrationResponse {
    let max_wait = std::time::Duration::from_secs(register_max_wait_secs);
    let started = std::time::Instant::now();
    // The exit budget counts time since the scheduler last answered "not
    // ready", not since we started: a reachable scheduler mid-clone is not a
    // failure to escalate, it is the thing we are waiting for.
    let mut start = started;
    let mut backoff_ms: u64 = 1000;
    loop {
        match register_with_scheduler(client, scheduler_url, ssp_id, listen_addr, advertise_addr, replaces)
            .await
        {
            Ok(r) => {
                info!(
                    snapshot_seq = r.snapshot_seq,
                    tables = r.table_hashes.len(),
                    waited_secs = started.elapsed().as_secs(),
                    standby = r.standby,
                    "Successfully registered with scheduler"
                );
                return r;
            }
            Err(RegisterError::Fatal(e)) => {
                error!(
                    error = %e,
                    "Scheduler rejected registration (non-retryable) — exiting for visibility"
                );
                *status.write().await = SspStatus::Failed;
                std::process::exit(6);
            }
            Err(err @ RegisterError::NotReady(_)) if registration_budget_restarts_on(&err) => {
                start = std::time::Instant::now();
                info!(
                    error = %err,
                    waited_secs = started.elapsed().as_secs(),
                    "Scheduler is up but not ready (cloning or restoring); waiting for it"
                );
                tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(10_000);
            }
            Err(RegisterError::Retryable(e)) | Err(RegisterError::NotReady(e)) => {
                let elapsed = start.elapsed();
                if elapsed >= max_wait {
                    error!(
                        error = %e,
                        waited_secs = elapsed.as_secs(),
                        max_wait_secs = register_max_wait_secs,
                        "Scheduler registration still failing after max wait — exiting for restart"
                    );
                    *status.write().await = SspStatus::Failed;
                    std::process::exit(5);
                }
                warn!(
                    error = %e,
                    backoff_ms,
                    waited_secs = elapsed.as_secs(),
                    "Scheduler not ready for registration, retrying"
                );
                tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(10_000);
            }
        }
    }
}

/// Ask the scheduler to settle a bootstrap integrity mismatch against its
/// replica *content* (see `handle_bootstrap_verify`). Returns `None` when no
/// verdict could be obtained — standalone mode, an older scheduler without the
/// endpoint (404), or a transport error — so the caller can fall back to the
/// legacy re-register-and-retry path.
async fn verify_bootstrap_with_scheduler(
    scheduler_url: &str,
    ssp_id: &str,
    actual: &BTreeMap<String, String>,
) -> Option<ssp_protocol::SspBootstrapVerifyResponse> {
    let url = format!(
        "{}/ssp/bootstrap-verify",
        scheduler_url.trim_end_matches('/')
    );
    let payload = ssp_protocol::SspBootstrapVerifyRequest {
        ssp_id: ssp_id.to_string(),
        table_hashes: actual.clone(),
    };

    let resp = reqwest::Client::new()
        .post(&url)
        .json(&payload)
        // The scheduler rehashes the disputed tables from content, which on a
        // large table is seconds of paged reads — generous, but bounded so a
        // hung scheduler can't park the bootstrap forever.
        .timeout(std::time::Duration::from_secs(120))
        .send()
        .await;

    match resp {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(v) => Some(v),
            Err(e) => {
                warn!(error = %e, "Could not parse bootstrap-verify response; falling back to re-register");
                None
            }
        },
        Ok(r) => {
            warn!(status = %r.status(), "Scheduler bootstrap-verify unavailable; falling back to re-register");
            None
        }
        Err(e) => {
            warn!(error = %e, "Scheduler bootstrap-verify request failed; falling back to re-register");
            None
        }
    }
}

// --- Bootstrap Source ---

/// Abstraction for database access during bootstrap.
/// In standalone mode, bootstraps directly from SurrealDB.
/// In cluster mode, bootstraps from the scheduler's HTTP proxy.
pub enum BootstrapSource {
    /// Direct SurrealDB connection (standalone mode)
    Direct(SharedDb),
    /// HTTP proxy to scheduler's snapshot DB (cluster mode)
    Proxy {
        client: reqwest::Client,
        proxy_url: String,
    },
}

/// Publishes bootstrap progress to the scheduler so the admin dashboard can
/// render a real progress bar instead of a spinner.
///
/// Deliberately advisory: every post is fire-and-forget, failures are swallowed
/// at `debug`, and nothing about the bootstrap waits on it. It is also
/// throttled to one post per `MIN_POST_INTERVAL`, because a table of a few
/// million rows pages fast enough to otherwise turn a progress bar into a
/// denial-of-service against our own scheduler. The final post of each table is
/// forced through the throttle so the bar always lands on a truthful number.
pub struct BootstrapReporter {
    client: reqwest::Client,
    url: String,
    ssp_id: String,
    state: std::sync::Mutex<ssp_protocol::BootstrapProgress>,
    /// Last time a post actually went out. `None` = never.
    last_post: std::sync::Mutex<Option<std::time::Instant>>,
}

impl BootstrapReporter {
    const MIN_POST_INTERVAL: std::time::Duration = std::time::Duration::from_millis(1000);

    pub fn new(client: reqwest::Client, scheduler_base: &str, ssp_id: String) -> Self {
        Self {
            client,
            url: format!("{}/ssp/bootstrap-progress", scheduler_base.trim_end_matches('/')),
            ssp_id,
            state: std::sync::Mutex::new(ssp_protocol::BootstrapProgress::default()),
            last_post: std::sync::Mutex::new(None),
        }
    }

    /// Total table count, known once `INFO FOR DB` has been read.
    pub async fn set_total(&self, total: usize) {
        {
            let mut st = self.state.lock().expect("bootstrap progress poisoned");
            st.tables_total = total;
            st.tables_done = 0;
            st.rows_loaded = 0;
            st.current_table = None;
        }
        self.post(true).await;
    }

    pub async fn start_table(&self, table: &str) {
        {
            let mut st = self.state.lock().expect("bootstrap progress poisoned");
            st.current_table = Some(table.to_string());
        }
        self.post(true).await;
    }

    /// One page landed. Throttled — this is the hot call.
    pub async fn add_rows(&self, n: usize) {
        {
            let mut st = self.state.lock().expect("bootstrap progress poisoned");
            st.rows_loaded = st.rows_loaded.saturating_add(n as u64);
        }
        self.post(false).await;
    }

    pub async fn finish_table(&self) {
        {
            let mut st = self.state.lock().expect("bootstrap progress poisoned");
            st.tables_done = st.tables_done.saturating_add(1);
            st.current_table = None;
        }
        self.post(true).await;
    }

    /// One of several tables in flight at once is done; the current label
    /// (the phase) stays.
    pub async fn table_done(&self) {
        {
            let mut st = self.state.lock().expect("bootstrap progress poisoned");
            st.tables_done = st.tables_done.saturating_add(1);
        }
        self.post(true).await;
    }

    async fn post(&self, force: bool) {
        let payload = {
            // Both locks are held for a handful of instructions and never
            // across the await below.
            if !force {
                let mut last = self.last_post.lock().expect("bootstrap progress poisoned");
                let now = std::time::Instant::now();
                match *last {
                    Some(t) if now.duration_since(t) < Self::MIN_POST_INTERVAL => return,
                    _ => *last = Some(now),
                }
            } else {
                *self.last_post.lock().expect("bootstrap progress poisoned") =
                    Some(std::time::Instant::now());
            }
            let st = self.state.lock().expect("bootstrap progress poisoned");
            ssp_protocol::SspBootstrapProgressRequest {
                ssp_id: self.ssp_id.clone(),
                progress: st.clone(),
            }
        };

        if let Err(e) = self.client.post(&self.url).json(&payload).send().await {
            debug!(error = %e, "Bootstrap progress post failed (advisory, ignoring)");
        }
    }
}

impl BootstrapSource {
    /// The scheduler's id-range hashes for `table` (see `warm`). `None`
    /// standalone, from a scheduler that has none for the table or predates
    /// them, and on any error: the caller then lists or pages the whole table.
    async fn table_ranges(&self, table: &str) -> Option<ssp_protocol::range_hash::TableRanges> {
        let BootstrapSource::Proxy { client, proxy_url } = self else {
            return None;
        };
        let request = ssp_protocol::range_hash::RangeHashesRequest { table: table.to_string() };
        let resp = match client.post(format!("{proxy_url}/ranges")).json(&request).send().await {
            Ok(resp) => resp,
            Err(e) => {
                debug!(table, error = %e, "Range hashes request failed");
                return None;
            }
        };
        if !resp.status().is_success() {
            debug!(table, status = %resp.status(), "No range hashes from the scheduler");
            return None;
        }
        resp.json().await.ok()
    }

    async fn query(&self, surql: &str) -> anyhow::Result<Value> {
        match self {
            BootstrapSource::Direct(db) => {
                // JSON flattening lives with the Db adapter so the port impl
                // and this bootstrap path can never drift.
                crate::adapters::SurrealSdkDb::flatten_first(db, surql).await
            }
            BootstrapSource::Proxy { client, proxy_url } => {
                let url = format!("{}/query", proxy_url);
                let resp = client
                    .post(&url)
                    .json(&json!({"query": surql}))
                    .send()
                    .await
                    .with_context(|| format!("Proxy query failed: {}", surql))?;

                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Proxy returned {}: {}", status, body);
                }

                resp.json().await.context("Failed to parse proxy response")
            }
        }
    }
}

// --- Database Connection ---

pub async fn connect_database(config: &Config) -> anyhow::Result<SharedDb> {
    info!(addr = %config.db_addr, "Connecting to SurrealDB");

    let db_config = maintenance::db::DbConfig {
        url: config.db_addr.clone(),
        namespace: config.db_ns.clone(),
        database: config.db_db.clone(),
        username: config.db_user.clone(),
        password: config.db_pass.clone(),
    };
    let db = maintenance::db::ReconnectingDb::connect(&db_config)
        .await
        .context("Failed to connect to SurrealDB")?;

    // HTTP-engine tokens expire and the server-side session dies with a
    // SurrealDB restart; the run_server timer dispatcher keeps the handle both
    // fresh and reconnected via TimerKind::DbResignin
    // (maintenance::db::resignin_once). That timer is the periodic floor; this
    // healer is the fast path, reconnecting on the first query that reports a
    // dead session rather than up to a full interval later.
    maintenance::db::spawn_dead_session_healer(Arc::clone(&db));

    info!("Connected to SurrealDB successfully");
    Ok(db)
}

// --- Job Config Loading ---

/// Load job config from the SPKY_JOB_CONFIG env var (JSON).
/// Format: [{"name":"api","table":"job","base_url":"http://...","auth_token":null,"timeout":10,"timeout_overridable":false}, ...]
fn load_job_config_from_env() -> Arc<JobConfig> {
    let json = match std::env::var("SPKY_JOB_CONFIG") {
        Ok(v) if !v.is_empty() => v,
        _ => {
            info!("No SPKY_JOB_CONFIG set, job runner disabled");
            return Arc::new(JobConfig::default());
        }
    };

    // Single parser lives in ssp_node so every host (VM env var, CF Worker
    // binding) agrees on the shape + the null/[]→empty semantics.
    let cfg = JobConfig::from_json(&json);
    if cfg.job_tables.is_empty() {
        info!("SPKY_JOB_CONFIG lists no outbox backends, job runner disabled");
    } else {
        info!(job_tables = cfg.job_tables.len(), "Loaded job config from SPKY_JOB_CONFIG");
    }
    Arc::new(cfg)
}

// --- Router Setup ---

pub fn create_app(state: AppState) -> Router {
    // Routes NOT yet migrated into the portable core (ssp_node::SspNode).
    // Everything absent from this table falls through to `node_fallback`,
    // which dispatches into `node.route()` — migrated routes are simply
    // removed here, one at a time, keeping every commit green.
    //
    // Every SSP route now lives in the portable core (`SspNode::route`); the
    // shell is a pure adapter that converts axum requests and dispatches via
    // `node_fallback`. Auth + CORS are handled inside the core.
    Router::new().fallback(node_fallback).with_state(state)
}

/// Bridge axum → the portable node for every route the core already serves
/// (`/version`, `/log`, `/reset`, `/job/*`). Auth and CORS for these routes
/// live in `SspNode::route` — this shim only shuffles bytes.
async fn node_fallback(State(state): State<AppState>, req: Request) -> Response {
    if ssp_node::bucket::BucketService::handles(req.uri().path()) {
        return bucket_route(&state, req).await;
    }
    let method = match *req.method() {
        axum::http::Method::GET => ssp_node::Method::Get,
        axum::http::Method::POST => ssp_node::Method::Post,
        axum::http::Method::PUT => ssp_node::Method::Put,
        axum::http::Method::DELETE => ssp_node::Method::Delete,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    let path = routed_path(req.uri());
    let bearer = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .map(|s| s.to_string());
    let body = match axum::body::to_bytes(req.into_body(), 32 * 1024 * 1024).await {
        Ok(b) => b,
        Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
    };

    // A promotion out of standby is where this process takes over the shared
    // row checkpoint dir: schedule the write a fresh bootstrap would.
    let promote = method == ssp_node::Method::Post && path.trim_end_matches('/') == "/handover/promote";
    let was_standby = state.node.is_standby();
    let api_req = ssp_node::ApiRequest { method, path, bearer, body };
    match state.node.route_with(api_req, &state.route_options).await {
        Some(resp) => {
            if promote && resp.status == 200 && was_standby && !state.node.is_standby() {
                if let Some(rows) = &state.row_checkpoints {
                    rows.spawn_post_bootstrap_write(
                        Arc::clone(&state.processor),
                        Arc::clone(&state.status),
                        "promotion",
                    );
                }
            }
            let mut builder = Response::builder().status(resp.status);
            for (name, value) in &resp.headers {
                builder = builder.header(*name, value);
            }
            api_response(builder, resp.body)
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

fn api_response(builder: axum::http::response::Builder, body: ssp_node::ApiBody) -> Response {
    let (content_type, body) = match body {
        ssp_node::ApiBody::Json(v) => ("application/json".to_string(), axum::body::Body::from(v.to_string())),
        ssp_node::ApiBody::Text { content_type, body } => (content_type.to_string(), axum::body::Body::from(body)),
        ssp_node::ApiBody::Bytes { content_type, body } => (content_type, axum::body::Body::from(body)),
    };
    builder
        .header(axum::http::header::CONTENT_TYPE, content_type)
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// `/bucket/*`: files of `r2` buckets (see `ssp_node::bucket`). Public routes
/// (the caller's own SurrealDB token decides), so they sit outside the node's
/// bearer check.
async fn bucket_route(state: &AppState, req: Request) -> Response {
    let respond = |resp: ssp_node::ApiResponse| {
        let mut builder = Response::builder().status(resp.status);
        for (name, value) in &resp.headers {
            builder = builder.header(*name, value);
        }
        api_response(builder, resp.body)
    };
    if req.method() == axum::http::Method::OPTIONS {
        return respond(ssp_node::bucket::BucketService::preflight());
    }
    let Some(buckets) = state.buckets.as_ref() else {
        return (StatusCode::NOT_IMPLEMENTED, "no bucket storage configured (SPKY_BUCKET_DIR)").into_response();
    };
    let method = match *req.method() {
        axum::http::Method::GET => ssp_node::Method::Get,
        axum::http::Method::POST => ssp_node::Method::Post,
        axum::http::Method::PUT => ssp_node::Method::Put,
        axum::http::Method::DELETE => ssp_node::Method::Delete,
        _ => return StatusCode::METHOD_NOT_ALLOWED.into_response(),
    };
    let path = req.uri().path().to_string();
    let bearer = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .map(|s| s.to_string());
    let body = match axum::body::to_bytes(req.into_body(), ssp_node::bucket::DEFAULT_MAX_UPLOAD_BYTES + 1).await {
        Ok(b) => b,
        Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
    };
    respond(buckets.handle(ssp_node::ApiRequest { method, path, bearer, body }).await)
}

/// The `r2` bucket service over `SPKY_BUCKET_DIR`, or `None` when unset.
fn bucket_service(config: &Config, platform: &ssp_node::Platform) -> Option<Arc<ssp_node::bucket::BucketService>> {
    let dir = std::env::var("SPKY_BUCKET_DIR").ok().filter(|d| !d.trim().is_empty())?;
    info!(dir = %dir, "Serving r2 bucket files from a directory");
    Some(Arc::new(ssp_node::bucket::BucketService::new(
        Arc::new(adapters::DirObjectStore::new(dir)),
        Arc::clone(&platform.http),
        config.db_addr.clone(),
        config.db_ns.clone(),
        config.db_db.clone(),
    )))
}


// --- Server Lifecycle ---

pub async fn run_server() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    // Initialize observability
    let log_ring =
        open_telemetry::init_tracing().context("Failed to initialize OpenTelemetry tracing")?;
    let (meter_provider, metrics) =
        metrics::init_metrics().context("Failed to initialize metrics")?;
    let metrics = Arc::new(metrics);

    info!(
        "\n ____  ____  ____\n/ ___)/ ___)(  _ \\\n\\___ \\\\___ \\ ) __/\n(____/(____/(__)    v{}\n\nSp00ky Sync Provider — streaming mode\nBuilt: {}",
        env!("CARGO_PKG_VERSION"),
        env!("SPOOKY_BUILD_TIMESTAMP"),
    );

    let config = load_config();
    let db = connect_database(&config).await?;

    // Query the upstream SurrealDB server version once; surfaced via `/info`.
    let surrealdb_version = match db.handle().version().await {
        Ok(v) => v.to_string(),
        Err(e) => {
            info!(error = %e, "Could not read SurrealDB server version");
            "unknown".to_string()
        }
    };

    // Start with an empty circuit — self-bootstrap will populate it. The merge
    // policy goes in before anything registers: boot re-registration reads it
    // from the circuit, and this shell's cluster path bootstraps the circuit
    // directly rather than through `Runtime::bootstrap`.
    let processor_arc = Arc::new(RwLock::new(Circuit::new()));
    {
        let mut circuit = processor_arc.write().await;
        circuit.set_merge_views(config.merge_views);
        // Server-side row-version floor: an ingested body whose `_00_rv` is
        // missing or does not advance gets one that does, so subscribers
        // refetch. `SspNode::apply_circuit_policy` turns this on for the
        // `Runtime::bootstrap` path; this shell configures the cluster circuit
        // itself and used to leave it off, so a partial `_00_version` index
        // (whitepawn, 2026-09-07: a callee's `accepted` UPDATE reached the DB
        // and the scheduler, and the caller's edges stayed at version 1) went
        // straight through to every peer as "nothing changed".
        circuit.set_monotonic_row_versions(true);
    }
    let status = Arc::new(RwLock::new(SspStatus::Bootstrapping));

    // VM platform adapters (ssp-node ports) — constructed early because the
    // job runner consumes them. `timer_rx` feeds the timer dispatcher spawned
    // further down (once all its dependencies exist).
    let (platform, mut timer_rx) = adapters::vm_platform(db.clone(), metrics.clone());
    // Set by the heartbeat task when the scheduler asks for a CLEAN restart.
    // The graceful-shutdown checkpoint consults it, because persisting a
    // snapshot on the way out would recreate exactly the file the clean
    // restart just deleted.
    let clean_requested = Arc::new(AtomicBool::new(false));

    // HTTP-engine tokens expire; keep the long-lived shared handle fresh.
    platform
        .scheduler
        .schedule(
            ssp_node::TimerKind::DbResignin,
            ssp_node::now_epoch_ms() + maintenance::db::RESIGNIN_INTERVAL_SECS * 1000,
        )
        .await;

    // Load job configuration from SPKY_JOB_CONFIG env var
    let job_config = load_job_config_from_env();

    // Create job queue channel. This is a handoff buffer, not the queue: the
    // real queue is the backlog of `pending` rows in the outbox, and the
    // dispatcher is what bounds how many leave it at once. Sized well above any
    // sane per-table limit so a burst of admissions is never the thing that
    // blocks.
    let (job_queue_tx, job_queue_rx) = mpsc::channel::<JobEntry>(1024);

    // Shared kill/cancel state. Constructed unconditionally (AppState always needs
    // it); the runner only gets a clone when there are job tables to run.
    let job_control = JobControl::new();

    let job_dispatcher = Arc::new(JobDispatcher::new(
        Arc::clone(&platform.db),
        Arc::clone(&platform.spawner),
        Arc::clone(&platform.scheduler),
        job_queue_tx,
        job_control.clone(),
        job_config.clone(),
        config.ssp_id.clone(),
        config.scheduler_url.is_none(),
    ));

    // Spawn job runner if there are job tables configured
    if !job_config.job_tables.is_empty() {
        // Read each table's `_00_job_policy` row once up front, so the first
        // burst after a restart is governed by the deployed limit instead of
        // running at the default until the first drain refreshes it.
        job_dispatcher.preload_policies().await;

        let job_runner = JobRunner::new(
            job_queue_rx,
            Arc::clone(&platform.db),
            Arc::clone(&platform.http),
            Arc::clone(&platform.scheduler),
            Arc::clone(&platform.spawner),
            Arc::clone(&job_dispatcher),
        );
        tokio::spawn(async move {
            job_runner.run().await;
        });
        info!("Job runner started");

        // Recovery sweep for jobs the CREATE-only pickup path can't reach (rows
        // created while this SSP was down, or 'processing' rows orphaned by a
        // crash). Singlenode only: in cluster mode the scheduler assigns jobs
        // round-robin and the assignee is not persisted on the row, so a
        // DB-driven sweep here couldn't tell ownership and might double-execute —
        // cluster recovery is the scheduler's responsibility.
        if config.scheduler_url.is_none() {
            // Timer-driven (TimerKind::JobRecoverySweep): armed immediately so
            // the first pass runs as soon as the SSP is Ready (the startup
            // sweep), then re-armed every JOB_RECOVERY_INTERVAL_SECS by the
            // dispatcher below.
            platform
                .scheduler
                .schedule(ssp_node::TimerKind::JobRecoverySweep, ssp_node::now_epoch_ms())
                .await;
            info!(
                interval_secs = JOB_RECOVERY_INTERVAL_SECS,
                "Job recovery sweep timer armed"
            );
        } else {
            info!("Job recovery sweep disabled (cluster mode — recovery is the scheduler's responsibility)");
        }
    }

    // Move legacy `_00_version` rows to keyed ids (see
    // `maintenance::version_ledger`). Standalone only: in cluster mode the
    // scheduler runs it, and two runners would only race each other's
    // conflicts.
    if config.scheduler_url.is_none() {
        maintenance::version_ledger::spawn_migration(maintenance::db::DbConfig {
            url: config.db_addr.clone(),
            namespace: config.db_ns.clone(),
            database: config.db_db.clone(),
            username: config.db_user.clone(),
            password: config.db_pass.clone(),
        });
    }

    // Declarative schedules (`schedules:` / `workflows:` in sp00ky.yml). Same
    // singlenode-only reasoning as the recovery sweep: in cluster mode the
    // scheduler service is the single ticker, so an SSP that also ticked would
    // just lose the claim CAS and waste the work.
    let schedule_engine = ssp_node::schedules::build_engine(
        config.scheduler_url.is_none(),
        Arc::clone(&platform.db),
        job_control.clone(),
    );
    if schedule_engine.is_some() {
        // Armed immediately: the first pass plans any schedule whose spec changed
        // in the deploy that just happened, and can fire it in the same sweep.
        platform
            .scheduler
            .schedule(ssp_node::TimerKind::ScheduleSweep, ssp_node::now_epoch_ms())
            .await;
        info!(
            interval_secs = ssp_node::schedules::SCHEDULE_SWEEP_INTERVAL_SECS,
            "Schedule sweep timer armed"
        );
    } else {
        info!("Schedule sweep disabled (cluster mode — the scheduler service owns ticking)");
    }

    // Web Push (`push:` in sp00ky.yml, `_00_push_message`). Standalone only,
    // like the schedule engine: in cluster mode the scheduler hosts it.
    let push_engine = if config.scheduler_url.is_none() {
        build_push_engine(Arc::clone(&platform.db))
    } else {
        None
    };

    // Clone for scheduler integration
    let processor_for_scheduler = processor_arc.clone();

    let crdt = Arc::new(ssp_node::crdt::CrdtFold::new(config.crdt.clone(), config.ssp_id.clone()));

    // Bounded publisher for query edges. New bursts debounce for the configured
    // window; queued work then drains without a delay per item. Failed views
    // retain their slots and ordering while disjoint views can publish.
    // Bulk publication gets its own HTTP session. A slow edge transaction or
    // reconnect must not queue control-path work behind the same SDK handle.
    let edge_db = connect_database(&config).await?;
    let edge_connection_for_heartbeat = Arc::clone(&edge_db);
    maintenance::db::spawn_periodic_resignin(Arc::clone(&edge_db), maintenance::db::RESIGNIN_INTERVAL_SECS);
    let edge_db: Arc<dyn ssp_node::Db> = Arc::new(adapters::SurrealSdkDb::new(edge_db));
    let publication_gate = Arc::new(tokio::sync::Mutex::new(()));
    let edge_update_tx = ssp_node::edges::EdgePublisher::default();
    metrics.observe_publication(edge_update_tx.clone(), Arc::clone(&edge_connection_for_heartbeat));
    edge_update_tx.start(&platform, edge_db, processor_arc.clone(), publication_gate.clone(), config.ref_mode,
        std::time::Duration::from_millis(config.query_update_throttle_ms));

    // Standalone mode: this SSP owns the maintenance plane the scheduler
    // provides in cluster mode — backend health monitoring and the
    // backup/restore workers + routes. Gated on the same condition as the
    // job recovery sweep.
    let standalone = config.scheduler_url.is_none();
    let (backend_health, shared_backend_configs) = if standalone {
        let backends = maintenance::backend_health::backends_from_env();
        let cache = maintenance::create_health_cache(&backends);
        let configs = maintenance::create_shared_configs(&backends);
        // Timer-driven (TimerKind::BackendHealth): first sweep immediately,
        // re-armed every health_check_interval_secs by the dispatcher below.
        platform
            .scheduler
            .schedule(ssp_node::TimerKind::BackendHealth, ssp_node::now_epoch_ms())
            .await;
        (Some(cache), Some(configs))
    } else {
        (None, None)
    };


    // The portable node: serves every route already migrated out of this
    // shell (dispatched via the axum fallback in `create_app`).
    // Env vars surfaced verbatim in `/info` (the core never reads the
    // environment — the shell collects these once here).
    let info_env: Vec<(String, String)> = [
        "SPKY_DB_URL", "SPKY_DB_NS", "SPKY_DB_NAME", "SPKY_DB_USER",
        "SPKY_SCHEDULER_URL", "SPKY_SSP_LISTEN_ADDR", "SPKY_SSP_ADVERTISE_ADDR", "SPKY_SSP_ID",
        "HEARTBEAT_INTERVAL_MS", "TTL_CLEANUP_INTERVAL_SECS",
    ]
    .iter()
    .filter_map(|&key| std::env::var(key).ok().map(|val| (key.to_string(), val)))
    .collect();
    // Derive IP from SPKY_SSP_ADVERTISE_ADDR (e.g. "10.100.1.30:8667" -> "10.100.1.30").
    let advertise_ip = config
        .advertise_addr
        .as_deref()
        .and_then(|addr| addr.split(':').next().map(|s| s.to_string()));

    let node_backend_health: Option<Arc<dyn ssp_node::ports::BackendHealth>> =
        match (backend_health.clone(), shared_backend_configs.clone()) {
            (Some(cache), Some(configs)) => Some(Arc::new(
                adapters::MaintenanceBackendHealth { cache, configs },
            )),
            _ => None,
        };

    // Shared between the still-shell ingest handler (via AppState) and the
    // migrated register/unregister/crdt handlers (via SspNode) — one instance.
    let view_metrics = Arc::new(RwLock::new(std::collections::HashMap::new()));

    let node = Arc::new(ssp_node::SspNode {
        platform: platform.clone(),
        status: status.clone(),
        processor: processor_arc.clone(),
        publication_gate: publication_gate.clone(),
        job_config: job_config.clone(),
        job_control: job_control.clone(),
        job_dispatcher: Arc::clone(&job_dispatcher),
        ssp_id: config.ssp_id.clone(),
        auth_secret: config.auth_secret.clone(),
        ref_mode: config.ref_mode,
        merge_views: config.merge_views,
        version: env!("CARGO_PKG_VERSION"),
        surrealdb_version: surrealdb_version.clone(),
        advertise_ip,
        info_env,
        start_epoch_ms: ssp_node::now_epoch_ms(),
        bootstrap_warnings: Arc::new(RwLock::new(Vec::new())),
        backend_health: node_backend_health,
        crdt: crdt.clone(),
        view_metrics: view_metrics.clone(),
        edge_update_tx: edge_update_tx.clone(),
        anonymous_live_queries: config.anonymous_live_queries,
        impersonation: config.impersonation,
        query_allowlist: Arc::new(ssp_node::allowlist_state::QueryAllowlist::new(config.query_allowlist)),
        index_demand: Default::default(),
        standalone: config.scheduler_url.is_none(),
        schedule_engine,
        push_engine,
        ttl_cleanup_interval_secs: config.ttl_cleanup_interval_secs,
        view_metrics_flush_ms: config.view_metrics_flush_ms,
        bootstrap_page_size: config.bootstrap_page_size,
        checkpoint_interval_secs: config.checkpoint_interval_secs,
        max_snapshot_age_secs: config.max_snapshot_age_secs,
        schema_poll_secs: config.schema_poll_secs,
        schema_watch: Default::default(),
        last_heartbeat_seen: std::sync::Arc::new(std::sync::Mutex::new(None)),
        admin: ssp_node::admin::AdminState::new(ssp_node::admin::AdminSettings {
            data_disabled: ssp_node::admin::data_is_off(std::env::var("SPKY_ADMIN_DATA").ok().as_deref()),
            ..Default::default()
        }),
    });
    let runtime = ssp_node::Runtime::new(node.clone());

    // Which indexes this SSP holds and when they are wanted, kept in the
    // database for the SSP that replaces it (`ssp_node::index_memory`,
    // `ssp_node::index_demand`); the shutdown path writes once more.
    let index_recorder = Arc::new(
        ssp_node::index_memory::IndexRecorder::new(config.ssp_id.clone())
            .with_demand(Arc::clone(&node.index_demand)),
    );
    spawn_index_recorder(
        Arc::clone(&node),
        Arc::clone(&index_recorder),
        ssp_node::index_memory::Lineage::new(config.ssp_id.clone(), std::env::var("SPKY_SSP_REPLACES").ok()),
    );

    // Standalone changefeed tail: with no scheduler in front, this node reads
    // `SHOW CHANGES` itself when the schema was deployed with
    // `sync.transport: changefeed`. In cluster mode the scheduler tails.
    if standalone {
        // Its own session, for the same reason the scheduler's tail has one:
        // a `SHOW CHANGES` the server does not answer must not park the
        // node's control path behind it.
        let tail_db = connect_database(&config).await?;
        maintenance::db::spawn_periodic_resignin(Arc::clone(&tail_db), maintenance::db::RESIGNIN_INTERVAL_SECS);
        let _changefeed_stats = changefeed::spawn_if_configured(
            &config,
            tail_db,
            node.clone(),
            processor_arc.clone(),
            status.clone(),
        );
    }

    // Timer dispatcher: the VM shell's `on_timer` equivalent. Portable arms
    // (JobRecoverySweep/TtlCleanup/CircuitCheckpoint) run + re-arm in the core
    // via `runtime.on_timer` — the exact shape a DO shell drives from alarm().
    // Host-specific arms (BackendHealth/DbResignin — non-wasm `maintenance` +
    // reqwest) stay inline here.
    {
        let runtime = runtime.clone();
        let db = db.clone();
        let scheduler = Arc::clone(&platform.scheduler);
        let backend_cache = backend_health.clone();
        let backend_configs = shared_backend_configs.clone();
        let health_client = maintenance::backend_health::health_http_client();
        let health_interval_ms = config.health_check_interval_secs * 1000;
        tokio::spawn(async move {
            while let Some(kind) = timer_rx.recv().await {
                match &kind {
                    ssp_node::TimerKind::BackendHealth => {
                        if let (Some(configs), Some(cache)) = (&backend_configs, &backend_cache) {
                            maintenance::backend_health::check_backends_once(configs, cache, &health_client).await;
                            scheduler
                                .schedule(kind.clone(), ssp_node::now_epoch_ms() + health_interval_ms)
                                .await;
                        }
                    }
                    ssp_node::TimerKind::DbResignin => {
                        maintenance::db::resignin_once(&db).await;
                        scheduler
                            .schedule(
                                kind.clone(),
                                ssp_node::now_epoch_ms() + maintenance::db::RESIGNIN_INTERVAL_SECS * 1000,
                            )
                            .await;
                    }
                    _ => runtime.on_timer(kind).await,
                }
            }
        });
    }

    // Row checkpoints: cluster mode only. A standalone SSP rebuilds from its
    // own database, which holds no hash to verify a checkpoint against.
    let row_checkpoints = if standalone { None } else { warm::RowCheckpoints::from_env() };
    if let Some(rows) = &row_checkpoints {
        // Blue/green: the directory is shared with the SSP this one replaces
        // (or its replacement), and only the one serving writes it. Never a
        // standby, never once retired (its successor owns it from the
        // retire on, the SIGTERM write included); `Stopping` is the shutdown
        // write of a serving SSP. A contended status lock reads as "not now".
        let node = Arc::clone(&node);
        rows.set_gate(Box::new(move || {
            !node.is_standby()
                && node
                    .status
                    .try_read()
                    .is_ok_and(|s| matches!(*s, SspStatus::Ready | SspStatus::Stopping))
        }));
    }
    let route_options = ssp_node::handover::RouteOptions {
        retire_drain: std::env::var("SPKY_SSP_RETIRE_DRAIN_SECS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map(std::time::Duration::from_secs)
            .unwrap_or(ssp_node::handover::DEFAULT_RETIRE_DRAIN),
    };

    let state = AppState {
        db: db.clone(),
        processor: processor_arc.clone(),
        status: status.clone(),
        metrics: metrics.clone(),
        job_config,
        job_dispatcher,
        job_control,
        ssp_id: config.ssp_id.clone(),
        scheduler_url: config.scheduler_url.clone(),
        start_time: std::time::Instant::now(),
        view_metrics,
        ref_mode: config.ref_mode,
        anonymous_live_queries: config.anonymous_live_queries,
        surrealdb_version,
        edge_update_tx,
        backend_health,
        shared_backend_configs,
        platform: platform.clone(),
        auth_secret: config.auth_secret.clone(),
        node: Arc::clone(&node),
        route_options,
        row_checkpoints: row_checkpoints.clone(),
        buckets: bucket_service(&config, &platform),
    };

    let publication_for_heartbeat = state.edge_update_tx.clone();
    let mut app = create_app(state);

    // `/logs` is the one route that cannot live in the portable core: it is an
    // open-ended SSE stream, and `ssp_node::ApiBody` models only fully buffered
    // JSON/text responses. Giving the core a streaming body type would touch
    // every host (including the CF Worker shell) for the benefit of this single
    // endpoint, so the axum shell serves it directly — with the same bearer
    // auth the core applies to its own non-public routes.
    app = app.merge(
        Router::new()
            .route("/logs", axum::routing::get(logs_stream_handler))
            .layer(middleware::from_fn_with_state(
                config.auth_secret.clone(),
                auth_middleware,
            ))
            .with_state(Arc::clone(&log_ring)),
    );

    // The control plane moved SurrealDB to another container (a version upgrade):
    // reconnect now rather than after a streak of failed probes.
    app = app.merge(
        Router::new()
            .route(
                "/db/reconnect",
                axum::routing::post({
                    let db = Arc::clone(&db);
                    move || {
                        let db = Arc::clone(&db);
                        async move {
                            info!("SurrealDB moved; reconnecting");
                            db.database_moved();
                            StatusCode::OK
                        }
                    }
                }),
            )
            .layer(middleware::from_fn_with_state(
                config.auth_secret.clone(),
                auth_middleware,
            )),
    );

    if standalone {
        // Backup/restore plane (same routes as the scheduler's port 9667,
        // but behind this SSP's bearer auth — spooky-cloud must send
        // `Authorization: Bearer $SPKY_AUTH_SECRET` when targeting an SSP).
        let host: Arc<dyn maintenance::MaintenanceHost> =
            Arc::new(maintenance_host::SspHost {
                publisher: publication_for_heartbeat.clone(),
                publication_gate: publication_gate.clone(),
                db: db.clone(),
                processor: processor_arc.clone(),
                status: status.clone(),
                platform: platform.clone(),
                ref_mode: config.ref_mode,
                bootstrap_page_size: config.bootstrap_page_size,
            });
        let db_config = Arc::new(maintenance::DbConfig {
            url: config.db_addr.clone(),
            namespace: config.db_ns.clone(),
            database: config.db_db.clone(),
            username: config.db_user.clone(),
            password: config.db_pass.clone(),
        });
        let backup_config = Arc::new(maintenance::BackupConfig::from_env());
        let backup_registry = Arc::new(maintenance::BackupRegistry::new());
        let restore_registry = Arc::new(maintenance::RestoreRegistry::new());
        let (backup_tx, backup_rx) = maintenance::create_backup_channel();
        let (restore_tx, restore_rx) = maintenance::create_restore_channel();
        let backup_restore_lock = Arc::new(tokio::sync::Mutex::new(()));

        tokio::spawn(maintenance::run_backup_worker(
            backup_rx,
            Arc::clone(&host),
            Arc::clone(&backup_config),
            Arc::clone(&db_config),
            Arc::clone(&backup_registry),
            Arc::clone(&backup_restore_lock),
        ));
        tokio::spawn(maintenance::run_restore_worker(
            restore_rx,
            Arc::clone(&host),
            Arc::clone(&backup_config),
            Arc::clone(&db_config),
            Arc::clone(&restore_registry),
            Arc::clone(&backup_restore_lock),
        ));

        let backup_router = maintenance::create_backup_router(maintenance::BackupState {
            host,
            config: backup_config,
            registry: backup_registry,
            tx: backup_tx,
            restore_registry,
            restore_tx,
            backup_restore_lock,
        })
        .layer(middleware::from_fn_with_state(
            config.auth_secret.clone(),
            auth_middleware,
        ));
        app = app.merge(backup_router);
        info!("Standalone maintenance plane active: /backup/*, /backends, backend health monitor");
    }

    let listener = tokio::net::TcpListener::bind(&config.listen_addr)
        .await
        .context("Failed to bind port")?;

    info!(addr = %config.listen_addr, "Listening for requests");

    let background_prebuild = Arc::new(BackgroundPrebuild::default());
    let boot = Arc::new(ClusterBoot {
        db: db.clone(),
        processor: processor_arc.clone(),
        status: status.clone(),
        metrics: metrics.clone(),
        scheduler_url: config.scheduler_url.clone(),
        ssp_id: config.ssp_id.clone(),
        listen_addr: config.listen_addr.clone(),
        advertise_addr: config.advertise_addr.clone(),
        register_max_wait_secs: config.register_max_wait_secs,
        bootstrap_page_size: config.bootstrap_page_size,
        node: Arc::clone(&node),
        row_checkpoints: row_checkpoints.clone(),
        replaces: ReplacesClaim::new(std::env::var("SPKY_SSP_REPLACES").ok()),
        rebootstrap: tokio::sync::Mutex::new(()),
        background_prebuild: Arc::clone(&background_prebuild),
        lineage: ssp_node::index_memory::Lineage::new(config.ssp_id.clone(), std::env::var("SPKY_SSP_REPLACES").ok()),
    });

    // Spawn self-bootstrap task (runs while server is already accepting /health requests)
    {
        let boot = Arc::clone(&boot);
        tokio::spawn(async move {
            // Rows from the last run go in before registering, so the
            // scheduler's freeze window covers only the hash checks. Their
            // bodies are verified alongside the bootstrap, not before it.
            if let Some(rows) = &boot.row_checkpoints {
                rows.load_into(&boot.processor).await;
                spawn_body_verification(Arc::clone(rows), Arc::clone(&boot));
            }
            boot.run().await;
        });
    }
    if let (Some(rows), Some(every)) = (&row_checkpoints, warm::RowCheckpoints::interval_from_env()) {
        rows.spawn_timer(processor_arc.clone(), status.clone(), every);
    }

    // Spawn heartbeat loop if scheduler configured
    if let Some(scheduler_url) = &config.scheduler_url {
        let ssp_id = config.ssp_id.clone();
        let scheduler_url_clone = scheduler_url.clone();
        let heartbeat_interval = config.heartbeat_interval_ms;
        let processor_clone = processor_for_scheduler.clone();
        let metrics_for_heartbeat = metrics.clone();
        // A 404 (the scheduler forgot us, e.g. it restarted) or a resync
        // directive re-runs the cluster bootstrap in-process, rows kept.
        let boot_for_heartbeat = Arc::clone(&boot);
        let status_for_heartbeat = status.clone();
        let clean_requested_for_heartbeat = Arc::clone(&clean_requested);
        let rows_for_heartbeat = row_checkpoints.clone();

        tokio::spawn(async move {
            // Bounded request: the scheduler evicts an SSP after 30 s of
            // silence, so one heartbeat that hangs on a slow scheduler must
            // not be allowed to eat the next few ticks as well.
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new());
            let heartbeat_url = format!("{}/ssp/heartbeat", scheduler_url_clone.trim_end_matches('/'));
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(heartbeat_interval));
            // A re-bootstrap below can hold this loop for minutes; resume at
            // the normal cadence afterwards rather than in a burst.
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut last_views: usize = 0;

            loop {
                interval.tick().await;

                // Don't heartbeat until the bootstrap task has finished
                // registering and verifying. Otherwise the first tick can
                // race ahead of `POST /ssp/register`, hit the scheduler as
                // an unknown SSP, get 404, and we'd exit while our own
                // registration is still in flight.
                //
                // A retired SSP keeps heartbeating: the scheduler watches it
                // until it is stopped, for the jobs it may still be running.
                if !matches!(*status_for_heartbeat.read().await, SspStatus::Ready | SspStatus::Retired) {
                    continue;
                }

                let views = heartbeat_view_count(&processor_clone, &mut last_views);

                let mut publication = publication_for_heartbeat.snapshot();
                let (generation, last_reconnect_duration_ms, reconnect_failures) = edge_connection_for_heartbeat.reconnect_metrics();
                publication.connection = Some(ssp_protocol::PublicationConnectionMetrics {
                    generation, last_reconnect_duration_ms, reconnect_failures,
                });
                let payload = ssp_protocol::SspHeartbeat {
                    ssp_id: ssp_id.clone(),
                    publication: Some(publication),
                    timestamp: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs(),
                    views,
                    cpu_usage: None,
                    // Reported as a 0..1 fraction of the cgroup ceiling, not raw
                    // bytes: the scheduler's `LeastLoad` strategy sums this with
                    // `cpu_usage` to rank SSPs, so the two have to be on the same
                    // scale. It stayed `None` here for a long time, which made
                    // that sum a constant 0.0 for every SSP and silently
                    // degraded `LeastLoad` into "always pick the first one".
                    memory_usage: crate::metrics::memory_load_fraction(),
                    version: env!("CARGO_PKG_VERSION").to_string(),
                };

                match client.post(&heartbeat_url).json(&payload).send().await {
                    // Retired: its successor serves. Being forgotten or asked
                    // to resync is no reason to register, rebootstrap or exit;
                    // the process waits to be stopped.
                    Ok(resp)
                        if matches!(resp.status(), StatusCode::NOT_FOUND | StatusCode::CONFLICT)
                            && *status_for_heartbeat.read().await == SspStatus::Retired =>
                    {
                        debug!(status = %resp.status(), "Retired: ignoring the heartbeat answer");
                    }
                    Ok(resp) if resp.status() == StatusCode::NOT_FOUND => {
                        // The scheduler has dropped us, usually because it
                        // restarted with an empty pool. Register again with
                        // the rows kept: the bootstrap verifies every table
                        // against the replica and fetches only what differs.
                        warn!("Scheduler doesn't recognize us; re-registering with the rows kept");
                        rebootstrap_in_process(&boot_for_heartbeat, &metrics_for_heartbeat, &[]).await;
                    }
                    Ok(resp) if resp.status() == StatusCode::CONFLICT => {
                        // Buffer overflow or a scheduler-driven resync: the
                        // circuit missed events. Its rows are still checked
                        // table by table against the replica on the way back
                        // up, so only a CLEAN directive throws them away.
                        let body = resp.text().await.unwrap_or_default();
                        let directive = ssp_protocol::ResyncDirective::parse(&body);
                        if directive.clean {
                            // Drop the snapshot BEFORE exiting, and tell the
                            // shutdown path not to write a fresh one: the
                            // point of a clean restart is a cold rebuild, and
                            // a checkpoint on the way out would undo it.
                            clean_requested_for_heartbeat.store(true, Ordering::SeqCst);
                            // A standby leaves the shared row checkpoints to
                            // the SSP it replaces, which still serves from them.
                            let rows = rows_for_heartbeat.as_deref().filter(|_| !boot_for_heartbeat.node.is_standby());
                            wipe_local_state(rows).await;
                            error!(reason = %directive.reason, "Scheduler requested a clean re-bootstrap, exiting");
                            std::process::exit(4);
                        }
                        warn!(reason = %directive.reason, "Scheduler requested a resync; re-bootstrapping with the rows kept");
                        rebootstrap_in_process(&boot_for_heartbeat, &metrics_for_heartbeat, &[]).await;
                    }
                    Ok(resp) if !resp.status().is_success() => {
                        warn!("Heartbeat failed: HTTP {}", resp.status());
                    }
                    Ok(_) => {
                        debug!("Heartbeat sent successfully");
                    }
                    Err(e) => {
                        warn!("Failed to send heartbeat: {}", e);
                    }
                }
            }
        });
    } else {
        info!("No SPKY_SCHEDULER_URL configured, running in standalone mode");
    }

    // TTL cleanup: timer-driven (TimerKind::TtlCleanup), re-armed by the
    // dispatcher every ttl_cleanup_interval_secs.
    platform
        .scheduler
        .schedule(
            ssp_node::TimerKind::TtlCleanup,
            ssp_node::now_epoch_ms() + config.ttl_cleanup_interval_secs * 1000,
        )
        .await;
    info!(interval_secs = config.ttl_cleanup_interval_secs, "TTL cleanup timer armed");

    // Schema poll: added, changed and removed tables are applied in place
    // (TimerKind::SchemaPoll, re-armed by the dispatcher). 0 turns it off.
    if config.schema_poll_secs > 0 {
        platform
            .scheduler
            .schedule(
                ssp_node::TimerKind::SchemaPoll,
                ssp_node::now_epoch_ms() + config.schema_poll_secs * 1000,
            )
            .await;
        info!(interval_secs = config.schema_poll_secs, "Schema poll timer armed");
    }

    // `@crdt` fold: due folds are started every tick, the sweep rebuilds the
    // tracker (nothing was observed before this process started) and drops
    // orphaned log and stale presence rows. Both re-armed by the dispatcher.
    platform
        .scheduler
        .schedule(
            ssp_node::TimerKind::CrdtFoldTick,
            ssp_node::now_epoch_ms() + config.crdt.tick_ms,
        )
        .await;
    platform
        .scheduler
        .schedule(ssp_node::TimerKind::CrdtSweep, ssp_node::now_epoch_ms() + 10_000)
        .await;
    info!(tick_ms = config.crdt.tick_ms, "CRDT fold timers armed");

    // Per-view metrics: noted in memory on ingest, flushed to `_00_query` here
    // (TimerKind::ViewMetricsFlush), re-armed by the dispatcher.
    platform
        .scheduler
        .schedule(
            ssp_node::TimerKind::ViewMetricsFlush,
            ssp_node::now_epoch_ms() + config.view_metrics_flush_ms,
        )
        .await;
    info!(interval_ms = config.view_metrics_flush_ms, "View metrics flush timer armed");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(
            meter_provider,
            Arc::clone(&clean_requested),
            row_checkpoints.map(|rows| (rows, processor_arc.clone(), status.clone())),
            (index_recorder, Arc::clone(&node), background_prebuild),
        ))
        .await
        .context("Server error")?;

    opentelemetry::global::shutdown_tracer_provider();

    Ok(())
}

/// Delete the on-disk circuit state so the next boot is a cold rebuild.
///
/// The row checkpoints and the arena (a sparse-file cache of row bytes that
/// bootstrap repopulates) are caches of SurrealDB, never the source of truth,
/// which is what makes deleting them a safe thing to do from a heartbeat
/// task. A `snapshot.json` an older build left in the snapshot dir goes too.
async fn wipe_local_state(rows: Option<&warm::RowCheckpoints>) {
    wipe_local_state_in(
        std::env::var_os("SPKY_SSP_SNAPSHOT_DIR").map(std::path::PathBuf::from),
        std::env::var_os("SPKY_SSP_ARENA_DIR").map(std::path::PathBuf::from),
        rows,
    );
}

fn wipe_local_state_in(
    snapshot_dir: Option<std::path::PathBuf>,
    arena_dir: Option<std::path::PathBuf>,
    rows: Option<&warm::RowCheckpoints>,
) {
    if let Some(rows) = rows {
        rows.clear();
    }
    if let Some(dir) = snapshot_dir {
        match std::fs::remove_file(dir.join("snapshot.json")) {
            Ok(()) => info!(dir = %dir.display(), "Removed the circuit snapshot an older build left"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => warn!(error = %e, "Could not remove the old circuit snapshot"),
        }
    }
    if let Some(dir) = arena_dir {
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => info!(dir = %dir.display(), "Arena cleared for clean restart"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => warn!(error = %e, "Could not clear arena dir"),
        }
    }
}

/// What the shutdown path needs to write a final row checkpoint.
type ShutdownRows = (Arc<warm::RowCheckpoints>, Arc<RwLock<Circuit>>, Arc<RwLock<SspStatus>>);

async fn shutdown_signal(
    meter_provider: opentelemetry_sdk::metrics::SdkMeterProvider,
    clean_requested: Arc<AtomicBool>,
    rows: Option<ShutdownRows>,
    indexes: (Arc<ssp_node::index_memory::IndexRecorder>, Arc<ssp_node::SspNode>, Arc<BackgroundPrebuild>),
) {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    info!("Signal received, starting graceful shutdown");

    // Whether this SSP serves, read before the checkpoint below marks it
    // `Stopping`: only a serving SSP records its indexes.
    let (recorder, node, background_prebuild) = indexes;
    let serving = !node.is_standby() && *node.status.read().await == SspStatus::Ready;
    let record = serving.then(|| (recorder, Arc::clone(&node.platform.db), Arc::clone(&node.processor)));
    shutdown_writes(clean_requested.load(Ordering::SeqCst), rows, record, &background_prebuild).await;

    if let Err(e) = meter_provider.shutdown() {
        error!(error = %e, "Failed to shutdown meter provider");
    }
}

/// What a graceful shutdown writes, all at once so none waits for another:
/// the row checkpoint (cluster rows, so the next boot is warm), the record
/// of the indexes this SSP holds (`record`, when it serves) and the stop of a
/// background index prebuild. The record is capped at
/// [`SHUTDOWN_INDEX_RECORD`]: a stalled database must not hold the
/// checkpoint, or eat the stop grace it needs.
async fn shutdown_writes(
    clean_requested: bool,
    rows: Option<ShutdownRows>,
    record: Option<(Arc<ssp_node::index_memory::IndexRecorder>, Arc<dyn ssp_node::ports::Db>, Arc<RwLock<Circuit>>)>,
    background_prebuild: &BackgroundPrebuild,
) {
    // Only a verified circuit is worth keeping, and ingest stops first (503,
    // which the scheduler buffers and redelivers to whoever comes next) so
    // the write does not race it for the lock. Skipped outright after a
    // clean-restart directive, which just deleted the files. `Stopping`
    // also stops a background prebuild between two steps.
    let checkpoint = async {
        if clean_requested {
            info!("Skipping shutdown checkpoint: clean restart requested");
        } else if let Some((rows, processor, status)) = rows {
            let was = {
                let mut status = status.write().await;
                std::mem::replace(&mut *status, SspStatus::Stopping)
            };
            match was {
                // `write` itself refuses for a standby (the gate).
                SspStatus::Ready => rows.write(&processor, "shutdown").await,
                SspStatus::Retired => info!("Skipping row checkpoint: retired, the successor owns the checkpoint dir"),
                _ => info!("Skipping row checkpoint: the circuit was not Ready"),
            }
        }
    };
    let index_record = async {
        let Some((recorder, db, processor)) = record else { return };
        match tokio::time::timeout(SHUTDOWN_INDEX_RECORD, recorder.record(db.as_ref(), &processor, true)).await {
            Ok(Ok(_)) => info!("Recorded which indexes this SSP holds for its successor"),
            Ok(Err(e)) => warn!(error = %e, "Could not record which indexes this SSP holds"),
            Err(_) => warn!("Recording which indexes this SSP holds timed out"),
        }
    };
    tokio::join!(checkpoint, index_record, background_prebuild.stop());
}

/// See [`shutdown_writes`].
const SHUTDOWN_INDEX_RECORD: std::time::Duration = std::time::Duration::from_secs(2);

// --- Cluster bootstrap ---

/// Everything the cluster bootstrap needs, kept together so the heartbeat can
/// run it again in-process when the scheduler forgets this SSP or asks it to
/// resync.
struct ClusterBoot {
    db: SharedDb,
    processor: Arc<RwLock<Circuit>>,
    status: Arc<RwLock<SspStatus>>,
    metrics: Arc<Metrics>,
    scheduler_url: Option<String>,
    ssp_id: String,
    listen_addr: String,
    advertise_addr: Option<String>,
    register_max_wait_secs: u64,
    bootstrap_page_size: usize,
    node: Arc<ssp_node::SspNode>,
    row_checkpoints: Option<Arc<warm::RowCheckpoints>>,
    /// Blue/green: the live SSP this one is meant to replace.
    replaces: ReplacesClaim,
    /// Serializes in-process re-bootstraps (see `rebootstrap_in_process`).
    rebootstrap: tokio::sync::Mutex<()>,
    /// The index prebuild of an SSP that serves while it runs.
    background_prebuild: Arc<BackgroundPrebuild>,
    /// Whose index records are this SSP's own line (its id, the SSP it
    /// replaces, its `ssp-N` slot).
    lineage: ssp_node::index_memory::Lineage,
}

/// What an SSP claims to replace when it registers (`SPKY_SSP_REPLACES`):
/// sent with every registration until the process serves. One that registered
/// as a normal SSP, or was promoted out of standby since, owns its views and
/// must never be taken in as a standby again when a scheduler restart or a
/// resync makes it register once more.
struct ReplacesClaim {
    replaces: std::sync::Mutex<Option<String>>,
    /// Whether the last registration answered `standby: true`.
    registered_standby: AtomicBool,
}

impl ReplacesClaim {
    fn new(replaces: Option<String>) -> Self {
        Self {
            replaces: std::sync::Mutex::new(replaces.filter(|s| !s.is_empty())),
            registered_standby: AtomicBool::new(false),
        }
    }

    /// The claim for the next registration, `standby_now` being whether the
    /// node is still a standby (false after a promotion).
    fn next(&self, standby_now: bool) -> Option<String> {
        let mut replaces = self.replaces.lock().unwrap();
        if self.registered_standby.load(Ordering::SeqCst) && !standby_now {
            *replaces = None;
        }
        replaces.clone()
    }

    fn on_registered(&self, standby: bool) {
        self.registered_standby.store(standby, Ordering::SeqCst);
        if !standby {
            *self.replaces.lock().unwrap() = None;
        }
    }
}

impl ClusterBoot {
    fn replaces(&self) -> Option<String> {
        self.replaces.next(self.node.is_standby())
    }

    /// Apply a registration's answer: enter standby, or serve normally.
    fn on_registered(&self, registration: &ssp_protocol::SspRegistrationResponse) {
        if registration.standby {
            info!(
                replaces = ?self.replaces.replaces.lock().unwrap(),
                "Registered as a standby: following ingest, writing nothing until promoted"
            );
        }
        self.node.set_standby(registration.standby);
        self.replaces.on_registered(registration.standby);
    }

    /// Register with the scheduler, bring the circuit's rows in line with its
    /// replica (kept, repaired or paged table by table, see [`warm`]),
    /// rebuild the views, verify, and go Ready. Leaves the status `Failed`
    /// when it gives up.
    async fn run(&self) {
        let ClusterBoot {
            db,
            processor,
            status,
            metrics,
            scheduler_url,
            ssp_id,
            listen_addr,
            advertise_addr,
            node,
            row_checkpoints,
            ..
        } = self;
        let register_max_wait_secs = self.register_max_wait_secs;
        let bootstrap_page_size = self.bootstrap_page_size;

        // Choose bootstrap source based on mode. The metadata source
        // (INFO FOR DB → permissions) is always upstream SurrealDB
        // regardless of mode, because the scheduler's replica is
        // records-only and won't carry DEFINE TABLE strings.
        let metadata_source = BootstrapSource::Direct(db.clone());
        // Only cluster mode has a scheduler to report progress to; in
        // standalone there is nobody listening and this stays `None`.
        let mut reporter: Option<BootstrapReporter> = None;
        let (data_source, mut expected_hashes) = if let Some(scheduler_url) = scheduler_url {
            // Cluster mode: register with scheduler, then bootstrap from proxy
            let client = reqwest::Client::new();
            let scheduler_base = scheduler_url.trim_end_matches('/');
            reporter = Some(BootstrapReporter::new(
                client.clone(),
                scheduler_base,
                ssp_id.clone(),
            ));

            info!("Registering SSP {} with scheduler at {}", ssp_id, scheduler_base);

            let registration = register_with_retry(
                &client,
                scheduler_url,
                ssp_id,
                listen_addr,
                advertise_addr.as_deref(),
                self.replaces().as_deref(),
                register_max_wait_secs,
                status,
            )
            .await;
            self.on_registered(&registration);

            let proxy_url = format!("{}/proxy", scheduler_base);
            info!("Bootstrapping from scheduler proxy at {}", proxy_url);
            (
                BootstrapSource::Proxy { client, proxy_url },
                registration.table_hashes,
            )
        } else {
            // Standalone mode: bootstrap directly from DB. No expected
            // hashes — verification only applies in cluster mode.
            info!("Standalone mode: bootstrapping from SurrealDB");
            (BootstrapSource::Direct(db.clone()), BTreeMap::new())
        };

        // Retry bootstrap up to 10 times with backoff (tables may not exist yet
        // if migrations haven't run). `integrity_attempt` is counted
        // separately: a transient bootstrap error must not consume the
        // integrity gate's one retry (it used to, sending an SSP straight
        // to exit(2) on its first-ever hash mismatch).
        let mut attempt = 0;
        let mut integrity_attempt = 0;
        loop {
            attempt += 1;
            match self_bootstrap_with_metadata(
                &metadata_source,
                &data_source,
                processor,
                bootstrap_page_size,
                &expected_hashes,
                reporter.as_ref(),
            )
            .await
            {
                Ok(bootstrap_warnings_now) => {
                    *node.bootstrap_warnings.write().await = bootstrap_warnings_now;
                    // The catch-up accumulators are already seeded: every
                    // path that put rows in the circuit (checkpoint load,
                    // repair, `Circuit::load`) folds each row as it goes, and
                    // the bootstrap proves it in debug builds.
                    // Integrity check: only when the scheduler handed us
                    // expected hashes (cluster mode). Mismatch ⇒ wipe
                    // the circuit and retry once. Second failure exits
                    // the process; supervisor restarts → fresh
                    // registration with the current frozen snapshot.
                    if !expected_hashes.is_empty() {
                        // The XOR set-hash the reseed above just settled:
                        // the same family the scheduler now maintains per
                        // event, and O(tables) to read instead of a full
                        // sorted digest over every row.
                        let actual = {
                            let guard = processor.read().await;
                            guard.compute_catchup_hashes()
                        };
                        let mut diffs = ssp_protocol::snapshot_hash::diff_table_hashes(
                            &expected_hashes,
                            &actual,
                        );
                        // Synced `_00_*` meta tables (feature flags, app
                        // releases) are low-stakes announcement data — a
                        // hash mismatch there must degrade to a warning,
                        // never crash-loop the SSP and take sync down for
                        // every real table (observed live when
                        // _00_app_release first joined the snapshot).
                        diffs.retain(|d| {
                            let meta = ssp_protocol::SYNCED_META_TABLES
                                .contains(&d.table.as_str());
                            if meta {
                                warn!(
                                    table = %d.table,
                                    expected = %d.a,
                                    actual = %d.b,
                                    "Ignoring integrity mismatch on synced meta table"
                                );
                            }
                            !meta
                        });
                        if !diffs.is_empty() {
                            integrity_attempt += 1;
                            for d in &diffs {
                                error!(
                                    table = %d.table,
                                    expected = %d.a,
                                    actual = %d.b,
                                    "Bootstrap integrity mismatch"
                                );
                            }

                            // Ask the scheduler for a second opinion FIRST.
                            // Our rows came from its replica over /proxy,
                            // so a disagreement is usually its cached hash
                            // map having drifted from its own content, not
                            // a bad circuit. It rehashes the disputed
                            // tables from content and tells us what it
                            // really holds. (Blindly re-registering, the
                            // old first move, just refetched the same
                            // cache — a stale entry then crash-looped the
                            // SSP forever.)
                            let verdict = match scheduler_url.as_deref() {
                                Some(sched_url) => {
                                    verify_bootstrap_with_scheduler(sched_url, ssp_id, &actual).await
                                }
                                None => None,
                            };

                            if let Some(v) = verdict {
                                if v.diverging.is_empty() {
                                    info!(
                                        tables = diffs.len(),
                                        "Scheduler rehashed from replica content and agrees — its hash cache was stale, continuing"
                                    );
                                    expected_hashes = v.table_hashes;
                                } else if v.admit {
                                    error!(
                                        diverging = ?v.diverging,
                                        "Scheduler admitted us despite a persistent divergence — going Ready to restore sync"
                                    );
                                    expected_hashes = v.table_hashes;
                                } else {
                                    // Genuine divergence against freshly
                                    // hashed content. Wipe and retry once;
                                    // a re-clone on the scheduler side also
                                    // invalidates what we loaded.
                                    if integrity_attempt >= 2 || v.recloned {
                                        error!(
                                            attempts = integrity_attempt,
                                            diverging = ?v.diverging,
                                            recloned = v.recloned,
                                            "Integrity mismatch persisted against replica content — exiting for restart"
                                        );
                                        *status.write().await = SspStatus::Failed;
                                        std::process::exit(2);
                                    }
                                    warn!(
                                        attempt = integrity_attempt,
                                        diverging = ?v.diverging,
                                        "Integrity mismatch confirmed against content — reloading the circuit and retrying"
                                    );
                                    {
                                        let mut guard = processor.write().await;
                                        // Carry the merge policy across the wipe; `Circuit::new`
                                        // is a fresh object and holds no configuration.
                                        let merge_views = guard.merge_views();
                                        *guard = Circuit::new();
                                        guard.set_merge_views(merge_views);
                                        guard.set_monotonic_row_versions(true);
                                    }
                                    expected_hashes = v.table_hashes;
                                    continue;
                                }
                            } else {
                                // No verdict (standalone, or an older
                                // scheduler without the endpoint): fall
                                // back to the previous behaviour — wipe,
                                // re-register for fresh hashes, retry once.
                                if integrity_attempt >= 2 {
                                    error!(
                                        attempts = integrity_attempt,
                                        diffs = diffs.len(),
                                        "Integrity mismatch persisted after retry — exiting for restart"
                                    );
                                    *status.write().await = SspStatus::Failed;
                                    std::process::exit(2);
                                }
                                warn!(
                                    attempt = integrity_attempt,
                                    diffs = diffs.len(),
                                    "Integrity mismatch — re-registering to refetch scheduler hashes before retry"
                                );
                                {
                                    let mut guard = processor.write().await;
                                    // Carry the merge policy across the wipe; `Circuit::new`
                                    // is a fresh object and holds no configuration.
                                    let merge_views = guard.merge_views();
                                    *guard = Circuit::new();
                                    guard.set_merge_views(merge_views);
                                    guard.set_monotonic_row_versions(true);
                                }
                                if let Some(sched_url) = scheduler_url.as_deref() {
                                    let client = reqwest::Client::new();
                                    let registration = register_with_retry(
                                        &client,
                                        sched_url,
                                        ssp_id,
                                        listen_addr,
                                        advertise_addr.as_deref(),
                                        self.replaces().as_deref(),
                                        register_max_wait_secs,
                                        status,
                                    )
                                    .await;
                                    self.on_registered(&registration);
                                    expected_hashes = registration.table_hashes;
                                }
                                continue;
                            }
                        }
                    }

                    let guard = processor.read().await;
                    metrics.view_count.add(guard.view_count() as i64, &[]);
                    info!(
                        tables = guard.table_names().len(),
                        views = guard.view_count(),
                        verified = !expected_hashes.is_empty(),
                        "Bootstrap complete"
                    );
                    drop(guard);
                    // A standby republishes nothing here (the call only
                    // refreshes the allowlist): its predecessor's edges stand
                    // until `POST /handover/promote` compares digests.
                    let standby = node.is_standby();
                    let republish_started = std::time::Instant::now();
                    if let Err(e) = node.republish_restored_views().await {
                        error!(error = %e, "Bootstrap membership repair failed");
                        *status.write().await = SspStatus::Failed;
                        break;
                    }
                    let republish_ms = republish_started.elapsed().as_millis() as u64;
                    // The allowlist is loaded above. Prebuild its startup
                    // indexes and remembered indexes before a standby goes
                    // Ready. A serving SSP does this in the background.
                    if standby {
                        prebuild_held_indexes(
                            node.platform.db.as_ref(),
                            processor,
                            row_checkpoints.as_deref(),
                            &self.lineage,
                            &node.query_allowlist,
                            &node.index_demand,
                        ).await;
                    }
                    *status.write().await = SspStatus::Ready;
                    info!(
                        standby,
                        republish_ms,
                        "SSP ready"
                    );
                    if !standby {
                        self.background_prebuild.start(
                            Arc::clone(&node.platform.db),
                            Arc::clone(processor),
                            Arc::clone(status),
                            row_checkpoints.clone(),
                            self.lineage.clone(),
                            Arc::clone(&node.query_allowlist),
                            Arc::clone(&node.index_demand),
                        );
                    }
                    if standby {
                        info!("Standby ready: following ingest, publishing nothing until promoted");
                    } else if let Some(rows) = row_checkpoints {
                        // A promotion schedules this write for a standby.
                        rows.spawn_post_bootstrap_write(Arc::clone(processor), Arc::clone(status), "bootstrap");
                    }
                    break;
                }
                Err(e) => {
                    if attempt >= 10 {
                        error!(error = %e, attempts = attempt, "Bootstrap failed after retries");
                        *status.write().await = SspStatus::Failed;
                        break;
                    }
                    warn!(error = %e, attempt = attempt, "Bootstrap failed, retrying in 5s...");
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                }
            }
        }
    }
}

/// How long a starting SSP waits for the index records before it falls back
/// to the local file (see [`held_index_plan`]).
const INDEX_RECORD_READ: std::time::Duration = std::time::Duration::from_secs(5);

/// What a starting SSP rebuilds of the indexes the SSPs before it held, and
/// where that came from.
struct HeldIndexPlan {
    selection: ssp_node::index_memory::Selection,
    /// No new build starts past it.
    time: std::time::Duration,
    /// `database` (the records in `_00_sync_evidence`), `local` (the warm
    /// restart's `indexes.json`) or `none` (only preferred indexes).
    source: &'static str,
    records: usize,
    /// Indexes given first claim: marked allowlist queries and what demand
    /// wants now.
    preferred: usize,
}

/// Every SSP's index record, within [`INDEX_RECORD_READ`]; none when the
/// read fails or times out.
async fn read_index_records(db: &dyn ssp_node::ports::Db) -> Vec<ssp_node::index_memory::SspIndexRecord> {
    match tokio::time::timeout(INDEX_RECORD_READ, ssp_node::index_memory::read_records(db)).await {
        Ok(Ok(records)) => records,
        Ok(Err(e)) => {
            warn!(error = %e, "Could not read which indexes the SSPs before this one held");
            Vec::new()
        }
        Err(_) => {
            warn!(
                timeout_secs = INDEX_RECORD_READ.as_secs(),
                "Reading which indexes the SSPs before this one held timed out"
            );
            Vec::new()
        }
    }
}

/// Read what to rebuild: marked allowlist queries and the indexes demand
/// wants now first ([`ssp_node::index_demand`]), then each SSP's record in
/// `_00_sync_evidence` (see [`ssp_node::index_memory`]). The records also
/// hand this process the demand its predecessor learned. With no record to
/// go by and nothing preferred, the local checkpoint's unbudgeted fallback.
async fn held_index_plan(
    db: &dyn ssp_node::ports::Db,
    processor: &RwLock<Circuit>,
    rows: Option<&warm::RowCheckpoints>,
    own: &ssp_node::index_memory::Lineage,
    allowlist: &QueryAllowlist,
    demand: &ssp_node::index_demand::IndexDemand,
) -> Option<HeldIndexPlan> {
    use ssp_node::index_memory;
    let grace = processor.read().await.index_idle_release();
    let limits = index_memory::PrebuildLimits::from_env(grace);
    // Bounded: a standby reads this before it reports Ready.
    let records = read_index_records(db).await;
    demand.inherit(&records, own);
    let mut records = if limits.time.is_zero() { Vec::new() } else { records };
    let now = ssp_node::now_epoch_ms();
    let mut preferred = Vec::new();
    if !limits.time.is_zero() {
        preferred = allowlist.prewarm_indexes(processor).await;
        let circuit = processor.read().await;
        preferred.extend(
            demand.warm_at(now).iter().filter_map(|warm| circuit.estimate_index_build(&warm.table, &warm.name)),
        );
    }
    if !preferred.is_empty() {
        let unique: std::collections::BTreeSet<_> = preferred.iter().map(|i| (i.table.clone(), i.name.clone())).collect();
        let record_count = records.len();
        let source = if records.is_empty() {
            let local = rows.map(|rows| rows.read_built_indexes()).unwrap_or_default();
            let circuit = processor.read().await;
            let indexes: Vec<_> = local.iter().flat_map(|(table, names)| {
                names.iter().filter_map(|name| circuit.estimate_index_build(table, name))
            }).collect();
            if indexes.is_empty() {
                "none"
            } else {
                records.push(index_memory::SspIndexRecord {
                    format: index_memory::RECORD_FORMAT,
                    ssp_id: String::new(),
                    at_ms: now,
                    indexes,
                    demand: None,
                });
                "local"
            }
        } else {
            "database"
        };
        return Some(HeldIndexPlan {
            selection: index_memory::select_preferring(&records, now, &limits, own, preferred),
            time: limits.time,
            source,
            records: record_count,
            preferred: unique.len(),
        });
    }
    if !records.is_empty() {
        return Some(HeldIndexPlan {
            selection: index_memory::select(&records, now, &limits, own),
            time: limits.time,
            source: "database",
            records: records.len(),
            preferred: 0,
        });
    }
    let wanted = rows?.read_built_indexes();
    if wanted.is_empty() {
        return None;
    }
    let selection = index_memory::local_selection(&*processor.read().await, &wanted);
    Some(HeldIndexPlan { selection, time: std::time::Duration::MAX, source: "local", records: 0, preferred: 0 })
}

fn log_index_prebuild(plan: &HeldIndexPlan, budget_mb: u64, report: &ssp_node::index_memory::PrebuildReport, mode: &'static str) {
    info!(
        mode,
        source = plan.source,
        records = plan.records,
        preferred = plan.preferred,
        built = report.built.len(),
        already_built = report.already_built,
        skipped = report.skipped.len(),
        rows_indexed = report.stats.rows_indexed,
        ms = report.elapsed.as_millis() as u64,
        budget_mb,
        built_indexes = %report.built_summary(),
        "Prebuilt SSP indexes"
    );
    if !report.skipped.is_empty() {
        info!(mode, skipped = %report.skipped_summary(), "Left indexes to build on first use");
    }
}

/// A blue/green standby rebuilds the indexes the SSPs before it held before
/// it reports Ready, one pass and one circuit read lock per index, while its
/// predecessor still serves. Never fails the bootstrap: whatever is not built
/// here is built by the first registration that needs it.
async fn prebuild_held_indexes(
    db: &dyn ssp_node::ports::Db,
    processor: &RwLock<Circuit>,
    rows: Option<&warm::RowCheckpoints>,
    own: &ssp_node::index_memory::Lineage,
    allowlist: &QueryAllowlist,
    demand: &ssp_node::index_demand::IndexDemand,
) {
    let Some(mut plan) = held_index_plan(db, processor, rows, own, allowlist, demand).await else { return };
    let selection = std::mem::take(&mut plan.selection);
    let budget_mb = selection.byte_budget / (1024 * 1024);
    let report = ssp_node::index_memory::prebuild(processor, selection, plan.time).await;
    log_index_prebuild(&plan, budget_mb, &report, "before_ready");
}

/// Any SSP that is not a blue/green standby (a restart without a successor
/// handover, standalone mode) goes Ready first and rebuilds the indexes the
/// SSPs before it held here, in the background, so no restart waits for it:
/// the database read included, and each index a short step at a time
/// ([`ssp_node::index_memory::prebuild_in_background`]), so ingest and
/// registrations keep flowing. A registration that needs an index this is
/// building finishes the same part-built index instead of starting another.
/// One at a time (a re-bootstrap's replaces the last one); stops when the
/// SSP stops serving or on shutdown ([`Self::stop`]).
struct BackgroundPrebuild {
    /// How long one step holds the circuit.
    step: std::time::Duration,
    current: std::sync::Mutex<Option<RunningPrebuild>>,
}

impl Default for BackgroundPrebuild {
    fn default() -> Self {
        Self { step: ssp_node::index_memory::BACKGROUND_STEP, current: Default::default() }
    }
}

struct RunningPrebuild {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl BackgroundPrebuild {
    fn start(
        &self,
        db: Arc<dyn ssp_node::ports::Db>,
        processor: Arc<RwLock<Circuit>>,
        status: Arc<RwLock<SspStatus>>,
        rows: Option<Arc<warm::RowCheckpoints>>,
        own: ssp_node::index_memory::Lineage,
        allowlist: Arc<QueryAllowlist>,
        demand: Arc<ssp_node::index_demand::IndexDemand>,
    ) {
        let stop = Arc::new(AtomicBool::new(false));
        let step = self.step;
        let task = tokio::spawn({
            let stop = Arc::clone(&stop);
            async move {
                // A contended status lock reads as "still serving".
                let should_stop = || {
                    stop.load(Ordering::SeqCst) || status.try_read().is_ok_and(|s| *s != SspStatus::Ready)
                };
                let Some(mut plan) = held_index_plan(db.as_ref(), &processor, rows.as_deref(), &own, &allowlist, &demand).await else { return };
                let selection = std::mem::take(&mut plan.selection);
                let budget_mb = selection.byte_budget / (1024 * 1024);
                let report = ssp_node::index_memory::prebuild_in_background(
                    &processor,
                    selection,
                    plan.time,
                    step,
                    should_stop,
                )
                .await;
                log_index_prebuild(&plan, budget_mb, &report, "background");
            }
        });
        let previous = self
            .current
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .replace(RunningPrebuild { stop, task });
        if let Some(previous) = previous {
            previous.stop.store(true, Ordering::SeqCst);
        }
    }

    /// Stop the running prebuild and wait for it to let go of the circuit.
    /// A step is short; only the database read can hang, and that is
    /// abandoned after two seconds.
    async fn stop(&self) {
        let running = self.current.lock().unwrap_or_else(|p| p.into_inner()).take();
        let Some(RunningPrebuild { stop, mut task }) = running else { return };
        stop.store(true, Ordering::SeqCst);
        if tokio::time::timeout(std::time::Duration::from_secs(2), &mut task).await.is_err() {
            task.abort();
        }
    }
}

/// The serving SSP's index loop, every
/// [`ssp_node::index_memory::RECORD_EVERY`]:
/// - counts the time it serves toward the demand profile
///   ([`ssp_node::index_demand::IndexDemand::tick`]);
/// - keeps its record of the indexes it holds (and that profile) current
///   (see [`ssp_node::index_memory`]), a write when it changed;
/// - pins the indexes demand wants now and builds the missing ones a short
///   step at a time ([`ssp_node::index_demand::keep_warm`]), within
///   `SPKY_SSP_INDEX_WARM_MAX_MB`.
///
/// A standby or a retired SSP does none of it. One that never read the
/// records (standalone mode has no bootstrap prebuild) inherits the demand
/// its predecessor learned here, once.
fn spawn_index_recorder(node: Arc<ssp_node::SspNode>, recorder: Arc<ssp_node::index_memory::IndexRecorder>, own: ssp_node::index_memory::Lineage) {
    tokio::spawn(async move {
        let max_bytes = ssp_node::index_demand::warm_max_bytes_from_env();
        let mut every = tokio::time::interval(ssp_node::index_memory::RECORD_EVERY);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            let serving = !node.is_standby() && *node.status.read().await == SspStatus::Ready;
            node.index_demand.tick(ssp_node::now_epoch_ms(), serving);
            if !serving {
                continue;
            }
            if !node.index_demand.has_inherited() {
                node.index_demand.inherit(&read_index_records(node.platform.db.as_ref()).await, &own);
            }
            if let Err(e) = recorder.record(node.platform.db.as_ref(), &node.processor, false).await {
                warn!(error = %e, "Could not record which indexes this SSP holds");
            }
            // A contended status lock reads as "still serving".
            let should_stop = || node.status.try_read().is_ok_and(|s| *s != SspStatus::Ready);
            let pass = ssp_node::index_demand::keep_warm(
                &node.processor,
                &node.index_demand,
                ssp_node::now_epoch_ms(),
                max_bytes,
                ssp_node::index_memory::BACKGROUND_STEP,
                should_stop,
            )
            .await;
            log_warm_pass(&pass, max_bytes);
        }
    });
}

fn log_warm_pass(pass: &ssp_node::index_demand::WarmPass, max_bytes: u64) {
    if pass.changed {
        info!(
            warm = %pass.plan.pinned_summary(),
            over_budget = %pass.plan.over_budget.join(", "),
            budget_mb = max_bytes / (1024 * 1024),
            "Keeping indexes warm"
        );
    }
    let report = &pass.report;
    if !report.built.is_empty() {
        info!(
            built_indexes = %report.built_summary(),
            rows_indexed = report.stats.rows_indexed,
            ms = report.elapsed.as_millis() as u64,
            "Built indexes ahead of demand"
        );
    }
    if !report.skipped.is_empty() {
        info!(skipped = %report.skipped_summary(), "Left warm indexes to build on first use");
    }
}

/// Re-run the cluster bootstrap without leaving the process: views and graphs
/// go, rows stay except for `drop_tables`, which are paged again, and
/// [`ClusterBoot::run`] registers again and verifies them table by table.
/// Falls back to an exit (and a restart from the row checkpoint) only when
/// that bootstrap gives up. One at a time: the heartbeat and the checkpoint
/// verification can both ask for one.
async fn rebootstrap_in_process(boot: &ClusterBoot, metrics: &Metrics, drop_tables: &[String]) {
    let _one_at_a_time = boot.rebootstrap.lock().await;
    let views = boot.processor.read().await.view_count() as i64;
    metrics.view_count.add(-views, &[]);
    boot.node.reset_views_keep_rows().await;
    if !drop_tables.is_empty() {
        let mut circuit = boot.processor.write().await;
        for table in drop_tables {
            circuit.store.collections.remove(table);
        }
    }
    boot.run().await;
    if *boot.status.read().await != SspStatus::Ready {
        error!("In-process re-bootstrap failed, exiting for a restart");
        std::process::exit(3);
    }
}

/// Verify the bodies of the checkpoints the boot mapped, alongside the
/// bootstrap rather than before it: the sequential read through each file
/// is also what warms the page cache for the view priming that follows,
/// and nothing waits for it. A table whose bodies fail is dropped and paged
/// again by an in-process re-bootstrap once this bootstrap has finished.
fn spawn_body_verification(rows: Arc<warm::RowCheckpoints>, boot: Arc<ClusterBoot>) {
    let pending = rows.take_pending();
    if pending.is_empty() {
        return;
    }
    tokio::spawn(async move {
        let failed = rows.verify_pending(pending).await;
        if failed.is_empty() {
            return;
        }
        loop {
            match *boot.status.read().await {
                SspStatus::Ready => break,
                SspStatus::Failed | SspStatus::Stopping | SspStatus::Retired => {
                    warn!(
                        tables = failed.len(),
                        "Row checkpoint bodies failed verification on an SSP that is not serving; leaving the tables"
                    );
                    return;
                }
                _ => tokio::time::sleep(std::time::Duration::from_secs(1)).await,
            }
        }
        let dropped = rows.discard_failed(&boot.processor, failed).await;
        if !dropped.is_empty() {
            warn!(tables = ?dropped, "Re-bootstrapping to page the tables whose checkpoint bodies failed verification");
            rebootstrap_in_process(&boot, &boot.metrics, &dropped).await;
        }
    });
}

// --- Self-Bootstrap ---
//
// The pure bootstrap helpers (`bootstrap_page_query`, `parse_link_target`,
// `extract_select_permission_text`) and the standalone rebuild now live in the
// portable core (`ssp_node::bootstrap`); the shell keeps only the cluster
// split-source path below.

/// The path the node routes on: the bare path, plus the query string for the
/// admin API, which reads its filters (`?status=`, `?origin=`, `?limit=`) from
/// it, as the Cloudflare shell already passes it. Every other route matches on
/// the bare path.
fn routed_path(uri: &axum::http::Uri) -> String {
    match uri.query() {
        Some(q) if !q.is_empty() && ssp_node::admin::is_admin_path(uri.path()) => {
            format!("{}?{}", uri.path(), q)
        }
        _ => uri.path().to_string(),
    }
}

#[cfg(test)]
mod background_prebuild_tests {
    use super::*;
    use ssp::circuit::index::IndexDef;
    use ssp::circuit::TableMeta;
    use ssp_node::ports::{Db, DbError};
    use std::time::{Duration, Instant};

    /// Answers the record read with `records`, or never answers.
    struct FakeDb(Option<Value>);

    #[async_trait::async_trait]
    impl Db for FakeDb {
        async fn query(&self, _: &str, _: &[(&str, Value)]) -> Result<Vec<Value>, DbError> {
            match &self.0 {
                Some(records) => Ok(vec![records.clone()]),
                None => std::future::pending().await,
            }
        }
        async fn version(&self) -> Result<String, DbError> {
            Ok("test".into())
        }
    }

    const ROWS: usize = 20_000;

    fn allowlist_off() -> Arc<QueryAllowlist> {
        Arc::new(QueryAllowlist::new(ssp::allowlist::Mode::Off))
    }

    #[tokio::test]
    async fn a_standby_prebuilds_marked_allowlist_indexes_without_history() {
        let processor = RwLock::new(Circuit::new());
        {
            let mut circuit = processor.write().await;
            circuit.set_table_meta("game", TableMeta {
                permission: "owner = $auth.id".into(),
                indexes: vec![
                    IndexDef { name: "game_owner_n".into(), fields: vec!["owner".into(), "n".into()] },
                    IndexDef { name: "game_owner_title".into(), fields: vec!["owner".into(), "title".into()] },
                ],
                ..Default::default()
            });
            circuit.load([Record::new("game", "g1", json!({ "owner": "user:a", "n": 4, "title": "one" }))]);
        }
        let allowlist = QueryAllowlist::new(ssp::allowlist::Mode::Enforce);
        let allowlist_db = FakeDb(Some(json!([{
            "app": "web", "version": "1", "entries": [
                {"name": "qNumber", "surql": "SELECT * FROM game WHERE n = $n LIMIT 10", "prewarm": true},
                {"name": "qTitle", "surql": "SELECT * FROM game WHERE title = $title LIMIT 10"}
            ]
        }])));
        allowlist.reload(&allowlist_db, &ssp::converter::LinkMap::new()).await;
        prebuild_held_indexes(
            &FakeDb(Some(json!([]))),
            &processor,
            None,
            &ssp_node::index_memory::Lineage::default(),
            &allowlist,
            &Default::default(),
        ).await;
        let circuit = processor.read().await;
        assert_eq!(circuit.built_indexes(), BTreeMap::from([("game".into(), vec!["game_owner_n".into()])]));
        assert_eq!(circuit.view_count(), 0);
    }

    fn circuit() -> Arc<RwLock<Circuit>> {
        let mut c = Circuit::new();
        c.set_table_meta("game", TableMeta {
            permission: "true".into(),
            indexes: vec![IndexDef { name: "game_n".into(), fields: vec!["n".into()] }],
            ..Default::default()
        });
        for i in 0..ROWS {
            c.load([Record::new("game", &format!("g{i:06}"), json!({ "n": i % 97 }))]);
        }
        Arc::new(RwLock::new(c))
    }

    fn records() -> FakeDb {
        FakeDb(Some(json!([{
            "format": 1, "ssp_id": "ssp-0", "at_ms": ssp_node::now_epoch_ms(),
            "indexes": [{ "table": "game", "name": "game_n", "fields": ["n"], "idle_ms": 0, "rows": ROWS, "bytes": 1000 }],
        }])))
    }

    fn rows_held(processor: &RwLock<Circuit>) -> usize {
        processor.try_read().map(|c| c.held_indexes().first().map_or(0, |i| i.rows)).unwrap_or(0)
    }

    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        let started = Instant::now();
        while !done() {
            assert!(started.elapsed() < Duration::from_secs(10), "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The SSP goes Ready, then starts the prebuild: starting it waits for
    /// neither the database nor a build, even when the database never answers.
    #[tokio::test]
    async fn starting_it_waits_for_neither_the_database_nor_a_build() {
        let processor = circuit();
        let status = Arc::new(RwLock::new(SspStatus::Ready));
        let background = BackgroundPrebuild::default();
        let started = Instant::now();
        background.start(Arc::new(FakeDb(None)), Arc::clone(&processor), Arc::clone(&status), None, ssp_node::index_memory::Lineage::new("ssp-0", None), allowlist_off(), Default::default());
        assert!(started.elapsed() < Duration::from_millis(50), "{:?}", started.elapsed());
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(rows_held(&processor), 0, "still waiting on the database");
        // Shutdown: the hung read is abandoned after its two seconds.
        let started = Instant::now();
        background.stop().await;
        assert!(started.elapsed() < Duration::from_secs(3));
        assert!(background.current.lock().unwrap().is_none());
    }

    /// Ready first, the index right after, while the circuit stays free for
    /// writes: every step lets a waiting writer in.
    #[tokio::test]
    async fn it_builds_after_ready_and_lets_writes_in_between_steps() {
        let processor = circuit();
        let status = Arc::new(RwLock::new(SspStatus::Ready));
        let background = BackgroundPrebuild::default();
        background.start(Arc::new(records()), Arc::clone(&processor), Arc::clone(&status), None, ssp_node::index_memory::Lineage::new("ssp-0", None), allowlist_off(), Default::default());
        assert_eq!(rows_held(&processor), 0, "nothing built before the caller moves on");
        let mut writes = 0;
        while rows_held(&processor) < ROWS {
            // An ingest: needs the write lock the prebuild must not hold on to.
            let write = processor.write();
            let mut circuit = tokio::time::timeout(Duration::from_secs(1), write).await.expect("a write got in");
            circuit.load([Record::new("game", &format!("w{writes}"), json!({ "n": 1 }))]);
            writes += 1;
            drop(circuit);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        background.stop().await;
        let held = processor.read().await.held_indexes();
        assert_eq!(held[0].rows, ROWS + writes, "every write reached the part-built index");
    }

    /// Shutdown (or anything that takes the SSP out of Ready) stops it
    /// between two steps; the part-built index is left for its next reader.
    #[tokio::test]
    async fn it_stops_when_the_ssp_stops_serving() {
        let processor = circuit();
        let status = Arc::new(RwLock::new(SspStatus::Ready));
        // 512-row steps: 40 of them for this table.
        let background = BackgroundPrebuild { step: Duration::ZERO, ..Default::default() };
        background.start(Arc::new(records()), Arc::clone(&processor), Arc::clone(&status), None, ssp_node::index_memory::Lineage::new("ssp-0", None), allowlist_off(), Default::default());
        // Take the circuit between two steps (the write lock queues the
        // prebuild's next read behind it) and leave Ready there. From a
        // spawned task: the test body itself is only polled every ~60 polls
        // of the queued tasks, a spawned one takes turns with the prebuild.
        let gate = tokio::spawn({
            let (processor, status) = (Arc::clone(&processor), Arc::clone(&status));
            async move {
                loop {
                    // Requeue behind the prebuild (tokio's `yield_now` defers
                    // the wake until the driver runs).
                    let mut yielded = false;
                    std::future::poll_fn(|cx| {
                        if yielded {
                            return std::task::Poll::Ready(());
                        }
                        yielded = true;
                        cx.waker().wake_by_ref();
                        std::task::Poll::Pending
                    })
                    .await;
                    let circuit = processor.write().await;
                    if circuit.held_indexes().first().is_some_and(|i| i.rows > 0) {
                        *status.write().await = SspStatus::Stopping;
                        return;
                    }
                }
            }
        });
        gate.await.unwrap();
        let task = background.current.lock().unwrap().take().unwrap().task;
        tokio::time::timeout(Duration::from_secs(1), task).await.expect("stopped on its own").unwrap();
        let held = rows_held(&processor);
        assert!(held > 0 && held < ROWS, "stopped part way: {held}");
    }

    /// Shutdown with a database that never answers: the row checkpoint is
    /// written at once, not after the index record gives up, and the record
    /// gives up after its two seconds.
    #[tokio::test]
    async fn a_stalled_database_does_not_hold_the_shutdown_checkpoint() {
        let dir = std::env::temp_dir().join(format!("ssp-shutdown-{}-{}", std::process::id(), ssp_node::now_epoch_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let rows = Arc::new(warm::RowCheckpoints::at(
            dir.clone(),
            ssp::circuit::checkpoint::BodyVerify::AtLoad,
            ssp::circuit::arena::ArenaBacking::Heap,
        ));
        let processor = circuit();
        let status = Arc::new(RwLock::new(SspStatus::Ready));
        let background = BackgroundPrebuild::default();
        background.start(Arc::new(FakeDb(None)), Arc::clone(&processor), Arc::clone(&status), None, ssp_node::index_memory::Lineage::new("ssp-0", None), allowlist_off(), Default::default());
        let recorder = Arc::new(ssp_node::index_memory::IndexRecorder::new("ssp-0"));
        let hung: Arc<dyn Db> = Arc::new(FakeDb(None));
        let started = Instant::now();
        let shutdown = shutdown_writes(
            false,
            Some((Arc::clone(&rows), Arc::clone(&processor), Arc::clone(&status))),
            Some((recorder, hung, Arc::clone(&processor))),
            &background,
        );
        tokio::pin!(shutdown);
        assert!(tokio::time::timeout(Duration::from_millis(500), &mut shutdown).await.is_err(), "the record is still waiting");
        assert!(dir.join("game.rows").exists(), "...but the checkpoint is written");
        assert_eq!(*status.read().await, SspStatus::Stopping);
        shutdown.await;
        let took = started.elapsed();
        assert!(took >= SHUTDOWN_INDEX_RECORD && took < SHUTDOWN_INDEX_RECORD + Duration::from_secs(1), "{took:?}");
        assert!(background.current.lock().unwrap().is_none(), "the background prebuild was stopped too");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A standby reads the records before it reports Ready: a database that
    /// never answers costs it the read's bound, then the local file is used.
    #[tokio::test(start_paused = true)]
    async fn a_standby_gives_up_on_a_stalled_record_read() {
        let dir = std::env::temp_dir().join(format!("ssp-stalled-read-{}-{}", std::process::id(), ssp_node::now_epoch_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("indexes.json"), r#"{"game":["game_n"]}"#).unwrap();
        let rows = warm::RowCheckpoints::at(
            dir.clone(),
            ssp::circuit::checkpoint::BodyVerify::AtLoad,
            ssp::circuit::arena::ArenaBacking::Heap,
        );
        let processor = circuit();
        let started = tokio::time::Instant::now();
        prebuild_held_indexes(&FakeDb(None), &processor, Some(&rows), &ssp_node::index_memory::Lineage::new("ssp-0", None), &allowlist_off(), &Default::default()).await;
        assert_eq!(started.elapsed(), INDEX_RECORD_READ, "waited the bound, no longer");
        assert_eq!(rows_held(&processor), ROWS, "then built from the local file");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// No record in the database: the warm restart's `indexes.json` follows
    /// the same rule, built after Ready in the background.
    #[tokio::test]
    async fn the_local_file_is_built_in_the_background_too() {
        let dir = std::env::temp_dir().join(format!("ssp-bg-prebuild-{}-{}", std::process::id(), ssp_node::now_epoch_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("indexes.json"), r#"{"game":["game_n","gone"]}"#).unwrap();
        let rows = Arc::new(warm::RowCheckpoints::at(
            dir.clone(),
            ssp::circuit::checkpoint::BodyVerify::AtLoad,
            ssp::circuit::arena::ArenaBacking::Heap,
        ));
        let processor = circuit();
        let status = Arc::new(RwLock::new(SspStatus::Ready));
        let background = BackgroundPrebuild::default();
        background.start(Arc::new(FakeDb(Some(json!([])))), Arc::clone(&processor), status, Some(rows), ssp_node::index_memory::Lineage::new("ssp-0", None), allowlist_off(), Default::default());
        assert_eq!(rows_held(&processor), 0);
        until("the local index", || rows_held(&processor) == ROWS).await;
        background.stop().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod shell_policy_tests {
    #[test]
    fn only_the_admin_api_keeps_its_query_string() {
        let routed = |s: &str| super::routed_path(&s.parse().unwrap());
        assert_eq!(routed("/admin/api/jobs?origin=durable&limit=5"), "/admin/api/jobs?origin=durable&limit=5");
        assert_eq!(routed("/admin/api/durable/instances"), "/admin/api/durable/instances");
        assert_eq!(routed("/info?verbose=1"), "/info");
        assert_eq!(routed("/ingest"), "/ingest");
    }

    use super::heartbeat_view_count;
    use ssp::circuit::Circuit;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    /// A clean restart removes the row checkpoints, the arena and the
    /// circuit snapshot an older build may have left; nothing else, and
    /// nothing twice.
    #[test]
    fn wipe_local_state_removes_a_leftover_snapshot_json() {
        let dir = std::env::temp_dir().join(format!("ssp-wipe-{}-{}", std::process::id(), uuid::Uuid::new_v4().simple()));
        let arena = dir.join("arena");
        std::fs::create_dir_all(&arena).unwrap();
        std::fs::write(dir.join("snapshot.json"), b"{}").unwrap();
        std::fs::write(arena.join("game.0.arena"), b"rows").unwrap();
        std::fs::write(dir.join("keep.txt"), b"not ours").unwrap();
        super::wipe_local_state_in(Some(dir.clone()), Some(arena.clone()), None);
        assert!(!dir.join("snapshot.json").exists());
        assert!(!arena.exists());
        assert!(dir.join("keep.txt").exists());
        // Again, on what is left: not an error.
        super::wipe_local_state_in(Some(dir.clone()), Some(arena), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_not_ready_scheduler_does_not_spend_the_registration_exit_budget() {
        use super::{registration_budget_restarts_on, RegisterError};
        // 503 = alive and cloning: keep waiting, however long it takes.
        assert!(registration_budget_restarts_on(&RegisterError::NotReady("HTTP 503".into())));
        // Unreachable or broken: bounded, then exit for the supervisor.
        assert!(!registration_budget_restarts_on(&RegisterError::Retryable("HTTP 502".into())));
        assert!(!registration_budget_restarts_on(&RegisterError::Retryable("connection refused".into())));
        assert!(!registration_budget_restarts_on(&RegisterError::Fatal("HTTP 400".into())));
    }

    #[test]
    fn a_replacement_claim_lasts_only_until_the_process_serves() {
        use super::ReplacesClaim;
        assert_eq!(ReplacesClaim::new(Some(String::new())).next(false), None, "empty env is no claim");

        // Taken in as a standby: re-registering while still one claims again.
        let claim = ReplacesClaim::new(Some("ssp-blue".into()));
        assert_eq!(claim.next(false).as_deref(), Some("ssp-blue"));
        claim.on_registered(true);
        assert_eq!(claim.next(true).as_deref(), Some("ssp-blue"));
        // Promoted since: it owns its views now.
        assert_eq!(claim.next(false), None);

        // Registered as a normal SSP (the predecessor was gone): never again.
        let claim = ReplacesClaim::new(Some("ssp-blue".into()));
        claim.on_registered(false);
        assert_eq!(claim.next(false), None);
    }

    #[tokio::test]
    async fn heartbeat_reports_last_count_while_circuit_is_write_locked() {
        let processor = Arc::new(RwLock::new(Circuit::new()));
        let mut last = 0usize;
        // Free lock: the real count is read and remembered.
        assert_eq!(heartbeat_view_count(&processor, &mut last), 0);

        // A checkpoint / registration holding the lock must not park the
        // heartbeat: the remembered count is reported instead.
        last = 7;
        let guard = processor.write().await;
        assert_eq!(heartbeat_view_count(&processor, &mut last), 7);
        drop(guard);

        assert_eq!(heartbeat_view_count(&processor, &mut last), 0);
    }
}

#[cfg(test)]
mod bootstrap_pagination_tests {
    use ssp_node::bootstrap::bootstrap_page_query;
    use std::collections::BTreeSet;

    #[test]
    fn page_query_uses_ordered_keyset_not_offset() {
        // Regression guard: the bootstrap scan must NOT use OFFSET/START (lossy
        // under concurrent writes) and must resume by id keyset, ordered by id.
        let none = BTreeSet::new();
        let first = bootstrap_page_query("game", 200, None, &none);
        assert_eq!(first, "SELECT * FROM game ORDER BY id LIMIT 200");

        let next = bootstrap_page_query("game", 200, Some("game:abc"), &none);
        assert_eq!(next, "SELECT * FROM game WHERE id > game:abc ORDER BY id LIMIT 200");
        // The id as SurrealDB spelled it: `type::record('game', '42')` was the
        // STRING '42' (past every number) and '`a-b`' kept its backticks.
        assert_eq!(
            bootstrap_page_query("game", 200, Some("game:42"), &none),
            "SELECT * FROM game WHERE id > game:42 ORDER BY id LIMIT 200"
        );
        assert_eq!(
            bootstrap_page_query("game", 200, Some("game:`a-b`"), &none),
            "SELECT * FROM game WHERE id > game:`a-b` ORDER BY id LIMIT 200"
        );

        // Neither page may fall back to offset pagination.
        assert!(!first.contains("START") && !next.contains("START"));
        assert!(first.contains("ORDER BY id") && next.contains("ORDER BY id"));
    }

    #[test]
    fn page_query_omits_opaque_fields_on_both_pages() {
        // Both pages must carry the SAME projection: a first page that keeps a
        // field the resumed page drops would hash differently per page.
        let omit: BTreeSet<String> = ["blob", "secret_token"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            bootstrap_page_query("game", 200, None, &omit),
            "SELECT * OMIT blob, secret_token FROM game ORDER BY id LIMIT 200"
        );
        assert_eq!(
            bootstrap_page_query("game", 200, Some("game:abc"), &omit),
            "SELECT * OMIT blob, secret_token FROM game WHERE id > game:abc ORDER BY id LIMIT 200"
        );
    }

    // Walk a paginated scan over a table of `total` rows (ids 0..total) while a
    // concurrent delete removes the first `deleted` ids right after the first
    // page — the exact race the SSP hits paging a live table during (re)bootstrap.
    // `keyset` switches between resuming by `id > last` (the fix) and a fixed
    // `START`/offset (the bug). Returns how many of the SURVIVING rows were seen.
    fn paginate_with_concurrent_delete(
        total: usize,
        page: usize,
        deleted: usize,
        keyset: bool,
    ) -> (usize, usize) {
        // The live table, ordered by id. A delete just removes ids from this set.
        let mut table: BTreeSet<usize> = (0..total).collect();
        let mut seen: BTreeSet<usize> = BTreeSet::new();
        let mut start = 0usize;
        let mut last: Option<usize> = None;
        let mut first_page = true;
        loop {
            // What an `ORDER BY id` scan returns for this page right now.
            let ordered: Vec<usize> = table.iter().copied().collect();
            let pagerows: Vec<usize> = if keyset {
                ordered
                    .into_iter()
                    .filter(|&id| last.map_or(true, |l| id > l))
                    .take(page)
                    .collect()
            } else {
                ordered.into_iter().skip(start).take(page).collect()
            };
            let n = pagerows.len();
            if n == 0 {
                break;
            }
            for id in &pagerows {
                seen.insert(*id);
            }
            last = pagerows.last().copied();
            if first_page {
                // Concurrent delete lands between page 1 and page 2.
                for id in 0..deleted {
                    table.remove(&id);
                }
                first_page = false;
            }
            if n < page {
                break;
            }
            start += page;
        }
        let survivors = total - deleted;
        let seen_survivors = seen.iter().filter(|&&id| id >= deleted).count();
        (survivors, seen_survivors)
    }

    #[test]
    fn keyset_survives_concurrent_delete_offset_loses_rows() {
        // Offset pagination drops surviving rows when a delete shifts the scan...
        let (survivors, seen) = paginate_with_concurrent_delete(500, 100, 30, false);
        assert!(
            seen < survivors,
            "offset pagination should drop survivors under a concurrent delete (saw {seen}/{survivors})"
        );
        // ...keyset pagination sees every surviving row — this is the fix.
        let (survivors, seen) = paginate_with_concurrent_delete(500, 100, 30, true);
        assert_eq!(
            seen, survivors,
            "keyset pagination must load every surviving row ({seen}/{survivors})"
        );
    }
}

/// Bootstrap the circuit by loading all table data and view definitions.
/// Works with either a direct SurrealDB connection or the scheduler's HTTP proxy.
/// Bootstrap with separate sources for metadata (INFO FOR DB) and data
/// (record SELECTs). In cluster mode the scheduler's proxy backs onto its
/// RocksDB replica, which only stores records — DEFINE TABLE / PERMISSIONS
/// strings never land there, so `INFO FOR DB` against the proxy returns
/// at most an empty or schemaless view of each table. That breaks the
/// SSP's policy bootstrap (every table comes back without a registered
/// permission and gets default-denied at view-register time). Upstream
/// SurrealDB is the source of truth for schema, so callers in cluster
/// mode pass it explicitly here as `metadata_source`.
/// Returns the bootstrap warnings to surface via `/info` (empty on a clean
/// bootstrap). See `SspNode::bootstrap_warnings`.
async fn self_bootstrap_with_metadata(
    metadata_source: &BootstrapSource,
    data_source: &BootstrapSource,
    processor: &Arc<RwLock<Circuit>>,
    page_size: usize,
    expected: &BTreeMap<String, String>,
    reporter: Option<&BootstrapReporter>,
) -> anyhow::Result<Vec<String>> {
    info!("Starting self-bootstrap");

    // Standalone (metadata + data both Direct against the local DB): the
    // canonical rebuild lives in the portable core, over the `Db` port — one
    // implementation, exercised by the reference host + ssp-node tests. The
    // cluster split-source path (metadata Direct, data via the scheduler
    // Proxy) can't use a single-DB port, so it stays inline below.
    if let (BootstrapSource::Direct(_), BootstrapSource::Direct(db)) =
        (metadata_source, data_source)
    {
        return ssp_node::bootstrap::rebuild_from_db(
            &crate::adapters::SurrealSdkDb::new(db.clone()),
            processor,
            page_size,
        )
        .await
        .map(|()| Vec::new());
    }
    let mut warnings: Vec<String> = Vec::new();

    use ssp_node::bootstrap::bootstrap_page_query;
    let source = data_source;

    // Step 1: the schema, always from upstream: the scheduler's replica is
    // records-only and carries no DEFINE TABLE / DEFINE FIELD strings. One
    // loader for every path (`ssp_node::bootstrap::load_schema`): synced tables
    // (no `_00_*`, no `@nosync`), each with its select permission, record-link
    // targets (so a link-traversal permission lowers to a SemiJoin), columns,
    // and opaque fields. The opaque set is applied as an `OMIT` to the row
    // scan below: the replica should already lack those fields, but one cloned
    // before they were marked still holds them, and loading them would put the
    // circuit permanently out of step with the ingest payload's key set.
    let BootstrapSource::Direct(upstream) = metadata_source else {
        anyhow::bail!("bootstrap metadata must come from upstream SurrealDB");
    };
    let schema = ssp_node::bootstrap::load_schema(&crate::adapters::SurrealSdkDb::new(upstream.clone()))
        .await
        .context("Failed to read the upstream schema")?;
    let tables: Vec<String> = schema.tables.keys().cloned().collect();
    info!(count = tables.len(), "Discovered tables: {:?}", tables);
    if let Some(r) = reporter {
        r.set_total(tables.len()).await;
    }
    ssp_node::bootstrap::apply_schema(&mut *processor.write().await, &schema.tables);

    // Step 2: Load all table data, paged. Pulling the entire table in one
    // request blew up at multi-GB DBs because the SurrealDB engine or the
    // scheduler proxy had to materialise the full result set in one HTTP
    // body. Paging keeps each round-trip bounded; the SSP still loads
    // everything into the circuit store but does so a chunk at a time.
    // `page_size` comes from NodeConfig (env: SPKY_SSP_BOOTSTRAP_PAGE_SIZE).
    //
    // Rows the circuit already holds (from a row checkpoint, or kept across an
    // in-process re-bootstrap) are checked against `expected`, the scheduler's
    // per-table hash at the cut it froze for this registration: a table that
    // matches is kept, one that differs is repaired from an `(id, _00_rv)`
    // listing, and only what neither settles is paged. See `warm`.
    {
        let mut circuit = processor.write().await;
        let unsynced: Vec<String> = circuit
            .store
            .collections
            .keys()
            .filter(|t| !schema.tables.contains_key(*t))
            .cloned()
            .collect();
        for table in unsynced {
            circuit.forget_table(&table);
        }
    }
    // Phase 1: classify every table under one read lock. Kept tables are
    // done; the rest are repaired `concurrency` at a time, and what a repair
    // cannot settle is paged after, in name order as before.
    let (mut kept, mut repaired, mut paged) = (0usize, 0usize, 0usize);
    let mut kept_rows: Vec<(String, usize)> = Vec::new();
    let mut jobs: Vec<warm::RepairJob> = Vec::new();
    let mut page: Vec<(String, bool)> = Vec::new();
    {
        let circuit = processor.read().await;
        for (table, meta) in &schema.tables {
            let held = circuit
                .store
                .get_collection(table)
                .map(|coll| (coll.rows.len(), ssp_protocol::snapshot_hash::xor_acc_to_hex(&coll.catchup_xor)));
            match (held, expected.get(table)) {
                (Some((rows, hash)), Some(want)) if hash == *want => {
                    kept += 1;
                    debug!(table = %table, rows, "Kept table: rows match the scheduler");
                    kept_rows.push((table.clone(), rows));
                }
                (Some(_), Some(want)) => jobs.push(warm::RepairJob {
                    table: table.clone(),
                    omit: meta.opaque.clone(),
                    want: want.clone(),
                }),
                (held, _) => page.push((table.clone(), held.is_some())),
            }
        }
    }
    if let Some(r) = reporter {
        for (table, rows) in &kept_rows {
            r.start_table(table).await;
            r.add_rows(*rows).await;
            r.finish_table().await;
        }
    }

    // Phase 2: repair, concurrently.
    let concurrency = warm::repair_concurrency();
    let repair_started = std::time::Instant::now();
    if !jobs.is_empty() {
        if let Some(r) = reporter {
            r.start_table(&format!("repairing {} tables", jobs.len())).await;
        }
    }
    for (job, outcome, ms) in warm::repair_tables(source, processor, jobs, concurrency).await {
        match outcome {
            Ok(repair) if repair.matched => {
                repaired += 1;
                info!(
                    table = %job.table,
                    ranges = repair.ranges,
                    differing = repair.differing,
                    listed = repair.listed,
                    fetched = repair.fetched,
                    deleted = repair.deleted,
                    ms,
                    "Repaired table from the replica"
                );
                if let Some(r) = reporter {
                    r.add_rows(repair.listed).await;
                    r.table_done().await;
                }
            }
            Ok(repair) => {
                info!(
                    table = %job.table,
                    ranges = repair.ranges,
                    differing = repair.differing,
                    listed = repair.listed,
                    fetched = repair.fetched,
                    ms,
                    "Table still differs after repair; paging it in full"
                );
                page.push((job.table, true));
            }
            Err(e) => {
                warn!(table = %job.table, error = %e, ms, "Table repair failed; paging it in full");
                page.push((job.table, true));
            }
        }
    }
    let repair_ms = repair_started.elapsed().as_millis() as u64;

    // Phase 3: page the rest.
    page.sort();
    for (owned, held) in page {
        let table = &owned;
        let meta = &schema.tables[table];
        if let Some(r) = reporter {
            r.start_table(table).await;
        }
        let omit = &meta.opaque;
        paged += 1;
        if held {
            processor.write().await.store.collections.remove(table);
        }
        // Page by the scheduler's id ranges when it serves them for this cut:
        // one key-range scan per window. The keyset pager is the fallback; on
        // SurrealDB 3.1 each of its pages scans from the table's first key, so
        // a big table costs more with every page.
        let windows = match expected.get(table) {
            Some(want) => source
                .table_ranges(table)
                .await
                .filter(|w| &w.hash == want)
                .and_then(|w| ssp_protocol::range_hash::RangeHashes::from_wire(&w))
                .map(|ranges| warm::page_targets(table, &ranges, page_size)),
            None => None,
        };
        let paged_by = if windows.is_some() { "ranges" } else { "keyset" };
        let mut windows = windows.map(Vec::into_iter);
        let omit_sql = ssp_protocol::omit_clause(omit);
        let mut record_count: usize = 0;
        // Keyset cursor: the highest `id` loaded so far. `None` = first page.
        let mut after_id: Option<String> = None;
        loop {
            let query = match windows.as_mut() {
                Some(targets) => match targets.next() {
                    Some(target) => format!("SELECT *{omit_sql} FROM {target}"),
                    None => break,
                },
                None => bootstrap_page_query(table, page_size, after_id.as_deref(), omit),
            };
            let result = source
                .query(&query)
                .await
                .with_context(|| format!("Failed to page-query table {}", table))?;

            let rows: Vec<Value> = match result {
                Value::Array(arr) => arr,
                _ => vec![],
            };
            let n = rows.len();
            if n == 0 {
                if windows.is_some() {
                    continue;
                }
                break;
            }

            // Advance the cursor to the last row's id BEFORE consuming `rows`
            // (the page is ORDER BY id, so the last row carries the max id).
            let next_after = rows
                .last()
                .and_then(|row| row.get("id"))
                .and_then(|v| v.as_str())
                .map(str::to_string);

            let records: Vec<Record> = rows
                .into_iter()
                .filter_map(|row| {
                    let id = row.get("id")?.as_str()?.to_string();
                    Some(Record::new(table, &id, row))
                })
                .collect();

            {
                let mut circuit = processor.write().await;
                circuit.load(records);
            }

            record_count += n;
            if let Some(r) = reporter {
                r.add_rows(n).await;
            }
            if windows.is_some() {
                continue;
            }
            if n < page_size {
                break;
            }
            // No usable id to resume from → stop rather than loop forever.
            match next_after {
                Some(id) => after_id = Some(id),
                None => break,
            }
        }
        info!(table = %table, records = record_count, paged_by, "Loaded table data");
        if let Some(r) = reporter {
            r.finish_table().await;
        }

        // The data source is the scheduler's replica, which is fed by the
        // per-row ingest events and can be missing everything written while
        // nothing was listening. Zero rows from it for a table upstream has
        // rows in is exactly that gap, and every view on the table computes
        // empty until the scheduler re-clones. Say so, loudly and in `/info`;
        // the count is best-effort and must never fail or slow the bootstrap.
        if record_count == 0 {
            if let Some(upstream) = upstream_row_count(metadata_source, table).await {
                if upstream > 0 {
                    let msg = format!(
                        "table `{table}` loaded 0 rows from the bootstrap source but upstream has {upstream}; \
                         views on it stay empty until the scheduler replica is re-cloned"
                    );
                    error!(table = %table, upstream_rows = upstream, "{}", msg);
                    warnings.push(msg);
                }
            }
        }
    }

    if kept + repaired > 0 {
        info!(
            tables = schema.tables.len(),
            kept,
            repaired,
            paged,
            repair_ms,
            concurrency,
            "Warm bootstrap: rows reused"
        );
    }

    // Step 3: Re-register views from the global `_00_query` table.
    // `_00_query` is global in both modes (only `_00_list_ref` splits
    // per user); each row carries an `auth_id` field which decides
    // where the corresponding `_00_list_ref_user_<id>` writes go.
    //
    // Read from upstream, like the schema. The scheduler's replica copies
    // `_00_query` once, when it clones, and its drains skip `_00_*` tables, so
    // the proxy only knows the views that existed back then: every SSP
    // restart came up without the views registered since, and their clients
    // stayed silent until they noticed and registered again.
    let result = metadata_source
        .query("SELECT id, surql, clientId, auth_id, ttl, lastActiveAt, params FROM _00_query")
        .await
        .context("Failed to query _00_query")?;
    let views: Vec<Value> = match result {
        Value::Array(arr) => arr,
        _ => vec![],
    };
    info!(count = views.len(), "Found persisted views in _00_query");

    let registration_started = std::time::Instant::now();
    let (mut registered, mut failed_views) = (0usize, 0usize);
    let mut snapshot_ms = 0f64;
    let mut index_builds = ssp::circuit::IndexBuildStats::default();
    for view_row in views {
        let view_id = match view_row.get("id") {
            Some(Value::String(s)) => s.clone(),
            Some(v) => v.to_string().trim_matches('"').to_string(),
            None => {
                warn!("Skipping view with missing id");
                continue;
            }
        };

        // Strip the table prefix (e.g. "_00_query:abc" → "abc").
        let raw_id = view_id
            .strip_prefix("_00_query:")
            .unwrap_or(&view_id)
            .to_string();

        let surql = match view_row.get("surql").and_then(|v| v.as_str()) {
            Some(s) => s.to_string(),
            None => {
                warn!(view_id = %raw_id, "Skipping view with missing surql");
                continue;
            }
        };

        let client_id = view_row
            .get("clientId")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let auth_id = view_row
            .get("auth_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let ttl = view_row
            .get("ttl")
            .and_then(|v| v.as_str())
            .unwrap_or("30m")
            .to_string();
        let last_active_at = view_row
            .get("lastActiveAt")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let params = view_row
            .get("params")
            .cloned()
            .unwrap_or(json!({}));

        let payload = json!({
            "id": raw_id,
            "surql": surql,
            "clientId": client_id,
            "authId": auth_id,
            "ttl": ttl,
            "lastActiveAt": last_active_at,
            "params": params,
        });

        let prep = {
            let circuit = processor.read().await;
            ssp::service::view::prepare_registration_dbsp(
                payload,
                circuit.permissions(),
                circuit.link_targets(),
                circuit.opaque_fields(),
            )
        };
        match prep {
            Ok(data) => {
                let mut circuit = processor.write().await;
                let (_, timings) = circuit.add_query_with_auth_timed(
                    data.plan,
                    data.safe_params,
                    Some(OutputFormat::Streaming),
                    auth_id.clone(),
                );
                registered += 1;
                snapshot_ms += timings.snapshot_ms;
                index_builds += ssp::circuit::IndexBuildStats {
                    index_build_ms: timings.index_build_ms,
                    indexes_built: timings.indexes_built,
                    rows_indexed: timings.rows_indexed,
                };
                debug!(
                    view_id = %raw_id,
                    auth_id = %auth_id,
                    plan_ms = timings.plan_ms,
                    snapshot_ms = timings.snapshot_ms,
                    index_build_ms = timings.index_build_ms,
                    indexes_built = timings.indexes_built,
                    rows_indexed = timings.rows_indexed,
                    "Re-registered view"
                );
            }
            Err(e) => {
                failed_views += 1;
                warn!(
                    target: "ssp::policy",
                    view_id = %raw_id,
                    error = %e,
                    "Failed to re-register view; the owner client will get the same error on next register"
                );
            }
        }
    }
    // All selected indexes must be warm before this bootstrap can become
    // Ready, including sources whose initial permission gate matched nothing.
    index_builds += processor.read().await.prewarm_active_indexes();
    info!(
        views = registered,
        failed = failed_views,
        ms = registration_started.elapsed().as_millis() as u64,
        snapshot_ms = snapshot_ms as u64,
        index_build_ms = index_builds.index_build_ms as u64,
        indexes_built = index_builds.indexes_built,
        rows_indexed = index_builds.rows_indexed,
        "Re-registered views"
    );

    // Every path above keeps the catch-up accumulators in step with the rows
    // (a checkpoint load re-seeds and verifies, a repair goes through
    // `Collection::apply`, a page through `Circuit::load`). Debug builds prove
    // it on every bootstrap, so a path that stops doing so fails a test
    // instead of the scheduler's verification in production.
    #[cfg(debug_assertions)]
    {
        let mut circuit = processor.write().await;
        let maintained = circuit.compute_catchup_hashes();
        circuit.reseed_catchup_hashes();
        assert_eq!(
            maintained,
            circuit.compute_catchup_hashes(),
            "catch-up accumulators drifted from the rows during bootstrap"
        );
    }

    Ok(warnings)
}

/// Best-effort upstream row count for the bootstrap sanity check. `None` on
/// any error or when the count takes too long: the check is advisory and the
/// bootstrap budget is not to be spent on it.
async fn upstream_row_count(source: &BootstrapSource, table: &str) -> Option<u64> {
    let query = format!("SELECT count() AS total FROM {} GROUP ALL", table);
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), source.query(&query)).await;
    match result {
        Ok(Ok(Value::Array(rows))) => rows
            .first()
            .and_then(|r| r.get("total"))
            .and_then(|v| v.as_u64()),
        Ok(Ok(_)) => None,
        Ok(Err(e)) => {
            warn!(table = %table, error = %e, "upstream row count for bootstrap check failed");
            None
        }
        Err(_) => {
            warn!(table = %table, "upstream row count for bootstrap check timed out");
            None
        }
    }
}

/// `GET /logs` — recent history then a live tail, as SSE.
///
/// Mirrors the scheduler's `/admin/api/logs` exactly, because the scheduler
/// relays this response through to the dashboard byte for byte. Behind bearer
/// auth: the scheduler attaches `SPKY_AUTH_SECRET` like it does for every other
/// SSP call.
async fn logs_stream_handler(
    State(ring): State<Arc<maintenance::log_ring::LogRing>>,
    axum::extract::Query(q): axum::extract::Query<LogsQuery>,
) -> impl IntoResponse {
    use axum::response::sse::{Event, KeepAlive, Sse};
    use futures::stream::{self, StreamExt};
    use tokio::sync::broadcast::error::RecvError;

    let backfill = q.backfill.unwrap_or(500).min(10_000);
    let tail = q.tail.unwrap_or(true);

    fn line_event(line: &maintenance::log_ring::LogLine) -> axum::response::sse::Event {
        axum::response::sse::Event::default()
            .event("line")
            .json_data(line)
            .unwrap_or_else(|_| axum::response::sse::Event::default().comment("unserialisable line"))
    }

    let history = ring.snapshot(backfill);
    let rx = ring.subscribe();
    let backlog = stream::iter(
        history
            .into_iter()
            .map(|l| Ok::<_, std::convert::Infallible>(line_event(&l))),
    );

    let keep_alive = KeepAlive::new().interval(std::time::Duration::from_secs(15));

    if !tail {
        return Sse::new(backlog.boxed()).keep_alive(keep_alive);
    }

    let live = stream::unfold(rx, |mut rx| async move {
        match rx.recv().await {
            Ok(line) => Some((Ok::<_, std::convert::Infallible>(line_event(&line)), rx)),
            // Report the gap rather than hiding it; the dashboard renders this
            // as an explicit "N lines dropped" marker.
            Err(RecvError::Lagged(n)) => Some((
                Ok(Event::default().event("dropped").data(n.to_string())),
                rx,
            )),
            Err(RecvError::Closed) => None,
        }
    });

    Sse::new(backlog.chain(live).boxed()).keep_alive(keep_alive)
}

#[derive(serde::Deserialize)]
struct LogsQuery {
    #[serde(default)]
    tail: Option<bool>,
    #[serde(default)]
    backfill: Option<usize>,
}

// --- Middleware ---

/// Bearer auth against the config-carried secret (`NodeConfig.auth_secret`) —
/// no per-request env read; the CF shell provides the same secret from a
/// Worker binding.
async fn auth_middleware(
    State(secret): State<String>,
    req: Request,
    next: Next,
) -> Response {
    let auth_header = req.headers().get(AUTHORIZATION);

    match auth_header {
        Some(header) if header.to_str().unwrap_or_default() == format!("Bearer {}", secret) => {
            next.run(req).await
        }
        _ => StatusCode::UNAUTHORIZED.into_response(),
    }
}

// --- Job recovery sweep (singlenode) ---
//
// Job pickup is CREATE-only: the runner enqueues a job when it observes the
// CREATE live-query event. A row that was created while this SSP was down (or
// before its live query was established) is never enqueued, and a 'processing'
// row whose SSP crashed mid-flight is never finished — both sit stuck forever.
// This sweep periodically (and once at startup) re-enqueues them. Every enqueue
// goes through `JobControl::mark_enqueued`, so it can never double-execute a job
// the live CREATE path already queued.

/// How often the recovery sweep runs.
const JOB_RECOVERY_INTERVAL_SECS: u64 = 60;
// --- TTL Cleanup ---

/// Thin shell wrapper over `ssp_node::ttl_cleanup_sweep` (the single impl),
/// adapting the VM's concrete `SharedDb` + OTel `Metrics` to the `Db` +
/// `Telemetry` ports. Kept for the DB integration tests that call it directly.
pub async fn ttl_cleanup_sweep(
    db: &SharedDb,
    processor: &Arc<RwLock<Circuit>>,
    metrics: &Arc<Metrics>,
    mode: ssp_protocol::RefMode,
) -> usize {
    ssp_node::ttl_cleanup_sweep(
        &crate::adapters::SurrealSdkDb::new(db.clone()),
        processor,
        &crate::adapters::OtelTelemetry::new(metrics.clone()),
        mode,
    )
    .await
}

// --- Helper Functions ---





/// The standalone push engine over the node's `Db` port, ticked every second
/// on the runtime. `None` only when its HTTP client cannot be built; a missing
/// key still yields an engine whose status says why push is off.
fn build_push_engine(db: Arc<dyn ssp_node::ports::Db>) -> Option<Arc<push_core::PushEngine>> {
    let env = |k: &str| std::env::var(k).ok();
    let mut opts = push_core::EngineOptions::from_env(env);
    opts.sleep = Some(Arc::new(|ms| Box::pin(tokio::time::sleep(std::time::Duration::from_millis(ms)))));
    let http = match push_core::ReqwestPushHttp::new(opts.allow_private_endpoints) {
        Ok(h) => h,
        Err(e) => {
            warn!(error = %e, "web push disabled: could not build the HTTP client");
            return None;
        }
    };
    let keys = push_core::PushEngine::keys_from_env(env);
    if let Some(k) = &keys {
        info!(kid = %k.kid(), "web push engine starting");
    }
    let engine = Arc::new(push_core::PushEngine::new(
        Arc::new(ssp_node::schedules::PortDb(db)),
        Arc::new(http),
        keys,
        opts,
    ));
    let ticker = Arc::clone(&engine);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            ticker.tick().await;
        }
    });
    Some(engine)
}
