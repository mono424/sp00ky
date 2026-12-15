//! Cluster-mode host for the machine pool engine (`packages/pool-core`).
//!
//! Three things live here, all thin:
//!
//! - the **sweep**: one task, one ticker, driving `PoolEngine::tick_pass`. The
//!   scheduler is already the cluster's singleton, which is what gives job to
//!   machine assignment a single writer. (The engine's claims are still
//!   compare-and-swap, so a second ticker would be wasteful, not harmful.)
//! - the **pool listener**: the only surface a pool machine ever talks to. It is
//!   its own port so it can be published without publishing the unauthenticated
//!   ingest port next to it, and every request carries a per-machine bearer
//!   token. Machines dial in; nothing here ever dials a machine.
//! - the **providers**: `docker` when a docker socket is available, `hetzner`
//!   (VMs, created by Sp00ky Cloud on this tenant's behalf) when the scheduler
//!   is linked to a control plane.
//!
//! A poll is held open for a few seconds and woken by the sweep, so an agent
//! hears about a new assignment within a second instead of on its next poll,
//! without anybody keeping a per-agent queue: the reply is always re-derived
//! from the database (see `pool_protocol`).
//!
//! A poll also carries the machine's own samples (CPU, steal, memory, network,
//! disk). On a linked scheduler they go on to Sp00ky Cloud through the
//! [`MachineMetricsForwarder`]; that path can neither fail nor delay a poll.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::{header::AUTHORIZATION, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use hmac::{Hmac, Mac};
use pool_core::{MachineProvider, PoolEngine, PoolEngineConfig};
use pool_protocol::{
    HelloReply, HelloRequest, PollReply, PollRequest, ReadyRequest, ResultReply, ResultRequest,
    ROUTE_PREFIX,
};
use sha2::Sha256;
use tokio::sync::Notify;
use tracing::{debug, error, info, warn};

use crate::admin::SharedDbSlot;
use crate::machine_metrics::{MachineMetricsForwarder, POLL_SAMPLES_MAX};
use crate::pool_docker::{DockerProvider, DockerProviderConfig};
use crate::schedule_engine::SharedDb;

/// Fast enough that a job waits a couple of seconds for a free machine, not a
/// poll interval; slow enough to be a handful of indexed reads per pool.
const POOL_SWEEP_INTERVAL_SECS: u64 = 2;

/// Longest a poll is held open. Well under any proxy's idle timeout.
const MAX_POLL_HOLD_SECS: u64 = 10;

/// How often a scheduler whose database has no pool tables looks again.
const POOL_DORMANT_RECHECK_SECS: u64 = 60;

/// Did a sweep fail because this database has no pool tables?
///
/// `_00_pool` and `_00_machine` are installed by a deploy with a CLI that ships
/// them. A scheduler image is usually upgraded ahead of that (and a git-linked
/// deploy never installs new internal tables), so for every existing project
/// this is the normal state, not a fault: the sweep goes dormant instead of
/// logging an error every two seconds. Matched on the server's wording
/// ("The table '_00_pool' does not exist", SurrealDB 3.x), which is all the
/// error carries by the time it gets here.
fn is_missing_pool_tables(error: &str) -> bool {
    error.contains("does not exist")
        && (error.contains("'_00_pool'") || error.contains("'_00_machine'"))
}

/// The pool sweep's view of a backend, in the health cache's vocabulary.
fn pool_backing(p: &pool_core::PoolObservation) -> maintenance::backend_health::PoolBacking {
    maintenance::backend_health::PoolBacking {
        pool: p.pool.clone(),
        ready: p.ready,
        starting: p.starting,
        busy_slots: p.busy_slots,
        queued: p.queued,
        paused: p.paused,
        breaker_open: p.breaker_open,
        error: p.error.clone(),
    }
}

#[derive(Clone)]
pub struct PoolHostConfig {
    pub enabled: bool,
    pub bind_host: String,
    pub port: u16,
    /// The listener's URL as a MACHINE sees it.
    pub public_url: String,
    secret: Arc<Vec<u8>>,
    pub docker: Option<DockerProviderConfig>,
    /// Image carrying `spky-agent`, for whichever provider installs it.
    pub agent_image: String,
}

fn env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

impl PoolHostConfig {
    pub fn from_env() -> Self {
        let port = env("SPKY_POOL_PORT")
            .and_then(|p| p.parse().ok())
            .unwrap_or(9669);
        let public_url =
            env("SPKY_POOL_PUBLIC_URL").unwrap_or_else(|| format!("http://scheduler:{port}"));
        // A machine's token is an HMAC of its id under this secret, so the secret
        // has to survive a scheduler restart or every running machine is locked
        // out and its jobs fail over for nothing.
        let secret = env("SPKY_POOL_SECRET")
            .or_else(|| env("SPKY_AUTH_SECRET"))
            .unwrap_or_else(|| {
                warn!(
                "neither SPKY_POOL_SECRET nor SPKY_AUTH_SECRET is set: machine tokens will not \
                 survive a scheduler restart"
            );
                uuid::Uuid::new_v4().to_string()
            });
        let agent_image =
            agent_image_from(env("SPKY_POOL_AGENT_IMAGE"), env("SPKY_RELEASE_VERSION"));
        let docker = match env("SPKY_POOL_DOCKER").as_deref() {
            None | Some("0") | Some("false") | Some("off") => None,
            Some(_) => Some(DockerProviderConfig {
                agent_image: agent_image.clone(),
                network: env("SPKY_POOL_DOCKER_NETWORK"),
                pool_url: public_url.clone(),
            }),
        };
        Self {
            enabled: env("SPKY_POOL_ENABLED")
                .map(|v| v != "0" && v != "false")
                .unwrap_or(true),
            bind_host: env("SPKY_POOL_HOST").unwrap_or_else(|| "0.0.0.0".to_string()),
            port,
            public_url,
            secret: Arc::new(secret.into_bytes()),
            docker,
            agent_image,
        }
    }

    pub fn bind_addr(&self) -> String {
        format!("{}:{}", self.bind_host, self.port)
    }

    fn mac(&self, machine_id: &str) -> Hmac<Sha256> {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&self.secret).expect("hmac accepts any key length");
        mac.update(machine_id.as_bytes());
        mac
    }

    /// The bearer token for one machine. Stateless: nothing to store, nothing to
    /// revoke beyond the machine row itself, which every handler re-checks.
    pub fn token_for(&self, machine_id: &str) -> String {
        hex::encode(self.mac(machine_id).finalize().into_bytes())
    }

    /// Constant-time check that `token` was minted for `machine_id`.
    fn verify(&self, machine_id: &str, token: &str) -> bool {
        hex::decode(token)
            .map(|raw| self.mac(machine_id).verify_slice(&raw).is_ok())
            .unwrap_or(false)
    }
}

/// Which agent image a machine installs. The agent speaks the pool protocol to
/// THIS scheduler, so by default it is the one published alongside it: the
/// publish workflow pushes `mono424/spooky-agent` under the same tag as the
/// scheduler image and stamps that tag into the image as `SPKY_RELEASE_VERSION`
/// (a manually dispatched build carries a tag that is not the crate version).
/// Outside a published image the crate version is the best guess.
fn agent_image_from(explicit: Option<String>, release: Option<String>) -> String {
    explicit.unwrap_or_else(|| {
        let tag = release.unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string());
        format!("mono424/spooky-agent:{tag}")
    })
}

/// The process's pool host, for the one caller that cannot be handed it: the
/// schedule engine's job-kill capability is rebuilt per request in several
/// places, and a kill that silently misses pool jobs is worse than a global.
static GLOBAL: std::sync::OnceLock<PoolHost> = std::sync::OnceLock::new();

/// The pool host, once `main` has installed it (never, when pools are disabled).
pub fn global() -> Option<&'static PoolHost> {
    GLOBAL.get()
}

#[derive(Clone)]
pub struct PoolHost {
    cfg: PoolHostConfig,
    db_slot: SharedDbSlot,
    providers: Arc<BTreeMap<String, Arc<dyn MachineProvider>>>,
    /// Woken by the sweep whenever something an agent might care about changed.
    changed: Arc<Notify>,
    /// Where polls' machine samples go. Only when linked to Sp00ky Cloud.
    metrics: Option<MachineMetricsForwarder>,
}

impl PoolHost {
    pub fn new(cfg: PoolHostConfig, db_slot: SharedDbSlot) -> Self {
        let mut providers: BTreeMap<String, Arc<dyn MachineProvider>> = BTreeMap::new();
        if let Some(docker_cfg) = cfg.docker.clone() {
            let minter = cfg.clone();
            match DockerProvider::connect(docker_cfg, Box::new(move |id| minter.token_for(id))) {
                Ok(provider) => {
                    providers.insert("docker".to_string(), Arc::new(provider));
                }
                Err(e) => error!(error = %e, "docker pool provider unavailable"),
            }
        }
        // `hetzner`: served by Sp00ky Cloud, so it exists exactly when this
        // scheduler is linked to a control plane. `SPKY_POOL_CLOUD=0` opts out.
        let cloud_wanted = env("SPKY_POOL_CLOUD")
            .map(|v| v != "0" && v != "false")
            .unwrap_or(true);
        if let Some(link) = crate::admin::cloud::CloudLink::from_env().filter(|_| cloud_wanted) {
            let minter = cfg.clone();
            providers.insert(
                "hetzner".to_string(),
                Arc::new(crate::pool_cloud::CloudProvider::new(
                    link,
                    cfg.public_url.clone(),
                    cfg.agent_image.clone(),
                    Box::new(move |id| minter.token_for(id)),
                )),
            );
        }
        // Machine samples are kept by Sp00ky Cloud, whichever provider made
        // the machine. Unlinked, they are dropped: the live view on the
        // machine row works without them.
        let metrics = crate::admin::cloud::CloudLink::from_env().map(MachineMetricsForwarder::new);
        Self {
            cfg,
            db_slot,
            providers: Arc::new(providers),
            changed: Arc::new(Notify::new()),
            metrics,
        }
    }

    /// An engine over the scheduler's shared session. Cheap to build: it holds no
    /// state the agent entry points need.
    async fn engine(&self) -> Option<PoolEngine> {
        let db = self.db_slot.read().await.clone()?;
        Some(PoolEngine::new(
            Arc::new(SharedDb(db)),
            (*self.providers).clone(),
            PoolEngineConfig::default(),
        ))
    }

    /// Make this host reachable through [`global`]. First call wins.
    pub fn install_global(&self) {
        let _ = GLOBAL.set(self.clone());
    }

    /// Is `table` the outbox table of some pool? Decides whether a job kill goes
    /// to the pool engine or to the SSPs.
    pub async fn owns_table(&self, table: &str) -> bool {
        if !schedule_core::sql::is_plain_identifier(table) {
            return false;
        }
        let Some(db) = self.db_slot.read().await.clone() else {
            return false;
        };
        let found = schedule_core::ScheduleDb::query(
            &SharedDb(db),
            "SELECT name FROM _00_pool WHERE target_table = $table LIMIT 1",
            &[("table", serde_json::json!(table))],
        )
        .await;
        found
            .map(|r| schedule_core::db::first_row(r).is_some())
            .unwrap_or(false)
    }

    /// Operator kill for a pool job; wakes held polls so the agent hears at once.
    pub async fn kill_job(&self, job_id: &str) -> anyhow::Result<bool> {
        let Some(engine) = self.engine().await else {
            anyhow::bail!("database session not ready")
        };
        let killed = engine.kill_job(job_id).await?;
        self.changed.notify_waiters();
        Ok(killed)
    }

    /// Operator retry for a pool job. The SSPs cannot retry one: pool tables are
    /// deliberately missing from their job config, so they answer `unknown_table`.
    pub async fn retry_job(&self, job_id: &str) -> anyhow::Result<bool> {
        let Some(engine) = self.engine().await else {
            anyhow::bail!("database session not ready")
        };
        let retried = engine.retry_job(job_id).await?;
        self.changed.notify_waiters();
        Ok(retried)
    }

    /// Start the cluster pool sweep. One task, one ticker.
    ///
    /// `backends` is the backend health cache: a pool backend has no always-on
    /// container to probe, so every pass writes what the pool knows about it
    /// there instead (idle at zero machines, not unreachable).
    pub fn start_sweep(&self, backends: maintenance::BackendHealthCache) {
        let host = self.clone();
        crate::handover::spawn_singleton("pool-sweep", async move {
            // The SWEEP engine is kept: its pass counter paces the orphan sweep.
            let mut engine: Option<PoolEngine> = None;
            let mut interval = tokio::time::interval(Duration::from_secs(POOL_SWEEP_INTERVAL_SECS));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Set while the database has no pool tables: sweep again only then.
            let mut dormant_until: Option<tokio::time::Instant> = None;
            loop {
                interval.tick().await;
                if dormant_until.is_some_and(|until| tokio::time::Instant::now() < until) {
                    continue;
                }
                if engine.is_none() {
                    engine = host.engine().await;
                    if engine.is_none() {
                        debug!("Pool sweep: database session not ready yet");
                        continue;
                    }
                }
                match engine.as_ref().unwrap().tick_pass().await {
                    Ok(report) => {
                        if dormant_until.take().is_some() {
                            info!("Pool tables found: pool sweep active");
                        }
                        let backings: Vec<_> = report
                            .pools
                            .iter()
                            .map(|p| (p.backend.clone(), pool_backing(p)))
                            .collect();
                        maintenance::set_pool_backing(&backends, &backings).await;
                        for t in &report.transitions {
                            let summary = if t.open {
                                format!(
                                    "Pool '{}' stopped creating machines after {} failed boots: {}",
                                    t.pool, t.failures, t.detail
                                )
                            } else {
                                format!("Pool '{}' got a machine to ready again", t.pool)
                            };
                            crate::admin::incidents::emit(
                                &format!("pool:{}", t.pool),
                                "pool_breaker_open",
                                if t.open { "open" } else { "recovered" },
                                &summary,
                                None,
                            );
                        }
                        if report.orphans_destroyed > 0 {
                            warn!(
                                count = report.orphans_destroyed,
                                "destroyed leaked pool machines"
                            );
                        }
                        let news =
                            report.assigned + report.drained + report.requeued + report.failed_jobs;
                        if news > 0 {
                            host.changed.notify_waiters();
                        }
                        if report != Default::default() {
                            debug!(?report, "pool sweep");
                        }
                    }
                    Err(e) if is_missing_pool_tables(&format!("{e:#}")) => {
                        if dormant_until.is_none() {
                            info!(
                                recheck_secs = POOL_DORMANT_RECHECK_SECS,
                                "This database has no pool tables, so pools are idle. They arrive \
                                 with the next deploy from a CLI that ships machine pools"
                            );
                        }
                        dormant_until = Some(
                            tokio::time::Instant::now()
                                + Duration::from_secs(POOL_DORMANT_RECHECK_SECS),
                        );
                    }
                    // The shared handle heals itself; the next tick runs against
                    // the refreshed session.
                    Err(e) => error!(error = format!("{e:#}"), "Pool sweep pass failed"),
                }
            }
        });
        if let Some(metrics) = self.metrics.clone() {
            crate::handover::spawn_singleton("machine-metrics", metrics.run());
            info!("Machine metrics are forwarded to Sp00ky Cloud");
        }
        info!(
            interval_secs = POOL_SWEEP_INTERVAL_SECS,
            providers = ?self.providers.keys().collect::<Vec<_>>(),
            "Cluster pool sweep started"
        );
    }

    pub fn router(&self) -> Router {
        let route = |path: &str| format!("{ROUTE_PREFIX}{path}");
        Router::new()
            .route(&route("/health"), get(|| async { "ok" }))
            .route(&route("/hello"), post(hello))
            .route(&route("/ready"), post(ready))
            .route(&route("/poll"), post(poll))
            .route(&route("/result"), post(result))
            .with_state(self.clone())
    }
}

type Rejection = (StatusCode, String);

fn authorize(host: &PoolHost, headers: &HeaderMap, machine: &str) -> Result<(), Rejection> {
    let token = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or_default();
    if host.cfg.verify(machine, token) {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            "invalid machine token".to_string(),
        ))
    }
}

async fn engine_or_503(host: &PoolHost) -> Result<PoolEngine, Rejection> {
    host.engine().await.ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        "scheduler is still starting".to_string(),
    ))
}

fn internal(e: anyhow::Error) -> Rejection {
    warn!(error = format!("{e:#}"), "pool request failed");
    (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}"))
}

/// `410 Gone` is how a machine learns it is no longer wanted before it has a
/// poll loop to be told `Shutdown` through.
fn gone() -> Rejection {
    (
        StatusCode::GONE,
        "this machine is not wanted any more".to_string(),
    )
}

async fn hello(
    State(host): State<PoolHost>,
    headers: HeaderMap,
    Json(req): Json<HelloRequest>,
) -> Result<Json<HelloReply>, Rejection> {
    authorize(&host, &headers, &req.machine)?;
    let engine = engine_or_503(&host).await?;
    match engine.on_hello(&req.machine).await.map_err(internal)? {
        Some(reply) => {
            info!(machine = %req.machine, agent = %req.agent_version, "pool machine said hello");
            Ok(Json(reply))
        }
        None => Err(gone()),
    }
}

async fn ready(
    State(host): State<PoolHost>,
    headers: HeaderMap,
    Json(req): Json<ReadyRequest>,
) -> Result<StatusCode, Rejection> {
    authorize(&host, &headers, &req.machine)?;
    let engine = engine_or_503(&host).await?;
    if engine.on_ready(&req.machine).await.map_err(internal)? {
        info!(machine = %req.machine, "pool machine is ready");
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(gone())
    }
}

async fn poll(
    State(host): State<PoolHost>,
    headers: HeaderMap,
    Json(mut req): Json<PollRequest>,
) -> Result<Json<PollReply>, Rejection> {
    authorize(&host, &headers, &req.machine)?;
    // Samples are opaque here and only queued: this cannot fail or wait.
    let samples = std::mem::take(&mut req.samples);
    if let Some(metrics) = &host.metrics {
        metrics.offer(
            &req.machine,
            crate::machine_metrics::newest(samples, POLL_SAMPLES_MAX),
        );
    }
    let engine = engine_or_503(&host).await?;

    // Register for a wake-up BEFORE reading, so a change that lands between the
    // read and the wait is not missed.
    let changed = host.changed.notified();
    tokio::pin!(changed);
    changed.as_mut().enable();

    let reply = engine.on_poll(&req).await.map_err(internal)?;
    if !reply.commands.is_empty() {
        return Ok(Json(reply));
    }
    // Nothing to say: hold the poll until the sweep reports news, then look once
    // more. The first read already renewed the leases, so holding costs nothing.
    if tokio::time::timeout(Duration::from_secs(MAX_POLL_HOLD_SECS), changed)
        .await
        .is_err()
    {
        return Ok(Json(reply));
    }
    Ok(Json(engine.on_poll(&req).await.map_err(internal)?))
}

async fn result(
    State(host): State<PoolHost>,
    headers: HeaderMap,
    Json(req): Json<ResultRequest>,
) -> Result<Json<ResultReply>, Rejection> {
    authorize(&host, &headers, &req.machine)?;
    let engine = engine_or_503(&host).await?;
    let reply = engine.on_result(&req).await.map_err(internal)?;
    // A slot just freed: wake nothing here, the next sweep (<= 2s) places the
    // next job and wakes the polls itself.
    Ok(Json(reply))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(secret: &str) -> PoolHostConfig {
        PoolHostConfig {
            enabled: true,
            bind_host: "127.0.0.1".into(),
            port: 0,
            public_url: "http://scheduler:9669".into(),
            secret: Arc::new(secret.as_bytes().to_vec()),
            docker: None,
            agent_image: "agent:test".into(),
        }
    }

    #[test]
    fn a_token_opens_exactly_one_machine() {
        let c = cfg("s3cret");
        let token = c.token_for("_00_machine:a");
        assert!(c.verify("_00_machine:a", &token));
        assert!(
            !c.verify("_00_machine:b", &token),
            "a token is bound to its machine id"
        );
        assert!(!c.verify("_00_machine:a", "not-hex"));
        assert!(!c.verify("_00_machine:a", ""));
        assert!(
            !cfg("other").verify("_00_machine:a", &token),
            "and to the scheduler's secret"
        );
    }

    #[test]
    fn the_agent_image_follows_the_release_the_scheduler_was_published_as() {
        assert_eq!(
            agent_image_from(None, Some("pools-rc1".into())),
            "mono424/spooky-agent:pools-rc1",
            "a dispatched build's tag is not the crate version"
        );
        assert_eq!(
            agent_image_from(None, None),
            format!("mono424/spooky-agent:{}", env!("CARGO_PKG_VERSION"))
        );
        assert_eq!(
            agent_image_from(
                Some("registry.local/agent:dev".into()),
                Some("pools-rc1".into())
            ),
            "registry.local/agent:dev",
            "an explicit image always wins"
        );
    }

    #[test]
    fn a_database_without_pool_tables_is_recognised_and_nothing_else_is() {
        // Verbatim from SurrealDB 3.1.5, wrapped the way the db port wraps it.
        assert!(is_missing_pool_tables(
            "query failed: The table '_00_pool' does not exist"
        ));
        assert!(is_missing_pool_tables(
            "The table '_00_machine' does not exist"
        ));
        // Another table missing is a real fault (a pool's outbox table, say).
        assert!(!is_missing_pool_tables(
            "The table 'render_job' does not exist"
        ));
        assert!(!is_missing_pool_tables(
            "connection reset while reading _00_pool"
        ));
        assert!(!is_missing_pool_tables(""));
    }

    /// Garbage samples never fail a poll: they reach the forwarder as they
    /// came (the newest 120), and the poll goes on to the engine.
    #[tokio::test]
    async fn a_poll_with_garbage_samples_is_accepted() {
        use tower::ServiceExt;

        let plane = axum::Router::new().route(
            "/v1/internal/projects/:p/machine-metrics",
            post(|| async { StatusCode::OK }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, plane).await.unwrap() });
        let link = crate::admin::cloud::CloudLink::new(url, "p".into(), "s".into()).unwrap();
        let forwarder = MachineMetricsForwarder::new(link);

        let c = cfg("k");
        let host = PoolHost {
            cfg: c.clone(),
            db_slot: Default::default(),
            providers: Default::default(),
            changed: Arc::new(Notify::new()),
            metrics: Some(forwarder.clone()),
        };
        let mut samples = vec![
            serde_json::Value::Null,
            serde_json::json!("nope"),
            serde_json::json!({ "at_ms": "soon", "cpu_pct": [] }),
        ];
        samples.extend((0..150).map(|i| serde_json::json!({ "at_ms": i })));
        let body = serde_json::json!({
            "machine": "_00_machine:a",
            "running": [],
            "stats": { "agent": "x", "running": 0 },
            "samples": samples,
        });
        let req = axum::http::Request::post(format!("{ROUTE_PREFIX}/poll"))
            .header("content-type", "application/json")
            .header(
                AUTHORIZATION,
                format!("Bearer {}", c.token_for("_00_machine:a")),
            )
            .body(axum::body::Body::from(body.to_string()))
            .unwrap();
        let res = host.router().oneshot(req).await.unwrap();
        // No database in this test: the poll gets as far as the engine.
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(forwarder.queued_for("_00_machine:a"), POLL_SAMPLES_MAX);
    }

    #[test]
    fn tokens_are_stable_across_restarts_given_the_same_secret() {
        assert_eq!(
            cfg("k").token_for("_00_machine:a"),
            cfg("k").token_for("_00_machine:a")
        );
    }
}
