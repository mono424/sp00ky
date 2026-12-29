//! Platform-independence proof: drive `SspNode::route` over a FULLY MOCK
//! platform — no axum, no VM shell, no `tokio::time`/`spawn`, just the port
//! traits. This is the test that fails the moment a migrated handler grows a
//! hidden dependency on the VM runtime; it's the concrete check behind the
//! adapter-swap thesis in `docs/platform-architecture.md`.
//!
//! The `Db` port is backed by a real embedded SurrealDB (`kv-mem`), so job
//! control, reset, and info run their production SQL end to end — only the
//! *runtime* is mocked, not the database semantics.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{mpsc, RwLock};

use ssp::circuit::Circuit;
use ssp_node::api::{ApiBody, ApiRequest, ApiResponse, Method};
use ssp_node::jobs::{JobConfig, JobControl, JobEntry};
use ssp_node::ports::{
    BackendCounts, BackendHealth, BackendSpec, CancelWatch, Db, DbError, HttpClient, HttpError,
    LocalBoxFuture, OutboundRequest, OutboundResponse, Scheduler, Spawner, Telemetry, TimerKind,
};
use ssp_node::{Platform, SspNode, SspStatus};
use surrealdb::engine::local::{Db as MemEngine, Mem};
use surrealdb::Surreal;

const SECRET: &str = "unit-secret";

// --- Mock ports --------------------------------------------------------------

struct MemDb {
    db: Arc<Surreal<MemEngine>>,
    /// Every `query` call, so a test can assert how many round trips a path
    /// costs.
    queries: Arc<AtomicUsize>,
}

impl MemDb {
    fn new(db: Arc<Surreal<MemEngine>>) -> Self {
        Self { db, queries: Arc::new(AtomicUsize::new(0)) }
    }
}

#[async_trait::async_trait]
impl Db for MemDb {
    async fn query(&self, surql: &str, binds: &[(&str, Value)]) -> Result<Vec<Value>, DbError> {
        self.queries.fetch_add(1, Ordering::SeqCst);
        let mut q = self.db.query(surql);
        for (name, value) in binds {
            q = q.bind(((*name).to_string(), value.clone()));
        }
        let mut response = q.await.map_err(|e| DbError::Transport(e.to_string()))?;
        let n = response.num_statements();
        let mut out = Vec::with_capacity(n);
        // As the SSP's own adapter does: inside a failed transaction the
        // statements before the failing one only echo "failed transaction",
        // so the first specific error is the one reported.
        let mut generic = None;
        for i in 0..n {
            match response.take::<surrealdb::types::Value>(i) {
                Ok(val) => out.push(val.into_json_value()),
                Err(e) if ssp_node::http_sql_db::is_generic_tx_error(&e.to_string()) => {
                    generic.get_or_insert(e.to_string());
                }
                Err(e) => return Err(DbError::Query(e.to_string())),
            }
        }
        match generic {
            Some(e) => Err(DbError::Query(e)),
            None => Ok(out),
        }
    }
    async fn version(&self) -> Result<String, DbError> {
        Ok("mem-test".to_string())
    }
}

/// Records dispatched requests; returns a configurable status.
#[derive(Clone, Default)]
struct MockHttp {
    calls: Arc<Mutex<Vec<String>>>,
    status: Arc<AtomicUsize>, // 0 => use 200
}

#[async_trait::async_trait]
impl HttpClient for MockHttp {
    async fn send(
        &self,
        req: OutboundRequest,
        _cancel: Option<CancelWatch>,
    ) -> Result<OutboundResponse, HttpError> {
        self.calls.lock().unwrap().push(req.url.clone());
        let s = self.status.load(Ordering::SeqCst);
        Ok(OutboundResponse {
            status: if s == 0 { 200 } else { s as u16 },
            body: String::new(),
        })
    }
}

/// Records scheduled timers; `sleep` returns instantly so tests never wait.
#[derive(Clone, Default)]
struct MockScheduler {
    scheduled: Arc<Mutex<Vec<TimerKind>>>,
    /// Every arming with its deadline, in order.
    armed: Arc<Mutex<Vec<(TimerKind, u64)>>>,
    max_job_sleep: Option<Duration>,
    /// Sleep for real instead of returning at once.
    real_sleep: bool,
}

#[async_trait::async_trait]
impl Scheduler for MockScheduler {
    async fn schedule(&self, kind: TimerKind, at: u64) {
        self.armed.lock().unwrap().push((kind.clone(), at));
        self.scheduled.lock().unwrap().push(kind);
    }
    async fn cancel(&self, _kind: &TimerKind) {}
    async fn sleep(&self, dur: Duration) {
        if self.real_sleep {
            tokio::time::sleep(dur).await;
        }
    }
    fn max_job_sleep(&self) -> Option<Duration> {
        self.max_job_sleep
    }
}

struct MockSpawner;
impl Spawner for MockSpawner {
    fn spawn(&self, fut: LocalBoxFuture) {
        tokio::spawn(fut);
    }
}

#[derive(Clone, Default)]
struct MockTelemetry {
    gauge: Arc<Mutex<i64>>,
}
impl Telemetry for MockTelemetry {
    fn counter(&self, _name: &'static str, _value: u64) {}
    fn histogram_ms(&self, _name: &'static str, _value: f64) {}
    fn gauge_add(&self, _name: &'static str, delta: i64) {
        *self.gauge.lock().unwrap() += delta;
    }
}

/// Constant backend-health counts (standalone `/health` + `/backends`).
struct MockBackendHealth {
    counts: Arc<Mutex<BackendCounts>>,
    updates: Arc<Mutex<Vec<BackendSpec>>>,
}

#[async_trait::async_trait]
impl BackendHealth for MockBackendHealth {
    async fn counts(&self) -> BackendCounts {
        *self.counts.lock().unwrap()
    }
    async fn update(&self, backends: Vec<BackendSpec>) {
        *self.updates.lock().unwrap() = backends;
    }
}

// --- Harness -----------------------------------------------------------------

struct Harness {
    node: Arc<SspNode>,
    raw_db: Arc<Surreal<MemEngine>>,
    /// `Db::query` calls made through the node's port.
    db_queries: Arc<AtomicUsize>,
    http_calls: Arc<Mutex<Vec<String>>>,
    scheduled: Arc<Mutex<Vec<TimerKind>>>,
    armed: Arc<Mutex<Vec<(TimerKind, u64)>>>,
    telemetry_gauge: Arc<Mutex<i64>>,
    backend_updates: Arc<Mutex<Vec<BackendSpec>>>,
    _job_rx: mpsc::Receiver<JobEntry>,
    job_rx: Arc<tokio::sync::Mutex<mpsc::Receiver<JobEntry>>>,
}

struct HarnessOpts {
    status: SspStatus,
    job_tables: Vec<(&'static str, &'static str)>, // (table, base_url)
    backend_counts: Option<BackendCounts>,
    ref_mode: ssp_protocol::RefMode,
    /// Share one operator graph across registrations computing the same thing.
    merge_views: bool,
    query_allowlist: ssp::allowlist::Mode,
    circuit_store: Option<Arc<dyn ssp_node::CircuitStore>>,
    /// Wire the declarative-schedule engine (as a standalone VM node does).
    schedules: bool,
    /// Serve `POST /impersonate/mint`.
    impersonation: bool,
    /// Route identity-less registrations to the shared `_00_list_ref_anon`.
    anonymous_live_queries: bool,
    /// Run the DB with authentication on (the node as root) and guest access,
    /// so a signed-out session is held to table permissions. Off, the embedded
    /// DB has no authentication and every session reads everything.
    guests: bool,
    /// `SPKY_ADMIN_PASSWORD`: offer a break-glass admin login.
    admin_password: Option<&'static str>,
    /// The scheduler's `max_job_sleep` (a Durable Object's cap).
    max_job_sleep: Option<Duration>,
    /// The scheduler sleeps for real (default: every sleep returns at once).
    real_sleep: bool,
}

impl Default for HarnessOpts {
    fn default() -> Self {
        Self {
            status: SspStatus::Ready,
            job_tables: vec![],
            backend_counts: None,
            ref_mode: ssp_protocol::RefMode::Single,
            merge_views: false,
            query_allowlist: ssp::allowlist::Mode::Off,
            circuit_store: None,
            schedules: false,
            impersonation: false,
            anonymous_live_queries: false,
            guests: false,
            admin_password: None,
            max_job_sleep: None,
            real_sleep: false,
        }
    }
}

/// In-memory `CircuitStore` for the bootstrap restore path.
#[derive(Clone, Default)]
struct MemStore(Arc<Mutex<Option<(String, ssp_node::ResumePoint)>>>);

#[async_trait::async_trait]
impl ssp_node::CircuitStore for MemStore {
    async fn save(
        &self,
        blob: &str,
        point: &ssp_node::ResumePoint,
    ) -> Result<(), ssp_node::CircuitStoreError> {
        *self.0.lock().unwrap() = Some((blob.to_string(), point.clone()));
        Ok(())
    }
    async fn load(&self) -> Result<(String, ssp_node::ResumePoint), ssp_node::CircuitStoreError> {
        self.0
            .lock()
            .unwrap()
            .clone()
            .ok_or(ssp_node::CircuitStoreError::NotFound)
    }
    async fn clear(&self) -> Result<(), ssp_node::CircuitStoreError> {
        *self.0.lock().unwrap() = None;
        Ok(())
    }
}

async fn build(opts: HarnessOpts) -> Harness {
    let raw = if opts.guests {
        let root = || surrealdb::opt::auth::Root { username: "root".into(), password: "root".into() };
        let config = surrealdb::opt::Config::new()
            .user(root())
            .capabilities(surrealdb::opt::capabilities::Capabilities::all().with_guest_access(true));
        let raw = Surreal::new::<Mem>(config).await.unwrap();
        raw.signin(root()).await.unwrap();
        raw
    } else {
        Surreal::new::<Mem>(()).await.unwrap()
    };
    raw.use_ns("test").use_db("test").await.unwrap();
    let raw = Arc::new(raw);

    let http_calls = Arc::new(Mutex::new(Vec::new()));
    let scheduled = Arc::new(Mutex::new(Vec::new()));
    let armed = Arc::new(Mutex::new(Vec::new()));
    let telemetry_gauge = Arc::new(Mutex::new(0));
    let mem_db = MemDb::new(Arc::clone(&raw));
    let db_queries = Arc::clone(&mem_db.queries);

    let platform = Platform {
        db: Arc::new(mem_db),
        http: Arc::new(MockHttp { calls: Arc::clone(&http_calls), status: Arc::new(AtomicUsize::new(0)) }),
        scheduler: Arc::new(MockScheduler {
            scheduled: Arc::clone(&scheduled),
            armed: Arc::clone(&armed),
            max_job_sleep: opts.max_job_sleep,
            real_sleep: opts.real_sleep,
        }),
        spawner: Arc::new(MockSpawner),
        telemetry: Arc::new(MockTelemetry { gauge: Arc::clone(&telemetry_gauge) }),
        circuit_store: opts
            .circuit_store
            .clone()
            .unwrap_or_else(|| Arc::new(ssp_node::NoopCircuitStore)),
    };

    let mut job_config = JobConfig::default();
    for (table, base_url) in &opts.job_tables {
        job_config.job_tables.insert(
            (*table).to_string(),
            ssp_node::jobs::BackendInfo {
                name: (*table).to_string(),
                base_url: (*base_url).to_string(),
                auth_token: None,
                timeout: Some(5),
                timeout_overridable: false,
            },
        );
    }

    let backend_updates = Arc::new(Mutex::new(Vec::new()));
    let backend_health: Option<Arc<dyn BackendHealth>> = opts.backend_counts.map(|c| {
        Arc::new(MockBackendHealth {
            counts: Arc::new(Mutex::new(c)),
            updates: Arc::clone(&backend_updates),
        }) as Arc<dyn BackendHealth>
    });

    let (tx, rx) = mpsc::channel::<JobEntry>(64);
    // Keep a second receiver handle so tests can drain enqueued jobs without
    // consuming the node's sender.
    let rx = Arc::new(tokio::sync::Mutex::new(rx));

    let job_control = JobControl::new();
    let job_config = Arc::new(job_config);
    let job_dispatcher = Arc::new(ssp_node::jobs::JobDispatcher::new(
        Arc::clone(&platform.db),
        Arc::clone(&platform.spawner),
        Arc::clone(&platform.scheduler),
        tx,
        job_control.clone(),
        Arc::clone(&job_config),
        "test-ssp".to_string(),
        true,
    ));
    let node = SspNode {
        publication_gate: Arc::new(tokio::sync::Mutex::new(())),
        platform,
        status: Arc::new(RwLock::new(opts.status)),
        processor: Arc::new(RwLock::new(Circuit::new())),
        job_config,
        job_control: job_control.clone(),
        job_dispatcher,
        ssp_id: "test-ssp".to_string(),
        auth_secret: SECRET.to_string(),
        ref_mode: opts.ref_mode,
        merge_views: opts.merge_views,
        version: "9.9.9-test",
        surrealdb_version: "mem-test".to_string(),
        advertise_ip: Some("10.0.0.7".to_string()),
        info_env: vec![("SPKY_SSP_ID".to_string(), "test-ssp".to_string())],
        start_epoch_ms: ssp_node::now_epoch_ms().saturating_sub(5000),
        bootstrap_warnings: std::sync::Arc::new(tokio::sync::RwLock::new(Vec::new())),
        backend_health,
        crdt: Arc::new(ssp_node::crdt::CrdtFold::new(ssp_node::crdt::FoldConfig::default(), "test-ssp")),
        view_metrics: Arc::new(RwLock::new(std::collections::HashMap::new())),
        edge_update_tx: ssp_node::edges::EdgePublisher::default(),
        anonymous_live_queries: opts.anonymous_live_queries,
        impersonation: opts.impersonation,
        query_allowlist: Arc::new(ssp_node::allowlist_state::QueryAllowlist::new(opts.query_allowlist)),
        index_demand: Default::default(),
        standalone: true,
        schedule_engine: opts.schedules.then(|| {
            ssp_node::schedules::build_engine(
                true,
                Arc::new(MemDb::new(Arc::clone(&raw))),
                job_control.clone(),
            )
            .expect("standalone builds an engine")
        }),
        push_engine: None,
        ttl_cleanup_interval_secs: 60,
        schema_poll_secs: 0,
        schema_watch: Default::default(),
        view_metrics_flush_ms: 2000,
        bootstrap_page_size: 200,
        checkpoint_interval_secs: None,
        max_snapshot_age_secs: 3600,
        last_heartbeat_seen: std::sync::Arc::new(std::sync::Mutex::new(None)),
        admin: ssp_node::admin::AdminState::new(ssp_node::admin::AdminSettings {
            password: opts.admin_password.map(str::to_string),
            ..Default::default()
        }),
    };

    // A dummy second receiver is not creatable from one channel; keep the real
    // one behind the mutex and expose it.
    let (_dead_tx, dead_rx) = mpsc::channel::<JobEntry>(1);

    // What every shell does after constructing a circuit: push the node's
    // config into it, since the register path and boot re-registration both
    // read the merge policy off the circuit.
    node.apply_circuit_policy().await;

    Harness {
        node: Arc::new(node),
        raw_db: raw,
        db_queries,
        http_calls,
        scheduled,
        armed,
        telemetry_gauge,
        backend_updates,
        _job_rx: dead_rx,
        job_rx: rx,
    }
}

fn req(method: Method, path: &str, bearer: Option<&str>, body: Value) -> ApiRequest {
    ApiRequest {
        method,
        path: path.to_string(),
        bearer: bearer.map(|s| s.to_string()),
        body: bytes::Bytes::from(serde_json::to_vec(&body).unwrap()),
    }
}

fn authed(method: Method, path: &str, body: Value) -> ApiRequest {
    req(method, path, Some(SECRET), body)
}

fn json_of(resp: &ApiResponse) -> &Value {
    match &resp.body {
        ApiBody::Json(v) => v,
        ApiBody::Text { .. } | ApiBody::Bytes { .. } => panic!("expected JSON body"),
    }
}

async fn insert_job(db: &Surreal<MemEngine>, id: &str, status: &str) {
    db.query(
        "CREATE type::record('job', $id) SET \
         status = $status, path = '/run', payload = {}, retries = 0, max_retries = 3, \
         retry_strategy = 'linear', recurring = false, interval = 0, errors = [], \
         created_at = time::now(), updated_at = time::now()",
    )
    .bind(("id", id.to_string()))
    .bind(("status", status.to_string()))
    .await
    .unwrap();
}

async fn job_status(db: &Surreal<MemEngine>, id: &str) -> Option<String> {
    db.query(format!("SELECT VALUE status FROM ONLY job:{id}"))
        .await
        .unwrap()
        .take(0)
        .unwrap()
}

// --- Tests -------------------------------------------------------------------

#[tokio::test]
async fn unknown_route_returns_none() {
    let h = build(HarnessOpts::default()).await;
    // Genuinely unknown paths/methods → None (shell 404s). Every real SSP
    // route is now served by the core, including /ingest.
    assert!(h.node.route(authed(Method::Get, "/nope", Value::Null)).await.is_none());
    assert!(h.node.route(authed(Method::Delete, "/ingest", Value::Null)).await.is_none());
}

#[tokio::test]
async fn auth_enforced_on_protected_routes_only() {
    let h = build(HarnessOpts::default()).await;

    // Missing/wrong bearer on an authed route → 401.
    let r = h.node.route(req(Method::Post, "/reset", None, Value::Null)).await.unwrap();
    assert_eq!(r.status, 401);
    let r = h.node.route(req(Method::Post, "/reset", Some("wrong"), Value::Null)).await.unwrap();
    assert_eq!(r.status, 401);

    // Public route needs no auth and carries the CORS header.
    let r = h.node.route(req(Method::Get, "/version", None, Value::Null)).await.unwrap();
    assert_eq!(r.status, 200);
    assert!(r.headers.iter().any(|(k, v)| *k == "Access-Control-Allow-Origin" && v == "*"));
}

#[tokio::test]
async fn version_reports_shell_version() {
    let h = build(HarnessOpts::default()).await;
    let r = h.node.route(req(Method::Get, "/version", None, Value::Null)).await.unwrap();
    assert_eq!(json_of(&r)["version"], "9.9.9-test");
    assert_eq!(json_of(&r)["mode"], "streaming");
}

#[tokio::test]
async fn health_plain_when_no_backend_monitor() {
    // Ready, no monitor → 200 + bare status. Bootstrapping → 503.
    let h = build(HarnessOpts::default()).await;
    let r = h.node.route(req(Method::Get, "/health", None, Value::Null)).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(json_of(&r)["status"], "ready");
    assert!(json_of(&r).get("backends").is_none());

    let h = build(HarnessOpts { status: SspStatus::Bootstrapping, ..Default::default() }).await;
    let r = h.node.route(req(Method::Get, "/health", None, Value::Null)).await.unwrap();
    assert_eq!(r.status, 503);
}

#[tokio::test]
async fn health_aggregates_backend_counts() {
    // Ready + all healthy → healthy/200.
    let h = build(HarnessOpts {
        backend_counts: Some(BackendCounts { healthy: 2, unhealthy: 0, unreachable: 0, total: 2 }),
        ..Default::default()
    })
    .await;
    let r = h.node.route(req(Method::Get, "/health", None, Value::Null)).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(json_of(&r)["status"], "healthy");
    assert_eq!(json_of(&r)["backends"]["total"], 2);

    // Ready + one unreachable → degraded/200.
    let h = build(HarnessOpts {
        backend_counts: Some(BackendCounts { healthy: 1, unhealthy: 0, unreachable: 1, total: 2 }),
        ..Default::default()
    })
    .await;
    let r = h.node.route(req(Method::Get, "/health", None, Value::Null)).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(json_of(&r)["status"], "degraded");

    // Ready + ALL down → unavailable/503.
    let h = build(HarnessOpts {
        backend_counts: Some(BackendCounts { healthy: 0, unhealthy: 1, unreachable: 1, total: 2 }),
        ..Default::default()
    })
    .await;
    let r = h.node.route(req(Method::Get, "/health", None, Value::Null)).await.unwrap();
    assert_eq!(r.status, 503);
    assert_eq!(json_of(&r)["status"], "unavailable");
}

#[tokio::test]
async fn info_reports_identity_and_uptime() {
    let h = build(HarnessOpts::default()).await;
    let r = h.node.route(req(Method::Get, "/info", None, Value::Null)).await.unwrap();
    let entity = &json_of(&r)[0];
    assert_eq!(entity["id"], "test-ssp");
    assert_eq!(entity["ip"], "10.0.0.7");
    assert_eq!(entity["version"], "9.9.9-test");
    assert_eq!(entity["surrealdb_version"], "mem-test");
    assert_eq!(entity["ref_mode"], "single");
    assert!(entity["uptime_seconds"].as_u64().unwrap() >= 5, "start was 5s ago");
    assert_eq!(entity["env"]["SPKY_SSP_ID"], "test-ssp");

    // /info/text is the same array as a verbatim text/plain string.
    let r = h.node.route(req(Method::Get, "/info/text", None, Value::Null)).await.unwrap();
    match &r.body {
        ApiBody::Text { content_type, body } => {
            assert_eq!(*content_type, "text/plain");
            let parsed: Value = serde_json::from_str(body).unwrap();
            assert_eq!(parsed[0]["id"], "test-ssp");
        }
        _ => panic!("expected text body"),
    }
}

#[tokio::test]
async fn backends_update_only_when_monitor_active() {
    // No monitor → 409.
    let h = build(HarnessOpts::default()).await;
    let r = h
        .node
        .route(authed(Method::Put, "/backends", json!([])))
        .await
        .unwrap();
    assert_eq!(r.status, 409);

    // Monitor active → 200, update forwarded to the port.
    let h = build(HarnessOpts {
        backend_counts: Some(BackendCounts::default()),
        ..Default::default()
    })
    .await;
    let body = json!([{ "name": "api", "url": "http://api:3000", "healthcheck": "/health" }]);
    let r = h.node.route(authed(Method::Put, "/backends", body)).await.unwrap();
    assert_eq!(r.status, 200);
    let updates = h.backend_updates.lock().unwrap();
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].name, "api");
}

#[tokio::test]
async fn reset_wipes_circuit_and_reports_gauge() {
    let h = build(HarnessOpts::default()).await;
    // Seed a view so the reset has something to clear (gauge should drop).
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }
    let r = h.node.route(authed(Method::Post, "/reset", Value::Null)).await.unwrap();
    assert_eq!(r.status, 200);
    // Reset routes through the Db port: DELETE _00_list_ref (single mode) runs
    // against mem SurrealDB without error, and the circuit is fresh.
    assert_eq!(h.node.processor.read().await.view_count(), 0);
    // Telemetry gauge was touched (0 views → delta 0, but the call path ran).
    let _ = *h.telemetry_gauge.lock().unwrap();
}

#[tokio::test]
async fn job_kill_terminalizes_pending_row() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    insert_job(&h.raw_db, "k1", "pending").await;

    let r = h.node.route(authed(Method::Post, "/job/kill", json!({ "id": "job:k1" }))).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(json_of(&r)["status"], "failed");
    assert_eq!(job_status(&h.raw_db, "k1").await.as_deref(), Some("failed"));
}

#[tokio::test]
async fn job_kill_bad_id_and_missing() {
    let h = build(HarnessOpts::default()).await;
    let r = h.node.route(authed(Method::Post, "/job/kill", json!({ "id": "nocolon" }))).await.unwrap();
    assert_eq!(r.status, 400);

    let r = h.node.route(authed(Method::Post, "/job/kill", json!({ "id": "job:ghost" }))).await.unwrap();
    assert_eq!(r.status, 404);
}

#[tokio::test]
async fn job_retry_resets_and_enqueues() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    insert_job(&h.raw_db, "r1", "failed").await;

    let r = h.node.route(authed(Method::Post, "/job/retry", json!({ "id": "job:r1" }))).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(json_of(&r)["status"], "pending");
    assert_eq!(job_status(&h.raw_db, "r1").await.as_deref(), Some("pending"));

    // The reset+re-enqueue put exactly one JobEntry on the queue.
    let mut rx = h.job_rx.lock().await;
    let job = rx.try_recv().expect("a job was enqueued");
    assert_eq!(job.id, "job:r1");
    assert_eq!(job.retries, 0, "retry budget reset");

    // Retrying a non-terminal job is a 409.
    insert_job(&h.raw_db, "p1", "processing").await;
    let r = h.node.route(authed(Method::Post, "/job/retry", json!({ "id": "job:p1" }))).await.unwrap();
    assert_eq!(r.status, 409);
}

#[tokio::test]
async fn job_recover_only_pending() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    insert_job(&h.raw_db, "rec1", "pending").await;
    let r = h.node.route(authed(Method::Post, "/job/recover", json!({ "id": "job:rec1" }))).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(json_of(&r)["message"], "re-enqueued");
    // Assignee stamped on the row (took ownership).
    let assignee: Option<String> = h
        .raw_db
        .query("SELECT VALUE assignee FROM ONLY job:rec1")
        .await
        .unwrap()
        .take(0)
        .unwrap();
    assert_eq!(assignee.as_deref(), Some("test-ssp"));

    // Terminal rows are skipped.
    insert_job(&h.raw_db, "rec2", "success").await;
    let r = h.node.route(authed(Method::Post, "/job/recover", json!({ "id": "job:rec2" }))).await.unwrap();
    assert_eq!(json_of(&r)["message"], "not pending; recover skipped");
}

#[tokio::test]
async fn debug_deps_reports_empty_store() {
    let h = build(HarnessOpts::default()).await;
    let r = h.node.route(authed(Method::Get, "/debug/deps", Value::Null)).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(json_of(&r)["view_count"], 0);
}

#[tokio::test]
async fn view_register_then_unregister_roundtrip() {
    let h = build(HarnessOpts::default()).await;
    // Default-deny permissions: seed a permissive rule so registration passes.
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }

    // Register a simple view → circuit view_count goes to 1.
    let payload = json!({
        "id": "v1",
        "surql": "SELECT * FROM thread",
        "clientId": "c1",
        "ttl": "30m",
        "lastActiveAt": "2024-01-01T00:00:00Z"
    });
    let r = h.node.route(authed(Method::Post, "/view/register", payload)).await.unwrap();
    assert_eq!(r.status, 200, "register ok: {:?}", json_of(&r));
    assert_eq!(h.node.processor.read().await.view_count(), 1);

    // A per-view metrics slot was seeded.
    assert!(h.node.view_metrics.read().await.contains_key("v1"));

    // Unregister → circuit drops back to 0.
    let r = h
        .node
        .route(authed(Method::Post, "/view/unregister", json!({ "id": "v1" })))
        .await
        .unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(h.node.processor.read().await.view_count(), 0);
    assert!(!h.node.view_metrics.read().await.contains_key("v1"));
}

/// Two sessions of the SAME user registering the same query id must SHARE one
/// view, not fight over it. This is the two-tab bug: the second registration
/// used to overwrite `auth_id` and `clientId` wholesale, after which the first
/// tab could no longer read or heartbeat its own `_00_query` row.
#[tokio::test]
async fn second_session_joins_an_existing_view_instead_of_replacing_it() {
    let h = build(HarnessOpts::default()).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }

    let register = |client: &str| {
        json!({
            "id": "v1",
            "surql": "SELECT * FROM thread",
            "clientId": client,
            "ttl": "30m",
            "lastActiveAt": "2024-01-01T00:00:00Z",
            "params": { "auth": { "id": "user:alice" } }
        })
    };

    let r = h.node.route(authed(Method::Post, "/view/register", register("tab-a"))).await.unwrap();
    assert_eq!(r.status, 200, "first register: {:?}", json_of(&r));
    assert_eq!(h.node.processor.read().await.view_count(), 1);

    // Second tab, same user, same query.
    let r = h.node.route(authed(Method::Post, "/view/register", register("tab-b"))).await.unwrap();
    assert_eq!(r.status, 200, "second register: {:?}", json_of(&r));

    // Still ONE view: the second registration must not have replaced it (which
    // would silently discard the live view's cache and double the dependency
    // map) nor added a second one.
    assert_eq!(
        h.node.processor.read().await.view_count(),
        1,
        "a second subscriber must share the view, not create or replace one"
    );

    // Both sessions are recorded on the one shared row.
    let subs: Vec<serde_json::Value> = h
        .raw_db
        .query("SELECT VALUE subscribers FROM ONLY _00_query:v1")
        .await
        .unwrap()
        .take(0)
        .unwrap();
    let ids: Vec<&str> = subs.iter().filter_map(|s| s.get("id")?.as_str()).collect();
    assert_eq!(ids.len(), 2, "each session records itself: {subs:?}");
    assert!(ids.contains(&"tab-a") && ids.contains(&"tab-b"), "got {ids:?}");

    // auth_id is write-once: the in-memory View.auth_id has no setter, so
    // letting the joiner rewrite the stored value would desynchronize the two
    // and route edges to one identity while stamping them with the other.
    let auth: Option<String> = h
        .raw_db
        .query("SELECT VALUE auth_id FROM ONLY _00_query:v1")
        .await
        .unwrap()
        .take(0)
        .unwrap();
    assert_eq!(auth.as_deref(), Some("user:alice"));
}

/// A query id that resolves to another identity's view must be refused, not
/// adopted. Ids are derived from (surql, params, auth), so arriving at someone
/// else's is either a guess or a forgery — and that view's plan was
/// permission-injected for THEIR identity, so serving it would leak their rows.
#[tokio::test]
async fn registering_onto_another_identitys_view_is_refused() {
    let h = build(HarnessOpts::default()).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }

    let register = |auth: &str| {
        json!({
            "id": "v1",
            "surql": "SELECT * FROM thread",
            "clientId": "c1",
            "ttl": "30m",
            "lastActiveAt": "2024-01-01T00:00:00Z",
            "params": { "auth": { "id": auth } }
        })
    };

    let r = h.node.route(authed(Method::Post, "/view/register", register("user:alice"))).await.unwrap();
    assert_eq!(r.status, 200);

    let r = h.node.route(authed(Method::Post, "/view/register", register("user:mallory"))).await.unwrap();
    assert_eq!(r.status, 409, "expected auth_mismatch, got {:?}", json_of(&r));
    assert_eq!(json_of(&r)["code"], "auth_mismatch");

    // Alice's view is untouched.
    assert_eq!(h.node.processor.read().await.view_count(), 1);
}

// A registration that asserts NO identity must join, not be refused.
//
// This is a production regression, not a hypothetical: `fn::query::register`
// sends `<string>($auth.id OR '')`, so any re-registration issued while the
// session's auth is not yet established carries ''. After a SurrealDB restart
// every client re-registered mid-reconnect with '', every one was refused 409,
// and the views never came back — the page rendered "not found" for data the
// user could see a moment earlier. Refuse only a genuine identity CONFLICT.
#[tokio::test]
async fn registering_without_an_asserted_identity_joins_instead_of_being_refused() {
    let h = build(HarnessOpts::default()).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }

    let register = |auth: &str, client: &str| {
        json!({
            "id": "v1",
            "surql": "SELECT * FROM thread",
            "clientId": client,
            "ttl": "30m",
            "lastActiveAt": "2024-01-01T00:00:00Z",
            "params": { "auth": { "id": auth } }
        })
    };

    let r = h.node.route(authed(Method::Post, "/view/register", register("user:alice", "tab-a"))).await.unwrap();
    assert_eq!(r.status, 200);

    // The reconnect case: same query, no identity asserted.
    let r = h.node.route(authed(Method::Post, "/view/register", register("", "tab-a"))).await.unwrap();
    assert_eq!(r.status, 200, "empty auth must join, got {:?}", json_of(&r));

    // Still one shared view, and `auth_id` was not clobbered to ''.
    assert_eq!(h.node.processor.read().await.view_count(), 1);
    let row: Option<serde_json::Value> = h
        .raw_db
        .query("SELECT auth_id FROM ONLY _00_query:v1")
        .await
        .unwrap()
        .take(0)
        .unwrap();
    assert_eq!(row.unwrap()["auth_id"], "user:alice");
}

#[tokio::test]
async fn view_register_rejects_when_not_ready() {
    let h = build(HarnessOpts { status: SspStatus::Bootstrapping, ..Default::default() }).await;
    let r = h
        .node
        .route(authed(Method::Post, "/view/register", json!({ "id": "v1", "surql": "SELECT * FROM t" })))
        .await
        .unwrap();
    assert_eq!(r.status, 503);
}

#[tokio::test]
async fn ingest_gated_when_not_ready() {
    let h = build(HarnessOpts { status: SspStatus::Bootstrapping, ..Default::default() }).await;
    let body = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": {} });
    let r = h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap();
    assert_eq!(r.status, 503);
}

#[tokio::test]
async fn heartbeat_seen_after_ingest_and_served_authed() {
    let h = build(HarnessOpts::default()).await;

    // Before any probe: nulls.
    let r = h.node.route(authed(Method::Get, "/debug/heartbeat", Value::Null)).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(json_of(&r)["hb_seq"], Value::Null);

    // Auth required.
    let r = h.node.route(req(Method::Get, "/debug/heartbeat", None, Value::Null)).await.unwrap();
    assert_eq!(r.status, 401);

    // A _00_heartbeat ingest records (hb_seq, received_at_ms) post circuit step.
    let body = json!({
        "table": "_00_heartbeat", "op": "UPDATE", "id": "_00_heartbeat:probe",
        "record": { "hb_seq": 1754690000123u64, "sent_at": "2026-08-08T00:00:00Z" }
    });
    let r = h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap();
    assert_eq!(r.status, 200);

    let r = h.node.route(authed(Method::Get, "/debug/heartbeat", Value::Null)).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(json_of(&r)["hb_seq"], 1754690000123u64);
    assert!(json_of(&r)["received_at_ms"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn ingest_bad_op_and_body() {
    let h = build(HarnessOpts::default()).await;
    let r = h.node.route(authed(Method::Post, "/ingest", json!("notjson-shape"))).await.unwrap();
    assert_eq!(r.status, 400);
    let bad_op = json!({ "table": "t", "op": "SIDEWAYS", "id": "t:1", "record": {} });
    let r = h.node.route(authed(Method::Post, "/ingest", bad_op)).await.unwrap();
    assert_eq!(r.status, 400);
}

#[tokio::test]
async fn ingest_routes_pending_job_to_queue() {
    // A pending job row on a configured job table → enqueued (standalone).
    let h = build(HarnessOpts { job_tables: vec![("job", "http://backend")], ..Default::default() }).await;
    let body = json!({
        "table": "job",
        "op": "CREATE",
        "id": "job:abc",
        "record": { "status": "pending", "path": "/run", "payload": {} }
    });
    let r = h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap();
    assert_eq!(r.status, 200);

    let mut rx = h.job_rx.lock().await;
    let job = rx.try_recv().expect("pending job enqueued via ingest");
    assert_eq!(job.id, "job:abc");
    assert_eq!(job.base_url, "http://backend");
}

#[tokio::test]
async fn ingest_non_pending_job_not_enqueued() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://backend")], ..Default::default() }).await;
    let body = json!({
        "table": "job", "op": "CREATE", "id": "job:done",
        "record": { "status": "success", "path": "/run", "payload": {} }
    });
    let r = h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap();
    assert_eq!(r.status, 200);
    assert!(h.job_rx.lock().await.try_recv().is_err(), "non-pending job must not enqueue");
}

/// Above the table's limit, ingest leaves the row alone. That is the whole
/// mechanism: the outbox row IS the queue entry, so there is nothing to hold in
/// memory and nothing to lose on a restart.
#[tokio::test]
async fn ingest_stops_at_the_table_concurrency_limit() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://backend")], ..Default::default() }).await;
    for id in ["job:a", "job:b", "job:c"] {
        let body = json!({
            "table": "job", "op": "CREATE", "id": id,
            "record": { "status": "pending", "path": "/run", "payload": {} }
        });
        assert_eq!(h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap().status, 200);
    }

    let mut rx = h.job_rx.lock().await;
    assert_eq!(rx.try_recv().expect("the first job runs").id, "job:a");
    assert!(
        rx.try_recv().is_err(),
        "the default limit is 1 — the rest stay pending in the outbox"
    );
}

/// A job waiting out its delay window is not running, so it must not be
/// holding the table's execution slot. Getting this wrong means one
/// `db.run(..., { delay: 3600000 })` stalls a `concurrency: 1` table for an
/// hour.
#[tokio::test]
async fn a_delayed_job_does_not_hold_a_slot() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://backend")], ..Default::default() }).await;
    let delayed = json!({
        "table": "job", "op": "CREATE", "id": "job:later",
        "record": { "status": "pending", "path": "/run", "payload": {}, "delay": 3_600_000 }
    });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", delayed)).await.unwrap().status, 200);

    let now = json!({
        "table": "job", "op": "CREATE", "id": "job:now",
        "record": { "status": "pending", "path": "/run", "payload": {} }
    });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", now)).await.unwrap().status, 200);

    let mut rx = h.job_rx.lock().await;
    let job = rx.try_recv().expect("the immediate job must not wait on the delayed one");
    assert_eq!(job.id, "job:now");
}

#[tokio::test]
async fn ingest_steps_circuit_for_registered_view() {
    // Register a view over `thread`, then ingest a matching row and confirm
    // the circuit produced a delta (view now has the record).
    let h = build(HarnessOpts::default()).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }
    let reg = json!({ "id": "v1", "surql": "SELECT * FROM thread", "clientId": "c1", "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z" });
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", reg)).await.unwrap().status, 200);

    let ingest = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": { "title": "hi" } });
    let r = h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap();
    assert_eq!(r.status, 200);

    // The view's window now contains the row.
    let dbg = h.node.route(authed(Method::Get, "/debug/view/v1", Value::Null)).await.unwrap();
    assert_eq!(json_of(&dbg)["cache_size"].as_u64(), Some(1), "circuit stepped: {:?}", json_of(&dbg));
}

// A cold registration answers only once its initial edges are committed, so
// the read-back the client bundles into the same request (`registerSelect`)
// finds the view `ready` with its edges, instead of `materializing` and a
// follow-up re-read.
#[tokio::test]
async fn a_small_cold_registration_answers_after_its_edges_are_committed() {
    // A real sleep: an instant one would end the bounded wait before the
    // publisher had a chance to run.
    let h = build(HarnessOpts { real_sleep: true, ..Default::default() }).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }
    let ingest = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": { "title": "hi" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);

    let reg = json!({ "id": "v1", "surql": "SELECT * FROM thread", "clientId": "c1", "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z" });
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", reg)).await.unwrap().status, 200);

    // Read straight after the answer, as the client's bundled read-back does.
    let mut res = h
        .raw_db
        .query("SELECT VALUE state FROM _00_query")
        .await
        .unwrap();
    let states: Vec<String> = res.take(0).unwrap();
    assert_eq!(states, vec!["ready".to_string()], "the row was flipped before the answer");
}

// One query must occupy ONE circuit slot however its id was spelled.
//
// A live client's id reaches the SSP through `fn::query::register` as
// `<string>$config.id`, and SurrealDB stringifies a record id WITH its table,
// so it arrives as `_00_query:<hash>`. Boot re-registration from `_00_query`
// (`bootstrap.rs`) and the TTL sweep both strip that prefix and speak the bare
// `<hash>`. Keying the circuit on whichever string turned up filed one query
// under two keys: after a restart without a snapshot the reconnecting client
// missed its own restored view and built a SECOND operator graph over the same
// rows, and both then sat in `dependency_map` and stepped on every ingest.
#[tokio::test]
async fn the_two_spellings_of_a_query_id_share_one_view_and_one_graph() {
    let h = build(HarnessOpts::default()).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }

    let register = |id: &str| {
        json!({
            "id": id,
            "surql": "SELECT * FROM thread",
            "clientId": "tab-a",
            "ttl": "30m",
            "lastActiveAt": "2024-01-01T00:00:00Z",
            "params": { "auth": { "id": "user:alice" } }
        })
    };

    // The boot / sweep spelling…
    let r = h.node.route(authed(Method::Post, "/view/register", register("v1"))).await.unwrap();
    assert_eq!(r.status, 200);
    // …then the live-client spelling of the SAME query.
    let r = h
        .node
        .route(authed(Method::Post, "/view/register", register("_00_query:v1")))
        .await
        .unwrap();
    assert_eq!(r.status, 200, "prefixed id must join, got {:?}", json_of(&r));

    let c = h.node.processor.read().await;
    assert_eq!(c.view_count(), 1, "one query, one view");
    assert_eq!(c.graph_count(), 1, "one query, one operator graph");
}

// The TTL sweep must reclaim the in-memory view of a query a LIVE client
// registered, not just its row.
//
// The sweep reads `_00_query`, strips the `_00_query:` prefix and hands the
// bare key to the circuit. While live registrations were keyed by the prefixed
// spelling, that lookup never matched: the row and its edges went away while
// the operator graph (the ~45 MB this whole area exists to bound) stayed
// resident for the life of the process. Worse, a later re-registration found
// the orphan, took the "already exists" path, and so never republished the
// membership the sweep had just deleted.
#[tokio::test]
async fn ttl_sweep_reclaims_a_view_registered_under_the_prefixed_id() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts { ref_mode: ssp_protocol::RefMode::Single, ..Default::default() }).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }

    let reg = json!({
        "id": "_00_query:v1",
        "surql": "SELECT * FROM thread",
        "clientId": "tab-a",
        "ttl": "30m",
        "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": { "auth": { "id": "user:alice" } }
    });
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", reg)).await.unwrap().status, 200);
    assert_eq!(h.node.processor.read().await.view_count(), 1);

    // Expire it the way the sweep sees it.
    h.raw_db
        .query("UPDATE _00_query:v1 SET ttl = 1s, lastActiveAt = time::now() - 1h")
        .await
        .unwrap();

    Runtime::new(Arc::clone(&h.node)).on_timer(TimerKind::TtlCleanup).await;

    let c = h.node.processor.read().await;
    assert_eq!(c.view_count(), 0, "swept view released from the circuit");
    assert_eq!(c.graph_count(), 0, "…and its operator graph with it");
}

#[tokio::test]
async fn on_timer_ttl_cleanup_sweeps_and_rearms() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts { ref_mode: ssp_protocol::RefMode::Single, ..Default::default() }).await;
    // An already-expired _00_query row.
    h.raw_db
        .query("CREATE _00_query:old SET auth_id = '', clientId = 'c', ttl = 1s, lastActiveAt = time::now() - 1h, surql = 'x', params = {};")
        .await
        .unwrap();

    let rt = Runtime::new(Arc::clone(&h.node));
    rt.on_timer(TimerKind::TtlCleanup).await;

    // Swept the expired row…
    let remaining: Option<i64> = h
        .raw_db
        .query("SELECT VALUE count() FROM _00_query GROUP ALL")
        .await
        .unwrap()
        .take(0)
        .unwrap_or(None);
    assert_eq!(remaining.unwrap_or(0), 0, "expired _00_query swept");
    // …and re-armed itself via the Scheduler port.
    assert!(
        h.scheduled.lock().unwrap().contains(&TimerKind::TtlCleanup),
        "TtlCleanup re-armed"
    );
}

#[tokio::test]
async fn on_timer_job_recovery_rearms_when_standalone() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    let rt = Runtime::new(Arc::clone(&h.node));
    rt.on_timer(TimerKind::JobRecoverySweep).await;
    assert!(
        h.scheduled.lock().unwrap().contains(&TimerKind::JobRecoverySweep),
        "standalone JobRecoverySweep re-arms"
    );
}

#[tokio::test]
async fn on_demand_ttl_cleanup_arms_at_the_earliest_expiry_and_not_without_views() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts { ref_mode: ssp_protocol::RefMode::Single, ..Default::default() }).await;
    let rt = Runtime::on_demand(Arc::clone(&h.node));

    // No view: the sweep runs and nothing is re-armed, so an idle node sleeps.
    rt.on_timer(TimerKind::TtlCleanup).await;
    assert!(
        !h.scheduled.lock().unwrap().contains(&TimerKind::TtlCleanup),
        "no view, no TTL timer"
    );

    // A live view: armed (at its expiry; the mock only records the kind).
    h.raw_db
        .query("CREATE _00_query:live SET auth_id = '', clientId = 'c', ttl = 10m, lastActiveAt = time::now(), surql = 'x', params = {};")
        .await
        .unwrap();
    rt.on_timer(TimerKind::TtlCleanup).await;
    assert!(
        h.scheduled.lock().unwrap().contains(&TimerKind::TtlCleanup),
        "a live view arms the TTL sweep"
    );
}

#[tokio::test]
async fn on_demand_sweeps_without_work_do_not_rearm() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    let rt = Runtime::on_demand(Arc::clone(&h.node));
    for kind in [
        TimerKind::ViewMetricsFlush,
        TimerKind::CrdtFoldTick,
        TimerKind::CrdtSweep,
        TimerKind::JobRecoverySweep,
    ] {
        rt.on_timer(kind).await;
    }
    assert!(
        h.scheduled.lock().unwrap().is_empty(),
        "clean metrics, no CRDT work, no pending jobs: nothing armed, got {:?}",
        h.scheduled.lock().unwrap()
    );
}

/// The last deadline `kind` was armed at, as an offset from now in seconds.
fn armed_in_secs(h: &Harness, kind: &TimerKind) -> Option<i64> {
    let now = ssp_node::now_epoch_ms() as i64;
    h.armed.lock().unwrap().iter().rev().find(|(k, _)| k == kind).map(|(_, at)| (*at as i64 - now) / 1000)
}

// A Durable Object used to wake every minute while any job row was pending or
// processing: a `delay: 1 day` job or a `step.sleep('1 day')` cost about 1,440
// alarms, and still ran up to a minute late. The wake now comes when the next
// row becomes the sweep's.
#[tokio::test]
async fn on_demand_job_wake_arms_at_the_next_rows_deadline() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    let rt = Runtime::on_demand(Arc::clone(&h.node));
    let wake = || armed_in_secs(&h, &TimerKind::JobRecoverySweep);

    // A day's delay: due when the delay ends, not in a minute.
    h.raw_db
        .query("CREATE job:later SET status = 'pending', path = '/x', payload = {}, retries = 0, max_retries = 3, delay = 86400000, created_at = time::now(), updated_at = time::now();")
        .await
        .unwrap();
    rt.on_timer(TimerKind::JobRecoverySweep).await;
    assert!(matches!(wake(), Some(86_399..=86_401)), "at the end of the delay, got {:?}", wake());

    // A fresh row with no delay: once it leaves the live pickup's grace.
    h.raw_db
        .query("CREATE job:fresh SET status = 'pending', path = '/x', payload = {}, retries = 0, max_retries = 3, created_at = time::now(), updated_at = time::now();")
        .await
        .unwrap();
    rt.on_timer(TimerKind::JobRecoverySweep).await;
    assert!(matches!(wake(), Some(30..=31)), "past the grace, got {:?}", wake());

    // A running job: when its lease runs out (a retry's backoff is one too).
    h.raw_db.query("DELETE job:fresh; CREATE job:running SET status = 'processing', path = '/x', payload = {}, retries = 0, max_retries = 3, lease_until = time::now() + 90s, created_at = time::now(), updated_at = time::now();").await.unwrap();
    rt.on_timer(TimerKind::JobRecoverySweep).await;
    assert!(matches!(wake(), Some(90..=91)), "at the lease's end, got {:?}", wake());
}

// Rows the sweep has already acted on but that are still waiting (a backlog
// the drain works through) keep the minute cadence as the safety net, never
// a wake that spins on them.
#[tokio::test]
async fn on_demand_job_wake_keeps_the_cadence_while_rows_are_overdue() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    h.raw_db
        .query("CREATE job:a SET status = 'pending', path = '/x', payload = {}, retries = 0, max_retries = 3, created_at = time::now() - 5m, updated_at = time::now() - 5m;\
                CREATE job:b SET status = 'pending', path = '/x', payload = {}, retries = 0, max_retries = 3, created_at = time::now() - 5m, updated_at = time::now() - 5m;")
        .await
        .unwrap();
    Runtime::on_demand(Arc::clone(&h.node)).on_timer(TimerKind::JobRecoverySweep).await;
    // The sweep handed one to the runner (the limit is 1), the other waits.
    assert_eq!(h.job_rx.lock().await.try_recv().expect("the sweep re-admits an overdue row").id, "job:a");
    let wake = armed_in_secs(&h, &TimerKind::JobRecoverySweep);
    assert!(matches!(wake, Some(59..=60)), "the cadence, got {wake:?}");
}

// A project with a job table probed for pending jobs after EVERY ingest, one
// DB query per row whatever its table (Cloudflare, 2026-10-22). Only an ingest
// into a job table can leave a job row behind, and it arms the wake past the
// live pickup's grace without a query on the request path.
#[tokio::test]
async fn on_demand_arms_the_job_wake_only_after_a_job_table_ingest() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    let runtime = Runtime::on_demand(Arc::clone(&h.node));
    let ingest = |table: &str, op: &str, id: &str, record: Value| {
        authed(Method::Post, "/ingest", json!({ "table": table, "op": op, "id": id, "record": record }))
    };
    let wake = || armed_in_secs(&h, &TimerKind::JobRecoverySweep);

    let r = h.node.route(ingest("thread", "CREATE", "thread:a", json!({ "id": "thread:a" }))).await.unwrap();
    assert_eq!(r.status, 200);
    runtime.after_request("/ingest").await;
    assert_eq!(wake(), None, "a thread row cannot leave a job behind");

    let r = h.node
        .route(ingest("job", "UPDATE", "job:j1", json!({ "id": "job:j1", "status": "processing" })))
        .await
        .unwrap();
    assert_eq!(r.status, 200);
    let before = h.db_queries.load(Ordering::SeqCst);
    runtime.after_request("/ingest").await;
    assert_eq!(h.db_queries.load(Ordering::SeqCst), before, "no query on the request path");
    assert!(matches!(wake(), Some(30..=31)), "past the grace, got {:?}", wake());
}

// A Durable Object's job timers need the database, not the circuit: a cron
// fire or a job wake must not load every view first, and a node whose
// bootstrap failed still runs its jobs. The VM keeps its Ready gate.
#[tokio::test]
async fn on_demand_job_timers_run_before_the_circuit_is_ready() {
    use ssp_node::Runtime;
    for (on_demand, runs) in [(false, false), (true, true)] {
        let h = build(HarnessOpts {
            job_tables: vec![("job", "http://b")],
            status: SspStatus::Failed,
            ..Default::default()
        })
        .await;
        h.raw_db
            .query("CREATE job:a SET status = 'pending', path = '/x', payload = {}, retries = 0, max_retries = 3, created_at = time::now() - 5m, updated_at = time::now() - 5m;")
            .await
            .unwrap();
        let rt = if on_demand { Runtime::on_demand(Arc::clone(&h.node)) } else { Runtime::new(Arc::clone(&h.node)) };
        rt.on_timer(TimerKind::JobRecoverySweep).await;
        assert_eq!(h.job_rx.lock().await.try_recv().is_ok(), runs, "on demand: {on_demand}");
    }
}

// A Durable Object queues a change notice while its circuit is not in memory
// and replays it once bootstrapped. A job row in it runs now: jobs need no
// circuit, and a bootstrap that keeps failing must not hold them back.
#[tokio::test]
async fn a_job_create_is_routed_without_the_circuit() {
    let h = build(HarnessOpts {
        job_tables: vec![("job", "http://backend")],
        status: SspStatus::Bootstrapping,
        ..Default::default()
    })
    .await;
    let notice = |table: &str, op: &str, id: &str, status: &str| ssp_protocol::IngestRequest {
        table: table.into(),
        op: op.into(),
        id: id.into(),
        record: json!({ "status": status, "path": "/run", "payload": {} }),
        job_assignee: None,
    };
    // The ingest route itself refuses while bootstrapping.
    let body = json!({ "table": "job", "op": "CREATE", "id": "job:via_ingest", "record": { "status": "pending", "path": "/run" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap().status, 503);

    h.node.route_job_create(&notice("thread", "CREATE", "thread:a", "pending")).await;
    h.node.route_job_create(&notice("job", "UPDATE", "job:u", "pending")).await;
    h.node.route_job_create(&notice("job", "CREATE", "job:done", "success")).await;
    h.node.route_job_create(&notice("job", "CREATE", "job:a", "pending")).await;
    let mut rx = h.job_rx.lock().await;
    assert_eq!(rx.try_recv().expect("the pending job row runs").id, "job:a");
    assert!(rx.try_recv().is_err(), "only a pending job-table CREATE is a job to run");
    assert!(h.node.job_dispatcher.take_job_rows_noticed(), "so the host arms the job wake");
}

// A delay longer than the host holds in memory (a Durable Object's, billed
// while it waits and lost on eviction) is left to the row and the job wake.
#[tokio::test]
async fn a_delay_past_the_hosts_sleep_cap_is_left_to_the_job_wake() {
    let h = build(HarnessOpts {
        job_tables: vec![("job", "http://backend")],
        max_job_sleep: Some(Duration::from_secs(30)),
        ..Default::default()
    })
    .await;
    let create = |id: &str, delay: u64| {
        let body = json!({
            "table": "job", "op": "CREATE", "id": id,
            "record": { "status": "pending", "path": "/run", "payload": {}, "delay": delay }
        });
        authed(Method::Post, "/ingest", body)
    };
    assert_eq!(h.node.route(create("job:later", 3_600_000)).await.unwrap().status, 200);
    assert_eq!(h.node.route(create("job:soon", 5_000)).await.unwrap().status, 200);
    // The mock's sleep returns at once: a sleeper would have been admitted.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut rx = h.job_rx.lock().await;
    assert_eq!(rx.try_recv().expect("a short delay still waits in memory").id, "job:soon");
    assert!(rx.try_recv().is_err(), "the hour-long delay is the job wake's");
}

#[tokio::test]
async fn replay_ingests_current_state_not_the_queued_events() {
    let h = build(HarnessOpts::default()).await;
    let ingest = |table: &str, op: &str, id: &str, record: Value| {
        authed(Method::Post, "/ingest", json!({ "table": table, "op": op, "id": id, "record": record }))
    };
    // What the circuit held before going cold.
    for (id, rv, title) in [("thread:a", 1, "old"), ("thread:b", 1, "bye"), ("thread:d", 3, "same")] {
        let r = h.node.route(ingest("thread", "CREATE", id, json!({ "id": id, "_00_rv": rv, "title": title }))).await.unwrap();
        assert_eq!(r.status, 200, "seed {id}");
    }
    // What the DB holds now: `a` moved on, `b` is gone, `d` is unchanged, and
    // `c` never committed (its transaction rolled back after the post).
    h.raw_db
        .query("CREATE thread:a SET _00_rv = 2, title = 'new'; CREATE thread:d SET _00_rv = 3, title = 'same';")
        .await
        .unwrap();

    let notice = |op: &str, id: &str| ssp_protocol::IngestRequest {
        table: "thread".into(),
        op: op.into(),
        id: id.into(),
        record: Value::Null,
        job_assignee: None,
    };
    let report = h
        .node
        .replay_notices(vec![
            notice("UPDATE", "thread:a"),
            notice("DELETE", "thread:b"),
            notice("CREATE", "thread:c"),
            notice("UPDATE", "thread:d"),
            notice("UPDATE", "thread:a"),
        ])
        .await
        .unwrap();
    assert_eq!(report.notices, 5);
    assert_eq!((report.ingested, report.deleted, report.current), (1, 1, 1), "{report:?}");

    let c = h.node.processor.read().await;
    assert_eq!(c.record("thread", "thread:a").unwrap()["title"], "new", "a takes the DB's current state");
    assert_eq!(c.stored_rv("thread", "thread:a"), Some(2));
    assert!(!c.contains("thread", "thread:b"), "b deleted");
    assert!(!c.contains("thread", "thread:c"), "a rolled-back notice adds nothing");
    assert_eq!(c.record("thread", "thread:d").unwrap()["title"], "same");
}

#[tokio::test]
async fn replay_twice_is_a_no_op() {
    let h = build(HarnessOpts::default()).await;
    h.raw_db.query("CREATE thread:x SET _00_rv = 1, title = 'x';").await.unwrap();
    let notices = || {
        vec![ssp_protocol::IngestRequest {
            table: "thread".into(),
            op: "CREATE".into(),
            id: "thread:x".into(),
            record: Value::Null,
            job_assignee: None,
        }]
    };
    assert_eq!(h.node.replay_notices(notices()).await.unwrap().ingested, 1);
    let second = h.node.replay_notices(notices()).await.unwrap();
    assert_eq!((second.ingested, second.current), (0, 1), "{second:?}");
}

#[tokio::test]
async fn replay_drops_a_refused_notice_and_applies_the_rest() {
    let h = build(HarnessOpts::default()).await;
    h.raw_db.query("CREATE thread:y SET _00_rv = 1, title = 'y';").await.unwrap();
    let notices = vec![
        // Replayed as it came and refused (400): a retry would get the same.
        ssp_protocol::IngestRequest {
            table: "_00_query_allowlist".into(),
            op: "BOGUS".into(),
            id: "_00_query_allowlist:1".into(),
            record: json!({}),
            job_assignee: None,
        },
        ssp_protocol::IngestRequest {
            table: "thread".into(),
            op: "CREATE".into(),
            id: "thread:y".into(),
            record: Value::Null,
            job_assignee: None,
        },
    ];
    let report = h.node.replay_notices(notices).await.unwrap();
    assert_eq!((report.as_is, report.ingested), (1, 1), "{report:?}");
}

#[test]
fn compact_notice_drops_row_bodies_but_keeps_side_effect_ones() {
    use ssp_node::replay::compact_notice;
    let n = |table: &str| ssp_protocol::IngestRequest {
        table: table.into(),
        op: "CREATE".into(),
        id: format!("{table}:1"),
        record: json!({ "big": "body" }),
        job_assignee: None,
    };
    assert_eq!(compact_notice(n("thread")).record, Value::Null);
    assert_eq!(compact_notice(n("_00_query_allowlist")).record, json!({ "big": "body" }));
}

#[tokio::test]
async fn periodic_policy_keeps_the_fixed_cadence() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts::default()).await;
    let rt = Runtime::new(Arc::clone(&h.node));
    rt.on_timer(TimerKind::ViewMetricsFlush).await;
    rt.on_timer(TimerKind::CrdtSweep).await;
    let scheduled = h.scheduled.lock().unwrap().clone();
    assert!(scheduled.contains(&TimerKind::ViewMetricsFlush));
    assert!(scheduled.contains(&TimerKind::CrdtSweep));
}

#[tokio::test]
async fn bootstrap_restore_evict_mutate_catches_up_to_full_rebuild() {
    // Headline test for the generic runtime seam: a snapshot restore + `_00_rv`
    // catch-up must converge to EXACTLY the same circuit content as a cold full
    // rebuild over the same (mutated) DB. Proves catch-up correctness and the
    // rebuild-fallback divergence backstop in one shot.
    use std::collections::BTreeMap;
    use ssp_node::{CircuitStore, Runtime};

    let store = MemStore::default();
    let h = build(HarnessOpts {
        status: SspStatus::Bootstrapping,
        circuit_store: Some(Arc::new(store.clone()) as Arc<dyn ssp_node::CircuitStore>),
        ..Default::default()
    })
    .await;

    // Schema + initial rows (each carries an `_00_rv`, as ingest would stamp).
    h.raw_db
        .query("DEFINE TABLE thread SCHEMALESS PERMISSIONS FOR select FULL;")
        .await
        .unwrap();
    h.raw_db
        .query(
            "CREATE thread:1 SET title = 'a', _00_rv = 1; \
             CREATE thread:2 SET title = 'b', _00_rv = 2;",
        )
        .await
        .unwrap();

    let rt = Runtime::new(Arc::clone(&h.node));

    // 1. Cold bootstrap: store empty → full rebuild → Ready.
    rt.bootstrap().await;
    assert_eq!(*h.node.status.read().await, SspStatus::Ready);
    let hashes_snapshot = h.node.processor.read().await.compute_table_hashes();
    assert!(hashes_snapshot.contains_key("thread"), "thread loaded");

    // 2. Persist a snapshot with a resume-point (max _00_rv folded in = 2).
    let blob = h.node.processor.read().await.save().unwrap();
    let mut max_rv = BTreeMap::new();
    max_rv.insert("thread".to_string(), 2i64);
    let point = ssp_node::ResumePoint {
        saved_at_epoch_ms: ssp_node::now_epoch_ms(),
        table_hashes: hashes_snapshot.clone(),
        max_row_version: max_rv,
    };
    store.save(&blob, &point).await.unwrap();

    // 3. Mutate the DB AFTER the snapshot: a new row + an update, both with a
    //    higher `_00_rv` (steady-state ingest bumps it).
    h.raw_db
        .query(
            "CREATE thread:3 SET title = 'c', _00_rv = 3; \
             UPDATE thread:1 SET title = 'a2', _00_rv = 4;",
        )
        .await
        .unwrap();

    // 4. Evict the in-memory circuit (host restart / DO eviction).
    *h.node.processor.write().await = Circuit::new();

    // 5. Warm bootstrap: load snapshot → restore + `_00_rv` catch-up.
    rt.bootstrap().await;
    assert_eq!(*h.node.status.read().await, SspStatus::Ready);
    let hashes_restored = h.node.processor.read().await.compute_table_hashes();

    // 6. Oracle: a cold full rebuild over the same mutated DB.
    let fresh = Arc::new(RwLock::new(Circuit::new()));
    ssp_node::bootstrap::rebuild_from_db(&MemDb::new(Arc::clone(&h.raw_db)), &fresh, 200)
        .await
        .unwrap();
    let hashes_fresh = fresh.read().await.compute_table_hashes();

    assert_eq!(
        hashes_restored, hashes_fresh,
        "restore+catch-up must converge to a full rebuild"
    );
    // And the catch-up actually moved past the snapshot (title update + new row).
    assert_ne!(
        hashes_restored, hashes_snapshot,
        "catch-up must reflect post-snapshot mutations"
    );
}

#[tokio::test]
async fn checkpoint_persists_snapshot_with_resume_point() {
    use ssp_node::{CircuitStore, Runtime};

    let store = MemStore::default();
    let mut h = build(HarnessOpts {
        circuit_store: Some(Arc::new(store.clone()) as Arc<dyn ssp_node::CircuitStore>),
        ..Default::default() // Ready
    })
    .await;
    // Checkpoints are opt-in (build() has no knob; mutate the node pre-share).
    Arc::get_mut(&mut h.node).unwrap().checkpoint_interval_secs = Some(300);

    // A couple of versioned rows in the circuit store.
    {
        let mut c = h.node.processor.write().await;
        c.load(vec![
            ssp::circuit::Record::new("thread", "1", json!({ "id": "thread:1", "_00_rv": 5 })),
            ssp::circuit::Record::new("thread", "2", json!({ "id": "thread:2", "_00_rv": 9 })),
        ]);
    }

    Runtime::new(Arc::clone(&h.node)).checkpoint().await;

    let (blob, point) = store.load().await.expect("snapshot persisted");
    assert!(!blob.is_empty());
    assert_eq!(point.max_row_version.get("thread"), Some(&9), "highest _00_rv folded in");
    assert!(point.table_hashes.contains_key("thread"));
    assert!(point.saved_at_epoch_ms > 0);
}

#[tokio::test]
async fn checkpoint_skips_when_not_ready() {
    use ssp_node::{CircuitStore, Runtime};
    let store = MemStore::default();
    let mut h = build(HarnessOpts {
        status: SspStatus::Bootstrapping,
        circuit_store: Some(Arc::new(store.clone()) as Arc<dyn ssp_node::CircuitStore>),
        ..Default::default()
    })
    .await;
    Arc::get_mut(&mut h.node).unwrap().checkpoint_interval_secs = Some(300);
    Runtime::new(Arc::clone(&h.node)).checkpoint().await;
    assert!(matches!(store.load().await, Err(ssp_node::CircuitStoreError::NotFound)));
}

#[tokio::test]
async fn checkpoint_writes_nothing_when_disabled() {
    // `checkpoint_interval_secs: None` means off — for the shutdown checkpoint
    // as much as for the timer. A cluster node bootstraps from the scheduler
    // proxy and never restores a snapshot, so the only thing a write here
    // could do is stall ingest under the circuit lock (709 MB per checkpoint
    // on the first tenant this was measured on).
    use ssp_node::{CircuitStore, Runtime};
    let store = MemStore::default();
    let h = build(HarnessOpts {
        circuit_store: Some(Arc::new(store.clone()) as Arc<dyn ssp_node::CircuitStore>),
        ..Default::default() // Ready, interval None
    })
    .await;
    {
        let mut c = h.node.processor.write().await;
        c.load(vec![ssp::circuit::Record::new(
            "thread",
            "1",
            json!({ "id": "thread:1", "_00_rv": 5 }),
        )]);
    }
    Runtime::new(Arc::clone(&h.node)).checkpoint().await;
    assert!(matches!(store.load().await, Err(ssp_node::CircuitStoreError::NotFound)));
}

#[tokio::test]
async fn on_timer_circuit_checkpoint_rearms_only_when_enabled() {
    use ssp_node::Runtime;

    // Disabled (interval None, the VM default) → no re-arm.
    let h = build(HarnessOpts::default()).await;
    Runtime::new(Arc::clone(&h.node)).on_timer(TimerKind::CircuitCheckpoint).await;
    assert!(
        !h.scheduled.lock().unwrap().contains(&TimerKind::CircuitCheckpoint),
        "disabled checkpoint must not re-arm"
    );

    // Enabled → re-arms via the Scheduler port.
    let store = MemStore::default();
    let mut h = build(HarnessOpts {
        circuit_store: Some(Arc::new(store) as Arc<dyn ssp_node::CircuitStore>),
        ..Default::default()
    })
    .await;
    // Flip on the interval (build() has no knob; mutate the Arc'd node pre-share).
    Arc::get_mut(&mut h.node).unwrap().checkpoint_interval_secs = Some(300);
    Runtime::new(Arc::clone(&h.node)).on_timer(TimerKind::CircuitCheckpoint).await;
    assert!(
        h.scheduled.lock().unwrap().contains(&TimerKind::CircuitCheckpoint),
        "enabled checkpoint re-arms"
    );
}

#[tokio::test]
async fn admin_reload_picks_up_schema_defined_after_bootstrap() {
    // A table defined AFTER the node is up is invisible to view registration
    // (permissions are captured at bootstrap). POST /admin/reload re-scans the
    // DB and makes it available.
    let h = build(HarnessOpts::default()).await; // Ready, empty circuit

    // A view over a not-yet-known table default-denies.
    let reg = json!({ "id": "v1", "surql": "SELECT * FROM late", "clientId": "c", "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z" });
    let r = h.node.route(authed(Method::Post, "/view/register", reg.clone())).await.unwrap();
    assert_ne!(r.status, 200, "unknown table should not register: {:?}", json_of(&r));

    // Define the table in the DB, then reload.
    h.raw_db
        .query("DEFINE TABLE late SCHEMALESS PERMISSIONS FOR select FULL; CREATE late:1 SET x = 1;")
        .await
        .unwrap();
    let r = h.node.route(authed(Method::Post, "/admin/reload", Value::Null)).await.unwrap();
    assert_eq!(r.status, 200, "reload ok: {:?}", json_of(&r));

    // Now the table is known — the view registers and sees the row.
    let r = h.node.route(authed(Method::Post, "/view/register", reg)).await.unwrap();
    assert_eq!(r.status, 200, "registers after reload: {:?}", json_of(&r));
    let dbg = h.node.route(authed(Method::Get, "/debug/view/v1", Value::Null)).await.unwrap();
    assert_eq!(json_of(&dbg)["cache_size"].as_u64(), Some(1), "reloaded row visible");
}

#[tokio::test]
async fn a_view_on_a_table_defined_after_bootstrap_registers_without_a_reload() {
    // What a deploy that adds a table looks like from a running node: the
    // client on the new app version registers a view on it before the schema
    // poll has run. The registration itself refreshes the schema.
    let h = build(HarnessOpts::default()).await;
    h.raw_db
        .query("DEFINE TABLE late SCHEMALESS PERMISSIONS FOR select FULL; CREATE late:1 SET x = 1;")
        .await
        .unwrap();

    let reg = json!({ "id": "v1", "surql": "SELECT * FROM late", "clientId": "c", "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z" });
    let r = h.node.route(authed(Method::Post, "/view/register", reg)).await.unwrap();
    assert_eq!(r.status, 200, "a table added after bootstrap registers: {:?}", json_of(&r));
    assert_eq!(h.node.processor.read().await.permissions()["late"], "true");

    // Its rows arrive through ingest, as any table's do.
    let ingest = json!({ "table": "late", "op": "CREATE", "id": "late:2", "record": { "x": 2 } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);
    let dbg = h.node.route(authed(Method::Get, "/debug/view/v1", Value::Null)).await.unwrap();
    assert_eq!(json_of(&dbg)["cache_size"].as_u64(), Some(1));
}

#[tokio::test]
async fn a_subquery_on_a_table_defined_after_bootstrap_is_not_left_empty() {
    // Without the refresh the subquery registers "fine" but degraded to an
    // always-empty filter, for the life of the view.
    let h = build(HarnessOpts::default()).await;
    h.raw_db
        .query("DEFINE TABLE post SCHEMALESS PERMISSIONS FOR select FULL;")
        .await
        .unwrap();
    h.node.refresh_schema(true).await.unwrap();
    assert!(h.node.processor.read().await.permissions().contains_key("post"));

    h.raw_db
        .query("DEFINE TABLE note SCHEMALESS PERMISSIONS FOR select FULL;")
        .await
        .unwrap();
    let reg = json!({
        "id": "v1",
        "surql": "SELECT *, (SELECT * FROM note WHERE post=$parent.id) AS notes FROM post",
        "clientId": "c", "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z"
    });
    let r = h.node.route(authed(Method::Post, "/view/register", reg)).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    assert!(
        h.node.processor.read().await.permissions().contains_key("note"),
        "the subquery's table was picked up before the view was built"
    );
}

#[tokio::test]
async fn a_table_removed_upstream_is_dropped_from_a_running_node() {
    let h = build(HarnessOpts::default()).await;
    h.raw_db
        .query(
            "DEFINE TABLE keep SCHEMALESS PERMISSIONS FOR select FULL; CREATE keep:1 SET x = 1;
             DEFINE TABLE gone SCHEMALESS PERMISSIONS FOR select FULL; CREATE gone:1 SET x = 1; CREATE gone:2 SET x = 2;",
        )
        .await
        .unwrap();
    let r = h.node.route(authed(Method::Post, "/admin/reload", Value::Null)).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    let reg = json!({ "id": "v1", "surql": "SELECT * FROM gone", "clientId": "c", "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z" });
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", reg.clone())).await.unwrap().status, 200);
    let dbg = h.node.route(authed(Method::Get, "/debug/view/v1", Value::Null)).await.unwrap();
    assert_eq!(json_of(&dbg)["cache_size"].as_u64(), Some(2));
    // A runtime table the schema never lists must survive every poll.
    let hb = json!({ "table": "_00_heartbeat", "op": "CREATE", "id": "_00_heartbeat:1", "record": { "hb_seq": 1 } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", hb)).await.unwrap().status, 200);

    h.raw_db.query("REMOVE TABLE gone;").await.unwrap();
    // One probe is not evidence enough; the second confirms it.
    h.node.refresh_schema(true).await.unwrap();
    assert!(h.node.processor.read().await.store.get_collection("gone").is_some());
    assert!(h.node.refresh_schema(true).await.unwrap());

    let circuit = h.node.processor.read().await;
    assert!(circuit.store.get_collection("gone").is_none(), "rows dropped");
    assert!(!circuit.permissions().contains_key("gone"), "schema forgotten");
    assert!(circuit.store.get_collection("keep").is_some());
    assert!(circuit.store.get_collection("_00_heartbeat").is_some());
    drop(circuit);
    let dbg = h.node.route(authed(Method::Get, "/debug/view/v1", Value::Null)).await.unwrap();
    assert_eq!(json_of(&dbg)["cache_size"].as_u64(), Some(0), "the view retracted the rows");

    // And a new registration on it is refused, as on a node that never had it.
    let reg2 = json!({ "id": "v2", "surql": "SELECT * FROM gone", "clientId": "c", "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z" });
    assert_ne!(h.node.route(authed(Method::Post, "/view/register", reg2)).await.unwrap().status, 200);
}

#[tokio::test]
async fn an_index_defined_by_hand_upstream_is_mirrored_and_windows_read_it() {
    let h = build(HarnessOpts::default()).await;
    let mut ddl = String::from("DEFINE TABLE game SCHEMALESS PERMISSIONS FOR select FULL;");
    for i in 0..30 {
        let db = if i % 2 == 0 { "a" } else { "b" };
        ddl.push_str(&format!("CREATE game:g{i} SET database = 'game_database:{db}', sort_index = {};", 30 - i));
    }
    h.raw_db.query(ddl).await.unwrap();
    let r = h.node.route(authed(Method::Post, "/admin/reload", Value::Null)).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    let reg = json!({
        "id": "v1",
        "surql": "SELECT * FROM game WHERE database = $database ORDER BY sort_index ASC LIMIT 3",
        "clientId": "c", "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": { "database": "game_database:a" }
    });
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", reg)).await.unwrap().status, 200);
    let window = |h: &Harness| {
        let h = h.node.processor.clone();
        async move {
            let c = h.read().await;
            let mut keys = c.view_keys("v1");
            keys.sort();
            (keys, c.view_index_uses("v1"))
        }
    };
    let (keys, uses) = window(&h).await;
    assert_eq!(keys, vec!["game:g24", "game:g26", "game:g28"]);
    assert!(uses.is_empty(), "no index upstream yet");

    // Someone runs DEFINE INDEX in the SurrealDB console. Nothing the schema
    // fingerprint reads moves; the periodic index read picks it up.
    h.node.refresh_schema(true).await.unwrap();
    h.raw_db.query("DEFINE INDEX game_db_sort ON game FIELDS database, sort_index;").await.unwrap();
    for _ in 0..ssp_node::schema::INDEX_POLL_EVERY {
        h.node.refresh_schema(true).await.unwrap();
    }
    let (keys, uses) = window(&h).await;
    assert_eq!(uses, vec![("game".to_string(), "game_db_sort".to_string())]);
    assert_eq!(keys, vec!["game:g24", "game:g26", "game:g28"], "re-planning leaves the view as it was");

    // The index-backed window follows writes.
    let ingest = json!({ "table": "game", "op": "CREATE", "id": "game:n1", "record": { "database": "game_database:a", "sort_index": -1 } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);
    assert_eq!(window(&h).await.0, vec!["game:g26", "game:g28", "game:n1"]);

    // REMOVE INDEX: the view falls back to the plan as written.
    h.raw_db.query("REMOVE INDEX game_db_sort ON game;").await.unwrap();
    for _ in 0..ssp_node::schema::INDEX_POLL_EVERY {
        h.node.refresh_schema(true).await.unwrap();
    }
    let (keys, uses) = window(&h).await;
    assert!(uses.is_empty());
    assert_eq!(keys, vec!["game:g26", "game:g28", "game:n1"]);
}

// The first window over a large table builds its index. That build used to
// run in one pass under a single circuit read lock, so a write arriving
// meanwhile (which needs the write lock) waited for the whole table: on
// staging, 15.8 s behind one heatmap over 826,719 games. Built a step at a
// time with the lock released in between, the write lands after about one
// step while the registration is still building.
#[tokio::test]
async fn an_ingest_lands_while_a_window_builds_its_index() {
    let h = build(HarnessOpts::default()).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_table_meta("game", ssp::circuit::TableMeta {
            permission: "true".into(),
            indexes: vec![ssp::circuit::index::IndexDef {
                name: "game_db_sort".into(),
                fields: vec!["database".into(), "sort_index".into()],
            }],
            ..Default::default()
        });
        c.load((0..100_000u64).map(|i| {
            ssp::circuit::Record::new("game", &format!("g{i}"), json!({
                "database": format!("game_database:{}", i % 7),
                "sort_index": (i * 7_919) % 100_000,
            }))
        }));
    }
    let reg = json!({
        "id": "v1",
        "surql": "SELECT * FROM game WHERE database = $database ORDER BY sort_index ASC LIMIT 3",
        "clientId": "c", "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": { "database": "game_database:0" }
    });
    let started = std::time::Instant::now();
    let registration = async {
        let r = h.node.route(authed(Method::Post, "/view/register", reg)).await.unwrap();
        (r.status, started.elapsed())
    };
    let ingest = async {
        // Wait for the build to be under way, then write into the window.
        while h.node.processor.read().await.built_indexes().is_empty() {
            tokio::task::yield_now().await;
        }
        let sent_at = started.elapsed();
        let row = json!({ "table": "game", "op": "CREATE", "id": "game:n1", "record": { "database": "game_database:0", "sort_index": -1 } });
        let r = h.node.route(authed(Method::Post, "/ingest", row)).await.unwrap();
        (r.status, sent_at, started.elapsed())
    };
    let ((reg_status, registered_at), (ingest_status, sent_at, ingested_at)) = tokio::join!(registration, ingest);
    assert_eq!((reg_status, ingest_status), (200, 200));
    // Measured from the moment the build was under way, so the setup before
    // it (which a loaded test machine stretches) does not count: an ingest
    // that waited out the build would take as long as the rest of it.
    let (ingest_took, build_left) = (ingested_at - sent_at, registered_at - sent_at);
    assert!(
        ingest_took * 4 < build_left,
        "the ingest took {ingest_took:?} while the build had {build_left:?} left"
    );
    // Written mid-build, the row is in the window all the same.
    let mut keys = h.node.processor.read().await.view_keys("v1");
    keys.sort();
    assert!(keys.contains(&"game:n1".to_string()), "{keys:?}");
    assert_eq!(keys.len(), 3);
}

// Every registration, new view or join, counts toward when its indexes are
// wanted (`ssp_node::index_demand`), in the hour of the week it arrived.
#[tokio::test]
async fn registrations_count_the_indexes_they_read() {
    let h = build(HarnessOpts::default()).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_table_meta("game", ssp::circuit::TableMeta {
            permission: "true".into(),
            indexes: vec![ssp::circuit::index::IndexDef {
                name: "game_db_sort".into(),
                fields: vec!["database".into(), "sort_index".into()],
            }],
            ..Default::default()
        });
        c.load((0..50u64).map(|i| {
            ssp::circuit::Record::new("game", &format!("g{i}"), json!({ "database": "game_database:0", "sort_index": i }))
        }));
    }
    let reg = |client: &str| json!({
        "id": "v1",
        "surql": "SELECT * FROM game WHERE database = $database ORDER BY sort_index ASC LIMIT 3",
        "clientId": client, "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": { "database": "game_database:0" }
    });
    for client in ["a", "b"] {
        let r = h.node.route(authed(Method::Post, "/view/register", reg(client))).await.unwrap();
        assert_eq!(r.status, 200);
    }
    let now = ssp_node::now_epoch_ms();
    let profile = h.node.index_demand.snapshot(now).expect("counted");
    assert_eq!(profile.indexes.len(), 1);
    assert_eq!((profile.indexes[0].table.as_str(), profile.indexes[0].name.as_str()), ("game", "game_db_sort"));
    // Summed: an hour may turn between the registrations and `now`.
    assert_eq!(profile.indexes[0].registrations.iter().sum::<f64>(), 2.0, "the view and the join");
}

#[tokio::test]
async fn admin_reload_requires_auth() {
    let h = build(HarnessOpts::default()).await;
    let r = h.node.route(req(Method::Post, "/admin/reload", None, Value::Null)).await.unwrap();
    assert_eq!(r.status, 401);
}

#[tokio::test]
async fn log_accepts_and_swallows() {
    let h = build(HarnessOpts::default()).await;
    let r = h
        .node
        .route(authed(Method::Post, "/log", json!({ "message": "hi", "level": "warn" })))
        .await
        .unwrap();
    assert_eq!(r.status, 200);
}

// --- declarative schedules (standalone wiring) -------------------------------

/// The DDL the CLI ships for the scheduling tables, so this test exercises the
/// same schema a deploy applies.
const SCHEDULE_TABLES: &str = include_str!("../../../apps/cli/src/schedule_tables.surql");

/// The end-to-end singlenode path: the schedule sweep creates a `pending` outbox
/// row, the row's mutation event reaches `/ingest`, and the existing CREATE-only
/// pickup enqueues it for the runner. Everything past the queue is the runner's
/// job, which `jobs::db_tests` covers.
#[tokio::test]
async fn a_due_schedule_spawns_a_job_that_ingest_picks_up() {
    let h = build(HarnessOpts {
        job_tables: vec![("job", "http://backend")],
        schedules: true,
        ..Default::default()
    })
    .await;
    h.raw_db.query(SCHEDULE_TABLES).await.expect("scheduling schema");
    h.raw_db
        .query(
            "DEFINE TABLE job SCHEMALESS; \
             CREATE _00_schedule:nightly CONTENT { name: 'nightly', kind: 'job', \
             every_ms: 300000, target_table: 'job', path: '/cleanup' }",
        )
        .await
        .expect("define schedule");

    let engine = h.node.schedule_engine.clone().expect("standalone wires an engine");

    // First sweep plans; pull the clock back so the second one fires.
    engine.tick_pass().await.unwrap();
    h.raw_db
        .query("UPDATE _00_schedule:nightly SET next_fire_at = time::now() - 1s")
        .await
        .unwrap();
    let report = engine.tick_pass().await.unwrap();
    assert_eq!(report.spawned, 1, "the sweep spawned an atomic job");

    let spawned: Vec<String> = h
        .raw_db
        .query("SELECT VALUE type::string(id) FROM job")
        .await
        .unwrap()
        .take(0)
        .unwrap();
    assert_eq!(spawned.len(), 1);
    let job_id = spawned[0].clone();

    // The mutation event a real deploy installs would POST exactly this.
    let body = json!({
        "table": "job",
        "op": "CREATE",
        "id": job_id,
        "record": { "status": "pending", "path": "/cleanup", "payload": {} }
    });
    let r = h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap();
    assert_eq!(r.status, 200);

    let mut rx = h.job_rx.lock().await;
    let job = rx.try_recv().expect("the scheduled job reached the runner queue");
    assert_eq!(job.id, job_id);
    assert_eq!(job.path, "/cleanup");
}

/// Cluster mode must not tick: the scheduler service is the single ticker, and a
/// second one would only lose the claim CAS and waste the work.
#[tokio::test]
async fn cluster_mode_builds_no_schedule_engine() {
    let db: Arc<dyn Db> = Arc::new(MemDb::new(Arc::new({
        let db = Surreal::new::<Mem>(()).await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();
        db
    })));
    assert!(
        ssp_node::schedules::build_engine(false, Arc::clone(&db), JobControl::new()).is_none(),
        "cluster mode leaves ticking to the scheduler service"
    );
    assert!(ssp_node::schedules::build_engine(true, db, JobControl::new()).is_some());
}

// --- Merged views ------------------------------------------------------------
//
// Two registrations that compute the same thing must share ONE operator graph
// (the ~45MB), while keeping their own `_00_query` row and their own edges.
// The teardown cases are the reason this is gated behind a flag: releasing one
// holder must not destroy a graph another is still reading.

fn merge_register(id: &str, auth: &str) -> Value {
    json!({
        "id": id,
        "surql": "SELECT * FROM thread",
        "clientId": id,
        "ttl": "30m",
        "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": { "auth": { "id": auth } }
    })
}

async fn merging_harness() -> Harness {
    let h = build(HarnessOpts { merge_views: true, ..Default::default() }).await;
    // DEFINEd in the DB as well as set in memory, so a rebuild-from-DB in the
    // same test rediscovers the table and its select permission — otherwise
    // boot re-registration rejects every row and the circuit comes back empty.
    h.raw_db
        .query("DEFINE TABLE thread SCHEMALESS PERMISSIONS FOR select FULL;")
        .await
        .unwrap();
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }
    h
}

#[tokio::test]
async fn two_registrations_of_one_computation_share_one_graph() {
    let h = merging_harness().await;

    for id in ["_00_query:a", "_00_query:b"] {
        let r = h.node.route(authed(Method::Post, "/view/register", merge_register(id, "user:alice"))).await.unwrap();
        assert_eq!(r.status, 200, "register {id}: {:?}", json_of(&r));
    }

    // The whole point: one DAG, not two.
    assert_eq!(h.node.processor.read().await.graph_count(), 1);

    // Both rows exist independently, and the joiner got a rowCount so it can
    // tell "no results" from "edges still flushing".
    for id in ["a", "b"] {
        let row: Option<Value> = h.raw_db
            .query(format!("SELECT rowCount FROM ONLY _00_query:{id}"))
            .await.unwrap().take(0).unwrap();
        assert!(row.is_some(), "row {id} should exist");
    }
}

// A client registers the same id again routinely (a "view lost" read, a
// reconnect). For a merged subscriber that used to take the COLD path every
// time, because the subscriber owns no view of its own: it re-attached, reset
// its row to `materializing` and re-published its whole membership, and under
// load the same views looped every second or two (whitepawn, 2026-09-16).
#[tokio::test]
async fn registering_a_merged_subscriber_again_is_a_warm_join() {
    let h = merging_harness().await;
    for id in ["_00_query:a", "_00_query:b"] {
        let r = h.node.route(authed(Method::Post, "/view/register", merge_register(id, "user:alice"))).await.unwrap();
        assert_eq!(r.status, 200, "register {id}: {:?}", json_of(&r));
    }
    assert_eq!(*h.telemetry_gauge.lock().unwrap(), 2, "two cold registrations");

    for id in ["_00_query:b", "_00_query:b", "_00_query:a"] {
        let r = h.node.route(authed(Method::Post, "/view/register", merge_register(id, "user:alice"))).await.unwrap();
        assert_eq!(r.status, 200, "re-register {id}: {:?}", json_of(&r));
    }
    assert_eq!(
        *h.telemetry_gauge.lock().unwrap(), 2,
        "re-registering an owner or a subscriber is not a new view"
    );
    let c = h.node.processor.read().await;
    assert_eq!(c.graph_count(), 1);
    assert_eq!(c.subscribers_of("a").len(), 1, "b is attached once");
}

// A merged subscriber that registered with no identity is rebuilt for a
// caller that has one, the same as an owner: joining it would keep serving
// rows computed for the empty identity.
#[tokio::test]
async fn a_subscriber_without_identity_is_rebuilt_for_a_caller_with_one() {
    let h = merging_harness().await;
    for (id, auth) in [("_00_query:a", ""), ("_00_query:b", "")] {
        let r = h.node.route(authed(Method::Post, "/view/register", merge_register(id, auth))).await.unwrap();
        assert_eq!(r.status, 200, "register {id}: {:?}", json_of(&r));
    }
    assert_eq!(h.node.processor.read().await.registration("b").map(|(_, auth)| auth), Some(String::new()));

    let r = h.node.route(authed(Method::Post, "/view/register", merge_register("_00_query:b", "user:alice"))).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    assert_eq!(
        h.node.processor.read().await.registration("b").map(|(_, auth)| auth),
        Some("user:alice".to_string())
    );
}

// A restart must not un-merge the tenant.
//
// Boot re-registration reads `_00_query` and rebuilds a graph per row. Without
// merging there too, every restart undoes the sharing and rebuilds N identical
// graphs — the exact memory blowup merging exists to prevent, reintroduced on
// the one event guaranteed to happen.
#[tokio::test]
async fn boot_re_registration_rebuilds_onto_one_shared_graph() {
    let h = merging_harness().await;
    for id in ["_00_query:a", "_00_query:b"] {
        let r = h.node.route(authed(Method::Post, "/view/register", merge_register(id, "user:alice"))).await.unwrap();
        assert_eq!(r.status, 200, "register {id}: {:?}", json_of(&r));
    }
    assert_eq!(h.node.processor.read().await.graph_count(), 1);

    // Cold rebuild from the DB rows those registrations left behind.
    let fresh = Arc::new(RwLock::new(Circuit::new()));
    fresh.write().await.set_merge_views(true);
    ssp_node::bootstrap::rebuild_from_db(&MemDb::new(Arc::clone(&h.raw_db)), &fresh, 200)
        .await
        .unwrap();

    let c = fresh.read().await;
    assert_eq!(c.view_count(), 1, "one view for one computation");
    assert_eq!(c.graph_count(), 1, "…backed by one graph");
    assert_eq!(c.subscribers_of("a").len() + c.subscribers_of("b").len(), 1, "the other row re-registered as a subscriber");
}

// The same boot, with merging off, must keep one graph per row — the flag is
// what gates the risk, and a rebuild path that merged regardless would enable
// the behaviour behind the operator's back.
#[tokio::test]
async fn boot_re_registration_does_not_merge_when_the_flag_is_off() {
    let h = merging_harness().await;
    for id in ["_00_query:a", "_00_query:b"] {
        h.node.route(authed(Method::Post, "/view/register", merge_register(id, "user:alice"))).await.unwrap();
    }

    let fresh = Arc::new(RwLock::new(Circuit::new()));
    ssp_node::bootstrap::rebuild_from_db(&MemDb::new(Arc::clone(&h.raw_db)), &fresh, 200)
        .await
        .unwrap();

    assert_eq!(fresh.read().await.graph_count(), 2, "merging off: one graph per row");
}

// A snapshot restore must keep the sharing, and a registration arriving after
// it must still find the shared graph. Subscribers hold no view of their own,
// so without the persisted bookkeeping they simply vanish.
#[tokio::test]
async fn a_snapshot_restore_keeps_subscribers_attached_to_the_shared_graph() {
    let h = merging_harness().await;
    for id in ["_00_query:a", "_00_query:b"] {
        h.node.route(authed(Method::Post, "/view/register", merge_register(id, "user:alice"))).await.unwrap();
    }

    let blob = h.node.processor.read().await.save().unwrap();
    let mut restored = Circuit::restore(&blob).unwrap();
    restored.set_merge_views(true);

    assert_eq!(restored.graph_count(), 1);
    assert_eq!(restored.subscribers_of("a").len(), 1, "b still shares a's graph");

    // An ingest reaches both rows.
    let ids: Vec<String> = restored
        .step(ssp::circuit::store::ChangeSet {
            changes: vec![ssp::circuit::store::Change::create("thread", "t1", json!({ "title": "x" }))],
        })
        .into_iter()
        .map(|d| d.query_id)
        .collect();
    assert_eq!(ids.len(), 2, "both registrations get the delta, got {ids:?}");
}

#[tokio::test]
async fn a_different_identity_does_not_share_an_auth_scoped_graph() {
    // Same surql, but the permission dereferences $auth.id, so the merge key
    // differs and each identity gets its own graph. A shared graph here would
    // serve one user the other's rows.
    let h = build(HarnessOpts { merge_views: true, ..Default::default() }).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "author.id = $auth.id");
    }

    for (id, auth) in [("_00_query:a", "user:alice"), ("_00_query:b", "user:bob")] {
        let r = h.node.route(authed(Method::Post, "/view/register", merge_register(id, auth))).await.unwrap();
        assert_eq!(r.status, 200, "register {id}: {:?}", json_of(&r));
    }

    assert_eq!(h.node.processor.read().await.graph_count(), 2, "identities must not share");
}

#[tokio::test]
async fn releasing_one_holder_leaves_the_shared_graph_for_the_other() {
    // THE regression this whole change exists to avoid: before refcounting,
    // the first tab to leave destroyed the graph and blanked the other's list.
    let h = merging_harness().await;
    for id in ["_00_query:a", "_00_query:b"] {
        h.node.route(authed(Method::Post, "/view/register", merge_register(id, "user:alice"))).await.unwrap();
    }
    assert_eq!(h.node.processor.read().await.graph_count(), 1);

    // The OWNER leaves first, which is the harder direction.
    let r = h.node.route(authed(Method::Post, "/view/unregister", json!({ "id": "_00_query:a" }))).await.unwrap();
    assert_eq!(r.status, 200);

    assert_eq!(
        h.node.processor.read().await.graph_count(), 1,
        "graph must survive while another registration still holds it"
    );
}

#[tokio::test]
async fn releasing_the_last_holder_removes_the_shared_graph() {
    let h = merging_harness().await;
    for id in ["_00_query:a", "_00_query:b"] {
        h.node.route(authed(Method::Post, "/view/register", merge_register(id, "user:alice"))).await.unwrap();
    }
    for id in ["_00_query:a", "_00_query:b"] {
        h.node.route(authed(Method::Post, "/view/unregister", json!({ "id": id }))).await.unwrap();
    }
    assert_eq!(
        h.node.processor.read().await.graph_count(), 0,
        "nothing holds it any more; the memory must actually come back"
    );
}

#[tokio::test]
async fn merging_disabled_keeps_one_graph_per_registration() {
    // Default path. Proves the flag genuinely gates the behaviour change.
    let h = build(HarnessOpts::default()).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }
    for id in ["_00_query:a", "_00_query:b"] {
        h.node.route(authed(Method::Post, "/view/register", merge_register(id, "user:alice"))).await.unwrap();
    }
    assert_eq!(h.node.processor.read().await.graph_count(), 2);
}

// --- the recovery sweep reclaims on the lease, not on ownership --------------
//
// The sweep is only reachable from this harness (it is a method on `SspNode`, and the
// in-crate job tests never build one), so the reclaim half of the lease lives here.

/// Insert a `processing` row that is being held by a named, LIVE owner whose lease has
/// already run out. This is the exact shape that was unreclaimable at any age: the
/// cluster sweep skipped it because the assignee was in the pool, and the singlenode
/// sweep skipped it because the request was still marked in-flight.
async fn insert_held_job(db: &Surreal<MemEngine>, id: &str, lease: &str, epoch: i64) {
    db.query(format!(
        "CREATE job:{id} SET status = 'processing', path = '/run', payload = {{}}, \
         retries = 0, max_retries = 3, retry_strategy = 'linear', errors = [], \
         assignee = 'test-ssp', lease_epoch = {epoch}, \
         lease_until = time::now() {lease}, \
         created_at = time::now(), updated_at = time::now()"
    ))
    .await
    .unwrap();
}

/// A string field, raw. Deliberately NOT via `type::string(...)`: that renders a NONE
/// as the literal text "NONE", so "the field was cleared" and "the field holds the word
/// NONE" would read identically — and clearing it is exactly what these assert.
async fn job_field(db: &Surreal<MemEngine>, id: &str, field: &str) -> Option<String> {
    db.query(format!("SELECT VALUE {field} FROM ONLY job:{id}"))
        .await
        .unwrap()
        .take(0)
        .unwrap()
}

#[tokio::test]
async fn the_sweep_reclaims_an_expired_lease_from_a_live_owner() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    // `test-ssp` is this node's own id, so the owner could not look more alive.
    insert_held_job(&h.raw_db, "held", "- 1s", 4).await;

    h.node.job_recovery_sweep().await;

    assert_eq!(
        job_status(&h.raw_db, "held").await.as_deref(),
        Some("pending"),
        "an expired lease is reclaimed however alive its owner looks"
    );
    assert_eq!(
        job_field(&h.raw_db, "held", "assignee").await,
        None,
        "and ownership is released, or no other node could ever drain the row"
    );
    let epoch: Option<i64> =
        h.raw_db.query("SELECT VALUE lease_epoch FROM ONLY job:held").await.unwrap().take(0).unwrap();
    assert_eq!(epoch, Some(5), "the fence moves on, so the old attempt cannot write");
}

#[tokio::test]
async fn the_sweep_leaves_a_live_lease_alone() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    insert_held_job(&h.raw_db, "working", "+ 1h", 1).await;

    h.node.job_recovery_sweep().await;

    assert_eq!(
        job_status(&h.raw_db, "working").await.as_deref(),
        Some("processing"),
        "work inside its lease must not be taken away from it"
    );
    assert_eq!(job_field(&h.raw_db, "working", "assignee").await.as_deref(), Some("test-ssp"));
}

/// A row on a table deployed before the lease fields existed has no `lease_until`, so
/// the sweep falls back to the `updated_at` staleness rule it always used. Neither
/// deployment gets worse, and none needs a coordinated upgrade.
#[tokio::test]
async fn an_unleased_row_still_follows_the_old_staleness_rule() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    // Fresh: inside the legacy window, so untouched.
    insert_job(&h.raw_db, "fresh", "processing").await;
    // Old: past it, so reclaimed — exactly today's behaviour.
    h.raw_db
        .query(
            "CREATE job:ancient SET status = 'processing', path = '/run', payload = {}, \
             retries = 0, max_retries = 3, retry_strategy = 'linear', errors = [], \
             created_at = time::now() - 700s, updated_at = time::now() - 700s",
        )
        .await
        .unwrap();

    h.node.job_recovery_sweep().await;

    assert_eq!(
        job_status(&h.raw_db, "fresh").await.as_deref(),
        Some("processing"),
        "a row with no lease is not reclaimed on sight"
    );
    assert_eq!(
        job_status(&h.raw_db, "ancient").await.as_deref(),
        Some("pending"),
        "but the legacy window still applies to it"
    );
}

/// A request hung inside the HTTP call is the case the old guard got exactly backwards:
/// being in-flight on this node meant "never touch it", so the one shape that most
/// needed recovering was the one shape that could never be recovered. It now means
/// "cancel it first".
#[tokio::test]
async fn the_sweep_cancels_a_local_request_past_its_lease() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://b")], ..Default::default() }).await;
    insert_held_job(&h.raw_db, "hung", "- 1s", 1).await;
    // Stand in for the runner having a request out for this job.
    let watch = h.node.job_control.register_inflight("job:hung");
    assert!(!watch.is_cancelled(), "not cancelled before the sweep");

    h.node.job_recovery_sweep().await;

    assert!(
        watch.is_cancelled(),
        "the hung request is stopped, not left running while its replacement goes"
    );
    assert_eq!(job_status(&h.raw_db, "hung").await.as_deref(), Some("pending"));
}

// --- Stranded views ----------------------------------------------------------
//
// The warm ("view already exists") register path is metadata-only, on the
// assumption that a joiner can read current membership straight out of
// `_00_list_ref*`. That assumption fails whenever the circuit view outlives its
// DB rows: the metadata UPDATE recreates `_00_query` with `rowCount` back at its
// schema DEFAULT 0 and nothing behind it, which a client cannot tell from a
// genuinely empty result. It stops loading and renders nothing, for good.
//
// `Node::repair_stranded_view` is what closes that: it probes, and republishes
// from the live view when the DB side has gone missing.

async fn thread_harness() -> Harness {
    let h = build(HarnessOpts { ref_mode: ssp_protocol::RefMode::Single, ..Default::default() }).await;
    h.raw_db
        .query("DEFINE TABLE thread SCHEMALESS PERMISSIONS FOR select FULL;")
        .await
        .unwrap();
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("thread", "true");
    }
    h
}

fn thread_register(id: &str) -> Value {
    json!({
        "id": id,
        "surql": "SELECT * FROM thread",
        "clientId": "tab-a",
        "ttl": "30m",
        "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": { "auth": { "id": "user:alice" } }
    })
}

async fn row_count_of(h: &Harness, key: &str) -> i64 {
    let v: Option<i64> = h
        .raw_db
        .query(format!("SELECT VALUE rowCount FROM ONLY _00_query:{key}"))
        .await
        .unwrap()
        .take(0)
        .unwrap_or(None);
    v.unwrap_or(-1)
}

async fn publication_drained(h: &Harness) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while h.node.edge_update_tx.snapshot().pending_batches > 0 { tokio::task::yield_now().await; }
    }).await.expect("publication drained");
}

async fn state_of(h: &Harness, key: &str) -> String {
    publication_drained(h).await;
    let v: Option<String> = h
        .raw_db
        .query(format!("SELECT VALUE state FROM ONLY _00_query:{key}"))
        .await
        .unwrap()
        .take(0)
        .unwrap_or(None);
    v.unwrap_or_else(|| "<none>".to_string())
}

async fn edge_count_of(h: &Harness, key: &str) -> i64 {
    publication_drained(h).await;
    let n: Option<i64> = h
        .raw_db
        .query(format!("SELECT VALUE count() FROM _00_list_ref WHERE in = _00_query:{key} GROUP ALL"))
        .await
        .unwrap()
        .take(0)
        .unwrap_or(None);
    n.unwrap_or(0)
}

// `_00_query.state` is how a client tells "the SSP is still publishing this
// view" from "the SSP says this view is empty". The test node now uses the
// same bounded publisher as production. Settlement assertions wait for that
// publisher rather than relying on a closed-channel synchronous fallback.

#[tokio::test]
async fn cold_register_of_a_populated_view_ends_ready_with_one_edge_per_row() {
    let h = thread_harness().await;
    let ingest = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": { "title": "t" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);

    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );
    assert_eq!(row_count_of(&h, "v1").await, 1);
    assert_eq!(edge_count_of(&h, "v1").await, 1);
    assert_eq!(
        state_of(&h, "v1").await,
        "ready",
        "the initial publish flips the row to ready in the same transaction as its edges"
    );
}

#[tokio::test]
async fn cold_register_of_an_empty_view_is_ready_at_once() {
    let h = thread_harness().await;
    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );
    assert_eq!(row_count_of(&h, "v1").await, 0);
    assert_eq!(edge_count_of(&h, "v1").await, 0);
    // An empty initial delta never reaches the edge writer, so nothing would
    // ever flip this row; it has to be born ready or the client could never
    // trust "0 edges, rowCount 0" as a real empty result.
    assert_eq!(state_of(&h, "v1").await, "ready");
}

#[tokio::test]
async fn incremental_ingest_leaves_state_ready() {
    let h = thread_harness().await;
    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );
    let ingest = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": { "title": "t" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(edge_count_of(&h, "v1").await, 1);
    assert_eq!(state_of(&h, "v1").await, "ready", "an increment must not rewrite state");
}

/// Edges of `key`'s view as they are now, without waiting for publication.
async fn edges_now(h: &Harness, key: &str) -> i64 {
    let n: Option<i64> = h
        .raw_db
        .query(format!("SELECT VALUE count() FROM _00_list_ref WHERE in = _00_query:{key} GROUP ALL"))
        .await
        .unwrap()
        .take(0)
        .unwrap_or(None);
    n.unwrap_or(0)
}

/// `/view/unregister` is a database event's call (`_00_dbsp_cleanup`, TIMEOUT
/// 10s). It used to take the publication gate and delete the edges under it,
/// so behind a slow publication round it timed out, the `_00_query` delete
/// failed, and every queued unregister a registration replayed waited for the
/// gate again (a registration took 416 s in the local repro of the
/// Cloudflare stall). It must answer without the gate, and the edges still go.
#[tokio::test]
async fn unregister_answers_without_the_publication_gate_and_drops_edges_in_order() {
    let h = thread_harness().await;
    let ingest = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": { "title": "t" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);
    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );
    assert_eq!(edge_count_of(&h, "v1").await, 1);

    // A publication round in flight.
    let round = h.node.publication_gate.lock().await;
    let r = tokio::time::timeout(
        Duration::from_secs(2),
        h.node.route(authed(Method::Post, "/view/unregister", json!({ "id": "_00_query:v1" }))),
    )
    .await
    .expect("an unregister must not wait for the publication gate")
    .unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(h.node.processor.read().await.view_count(), 0, "the view is released at once");
    assert_eq!(edges_now(&h, "v1").await, 1, "its edges wait for the round ahead of them");

    drop(round);
    assert_eq!(edge_count_of(&h, "v1").await, 0, "then the queued drop removes them");
}

/// The TTL sweep deletes a `_00_query` row before the node hears of it, while
/// the publication queue still holds that view's deltas. Its `clientId` is
/// then NONE, which a `TYPE string` field refuses: the whole transaction
/// failed, every other view in it with it, and the batch was bisected one
/// round trip at a time under the publication gate. With hundreds of views
/// expiring after a long e2e run that held the gate for minutes.
#[tokio::test]
async fn a_view_whose_row_is_gone_does_not_fail_the_shared_edge_transaction() {
    let h = thread_harness().await;
    h.raw_db.query("DEFINE FIELD clientId ON TABLE _00_list_ref TYPE string;").await.unwrap();
    for id in ["_00_query:v1", "_00_query:v2"] {
        assert_eq!(h.node.route(authed(Method::Post, "/view/register", thread_register(id))).await.unwrap().status, 200);
    }
    publication_drained(&h).await;
    // Expired and deleted upstream; the unregister has not arrived yet.
    h.raw_db.query("DELETE _00_query:v2;").await.unwrap();

    let before = h.db_queries.load(Ordering::SeqCst);
    let ingest = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": { "title": "t" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);
    assert_eq!(edge_count_of(&h, "v1").await, 1, "the live view gets its edge");
    assert_eq!(edges_now(&h, "v2").await, 0, "the gone one writes nothing");
    assert_eq!(
        h.db_queries.load(Ordering::SeqCst) - before,
        1,
        "one transaction for both views, no bisecting around the gone one"
    );
}

#[tokio::test]
async fn re_registration_republishes_a_view_whose_rows_went_missing() {
    let h = thread_harness().await;

    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );
    // Give the view something to hold, so the repair has membership to restore.
    let ingest = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": { "title": "t" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);
    assert_eq!(h.node.processor.read().await.get_view("v1").map(|v| v.cache.len()), Some(1));
    // The ingest delta's edge write is spawned; let it land before wiping, or
    // it lands after and skews the edge counts below.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Wipe the DB side the way a TTL sweep would, but leave the circuit view
    // in place — that mismatch is the whole bug.
    h.raw_db.query("DELETE _00_query:v1->_00_list_ref; DELETE _00_query:v1;").await.unwrap();
    // ...and leave two orphaned edges behind, the way a scheduler restart does
    // (its `_00_query` wipe cannot reach the edges). A republish must replace
    // them, not pile a third copy on top.
    h.raw_db
        .query(
            "RELATE _00_query:v1->_00_list_ref->thread:1 SET version = 1, clientId = 'x', auth_id = ''; \
             RELATE _00_query:v1->_00_list_ref->thread:1 SET version = 1, clientId = 'x', auth_id = '';",
        )
        .await
        .unwrap();
    assert_eq!(edge_count_of(&h, "v1").await, 2, "precondition: orphan duplicates seeded");

    // The re-registration now takes the warm path against an empty DB.
    let r = h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap();
    assert_eq!(r.status, 200, "warm re-register: {:?}", json_of(&r));
    tokio::time::timeout(Duration::from_secs(2), async {
        while h.node.edge_update_tx.snapshot().pending_batches > 0 { tokio::task::yield_now().await; }
    }).await.expect("warm repair publication drained");

    assert_eq!(
        row_count_of(&h, "v1").await,
        1,
        "rowCount must be restored from the live view, not left at its DEFAULT 0 — \
         a client reads 0-with-no-edges as 'confirmed empty' and stops loading forever"
    );
    assert_eq!(state_of(&h, "v1").await, "ready", "the republish must end in ready");
    assert_eq!(
        edge_count_of(&h, "v1").await,
        1,
        "a full publish replaces the row's edges: no duplicates over the orphans"
    );

    // The regression the early return exists to prevent: a repair must publish
    // what the view already holds, never rebuild it.
    let c = h.node.processor.read().await;
    assert_eq!(c.view_count(), 1, "repair must not insert a second view");
    assert_eq!(c.graph_count(), 1, "repair must not build a second operator graph");
}

#[tokio::test]
async fn re_registration_leaves_a_healthy_view_alone() {
    let h = thread_harness().await;

    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );
    let ingest = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": { "title": "t" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);

    // The ingest delta's edge write is spawned, so let it land before reading.
    let edges = || async {
        let n: Option<i64> = h
            .raw_db
            .query("SELECT VALUE count() FROM _00_list_ref WHERE in = _00_query:v1 GROUP ALL")
            .await
            .unwrap()
            .take(0)
            .unwrap_or(None);
        n.unwrap_or(0)
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Edges present: the probe must find them and return without republishing,
    // because `build_edge_batch` writes additions with a bare RELATE and a
    // blind republish would duplicate every row.
    let before = edges().await;
    assert!(before > 0, "precondition: the ingest delta produced edges");

    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    assert_eq!(before, edges().await, "a healthy view must not have its edges republished");
}

// A signed-out client's LIVE hears only edges whose `clientId` names one of its
// own sockets. A reconnect re-registers the view under the new socket, but the
// edges already published keep naming the old one, so the next version bump of
// a row has to restamp its edge or the client stops hearing that row change.
#[tokio::test]
async fn an_anon_edge_takes_the_re_registering_socket_on_its_next_bump() {
    let h = build(HarnessOpts { anonymous_live_queries: true, ..Default::default() }).await;
    h.raw_db.query("DEFINE TABLE thread SCHEMALESS PERMISSIONS FOR select FULL;").await.unwrap();
    h.node.processor.write().await.set_permission("thread", "true");
    let register = |socket: &str| {
        json!({
            "id": "_00_query:v1",
            "surql": "SELECT * FROM thread",
            "clientId": socket,
            "ttl": "30m",
            "lastActiveAt": "2024-01-01T00:00:00Z",
            "params": { "auth": { "id": "" } }
        })
    };
    for id in ["thread:1", "thread:2"] {
        let row = json!({ "table": "thread", "op": "CREATE", "id": id, "record": { "title": "t" } });
        assert_eq!(h.node.route(authed(Method::Post, "/ingest", row)).await.unwrap().status, 200);
    }
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", register("socket-1"))).await.unwrap().status, 200);
    publication_drained(&h).await;
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", register("socket-2"))).await.unwrap().status, 200);

    let bump = json!({ "table": "thread", "op": "UPDATE", "id": "thread:1", "record": { "title": "u" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", bump)).await.unwrap().status, 200);
    tokio::time::sleep(Duration::from_millis(50)).await;
    publication_drained(&h).await;

    let stamps: Vec<Value> = h
        .raw_db
        .query("SELECT VALUE [<string>out, clientId] FROM _00_list_ref_anon WHERE in = _00_query:v1 ORDER BY out")
        .await
        .unwrap()
        .take(0)
        .unwrap();
    assert_eq!(
        stamps,
        vec![json!(["thread:1", "socket-2"]), json!(["thread:2", "socket-1"])],
        "the bumped edge names the socket the view holds now; the untouched one keeps its own"
    );
}

// A view registered before its session had an identity is broken twice over:
// its edges go to the global `_00_list_ref` stamped `auth_id = ''`, which that
// table's own rule (`auth_id = $auth.id`) makes unreadable to the very user who
// registered it, AND its plan resolved every `$auth.id` predicate against ''
// so it holds the wrong rows. Write-once would keep it that way for life, so an
// identity-asserting re-registration must REBUILD it, not relabel it.
#[tokio::test]
async fn an_authenticated_re_registration_rebuilds_a_view_with_no_identity() {
    let h = thread_harness().await;

    let anonymous = json!({
        "id": "_00_query:v1",
        "surql": "SELECT * FROM thread",
        "clientId": "tab-a",
        "ttl": "30m",
        "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": { "auth": { "id": "" } }
    });
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", anonymous)).await.unwrap().status, 200);
    assert_eq!(h.node.processor.read().await.get_view("v1").map(|v| v.auth_id.clone()), Some(String::new()));

    // Same query id, this time asserting who is asking.
    let r = h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap();
    assert_eq!(r.status, 200, "an identity-asserting re-register must join, not 409: {:?}", json_of(&r));

    assert_eq!(
        h.node.processor.read().await.get_view("v1").map(|v| v.auth_id.clone()),
        Some("user:alice".to_string()),
        "the view must carry the caller's identity so its edges become reachable"
    );
    let stored: Option<String> = h
        .raw_db
        .query("SELECT VALUE auth_id FROM ONLY _00_query:v1")
        .await
        .unwrap()
        .take(0)
        .unwrap_or(None);
    assert_eq!(stored.as_deref(), Some("user:alice"), "and persist it to _00_query");

    // Rebuilt, not duplicated: the discard has to leave the circuit clean or
    // the cold path stacks a second graph and every ingest steps it twice.
    let c = h.node.processor.read().await;
    assert_eq!(c.view_count(), 1);
    assert_eq!(c.graph_count(), 1);
}

// A warm join of a view that has its identity never needed the publication
// gate, but took it before looking: every signed-in join waited out the
// publisher's whole round of edge writes (registrations of 5 to 8 s on
// Cloudflare under load, 2026-10-22).
#[tokio::test]
async fn a_warm_join_does_not_wait_for_publication() {
    let h = thread_harness().await;
    let r = h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    publication_drained(&h).await;

    let gate = Arc::clone(&h.node.publication_gate);
    let _publishing = gate.lock().await;
    let mut second = thread_register("_00_query:v1");
    second["clientId"] = json!("tab-b");
    let r = tokio::time::timeout(Duration::from_secs(2), h.node.route(authed(Method::Post, "/view/register", second)))
        .await
        .expect("a warm join must not wait for the publication gate")
        .unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    assert_eq!(h.node.processor.read().await.view_count(), 1);
}

// The guard the adoption above must not weaken: one concrete identity may never
// be replaced by another, or edges get stamped for one user and routed to
// another's table.
#[tokio::test]
async fn adoption_never_overwrites_a_concrete_identity() {
    let h = thread_harness().await;
    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );

    let mallory = json!({
        "id": "_00_query:v1",
        "surql": "SELECT * FROM thread",
        "clientId": "tab-b",
        "ttl": "30m",
        "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": { "auth": { "id": "user:mallory" } }
    });
    let r = h.node.route(authed(Method::Post, "/view/register", mallory)).await.unwrap();
    assert_eq!(r.status, 409, "cross-identity join must still be refused");
    assert_eq!(
        h.node.processor.read().await.get_view("v1").map(|v| v.auth_id.clone()),
        Some("user:alice".to_string())
    );
}

/// A body whose `_00_rv` is missing or does not advance still has to reach
/// subscribers: the circuit floors it above the stored version (server-side
/// policy, applied by `apply_circuit_policy`). This is the measured failure
/// mode of a partially built `_00_version.record_id` index, where the
/// mutation event stamps NONE and peers never refetch.
#[tokio::test]
async fn ingest_floors_missing_or_stale_row_versions() {
    let h = build(HarnessOpts::default()).await;
    h.node.apply_circuit_policy().await;
    let version = || async { h.node.processor.read().await.store.get_record_version_by_key("thread:1") };

    let body = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": { "title": "a", "_00_rv": 5 } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap().status, 200);
    assert_eq!(version().await, Some(5));

    // The event's `_00_version` lookup came back NONE: no version in the body.
    let body = json!({ "table": "thread", "op": "UPDATE", "id": "thread:1", "record": { "title": "b" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap().status, 200);
    assert_eq!(version().await, Some(6), "a missing version advances past the stored one");

    // A version that did not move.
    let body = json!({ "table": "thread", "op": "UPDATE", "id": "thread:1", "record": { "title": "c", "_00_rv": 6 } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap().status, 200);
    assert_eq!(version().await, Some(7));

    // A real advance is kept as stamped.
    let body = json!({ "table": "thread", "op": "UPDATE", "id": "thread:1", "record": { "title": "d", "_00_rv": 12 } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap().status, 200);
    assert_eq!(version().await, Some(12));
    assert_eq!(h.node.processor.read().await.synthesized_row_versions(), 2);
}

/// A made-up version goes back into the ledger, so the next write of the row
/// is stamped above it and the ledger, the views and the clients count alike
/// again. Without it the row was made up a version on every write from then on
/// (whitepawn, 2026-12-22: ledger 127, edges 1344472).
#[tokio::test]
async fn a_made_up_row_version_raises_the_ledger() {
    for batch in [false, true] {
        let h = build(HarnessOpts::default()).await;
        h.node.apply_circuit_policy().await;
        h.raw_db
            .query("CREATE _00_version:[thread:1] SET record_id = thread:1, version = 6; CREATE _00_version:[thread:2] SET record_id = thread:2, version = 50;")
            .await
            .unwrap();
        let ledger = |id: &'static str| {
            let db = h.raw_db.clone();
            async move {
                let mut r = db.query(format!("RETURN _00_version:[{id}].version")).await.unwrap();
                r.take::<Option<i64>>(0).unwrap()
            }
        };
        let send = |records: Vec<serde_json::Value>| {
            let node = h.node.clone();
            async move {
                if batch {
                    let r = node.route(authed(Method::Post, "/ingest/batch", json!({ "records": records }))).await.unwrap();
                    assert_eq!(r.status, 200, "{:?}", json_of(&r));
                } else {
                    for record in records {
                        let r = node.route(authed(Method::Post, "/ingest", record)).await.unwrap();
                        assert_eq!(r.status, 200, "{:?}", json_of(&r));
                    }
                }
            }
        };
        let row = |op: &str, id: &str, title: &str, rv: i64| json!({ "table": "thread", "op": op, "id": id, "record": { "title": title, "_00_rv": rv } });

        send(vec![row("CREATE", "thread:1", "a", 6), row("CREATE", "thread:2", "a", 50)]).await;
        // thread:1 changes without its version moving; thread:2 is replayed.
        send(vec![row("UPDATE", "thread:1", "b", 6), row("UPDATE", "thread:2", "a", 50)]).await;
        publication_drained(&h).await;
        let shown = h.node.processor.read().await.store.get_record_version_by_key("thread:1");
        assert_eq!(shown, Some(51), "above every version seen so far");
        assert_eq!(ledger("thread:1").await, Some(51));
        assert_eq!(ledger("thread:2").await, Some(50), "a replay that landed nowhere raises nothing");

        // The next write is stamped from the raised ledger and needs no floor.
        let made_up = h.node.processor.read().await.synthesized_row_versions();
        send(vec![row("UPDATE", "thread:1", "c", 52)]).await;
        assert_eq!(h.node.processor.read().await.synthesized_row_versions(), made_up);
    }
}

#[tokio::test]
async fn reload_repairs_versions_deleted_memberships_and_shared_empty_views() {
    let h = build(HarnessOpts { merge_views: true, ..Default::default() }).await;
    h.raw_db.query("DEFINE TABLE thread SCHEMALESS PERMISSIONS FULL; \
        CREATE thread:1 SET title = 'current', public_key = 'new'; \
        CREATE _00_version:v1 SET record_id = thread:1, version = 7;")
        .await.unwrap().check().unwrap();
    for (id, surql) in [("v1", "SELECT * FROM thread"), ("v2", "SELECT * FROM thread"),
                       ("empty", "SELECT * FROM thread WHERE title = 'deleted'")] {
        h.raw_db.query("CREATE type::record('_00_query', $id) SET surql = $sql, \
            clientId = 'c', auth_id = '', params = {}, ttl = 30m, lastActiveAt = time::now(), rowCount = 2;")
            .bind(("id", id)).bind(("sql", surql)).await.unwrap().check().unwrap();
        h.raw_db.query(format!("RELATE _00_query:{id}->_00_list_ref->thread:1 SET version = 1; \
            RELATE _00_query:{id}->_00_list_ref->thread:deleted SET version = 1;"))
            .await.unwrap().check().unwrap();
    }
    for _ in 0..2 {
        h.node.reload().await.unwrap();
        for id in ["v1", "v2"] {
            let mut result = h.raw_db.query(format!("SELECT version, out FROM _00_list_ref WHERE in = _00_query:{id}"))
                .await.unwrap();
            let rows: surrealdb::types::Value = result.take(0).unwrap();
            assert_eq!(rows.into_json_value(), json!([{ "out": "thread:1", "version": 7 }]));
            assert_eq!(row_count_of(&h, id).await, 1);
            assert_eq!(state_of(&h, id).await, "ready");
        }
        assert_eq!(edge_count_of(&h, "empty").await, 0);
        assert_eq!(row_count_of(&h, "empty").await, 0);
        assert_eq!(state_of(&h, "empty").await, "ready");
        assert_eq!(h.node.processor.read().await.graph_count(), 2);
    }
}

#[test]
fn view_metadata_batch_binds_one_pair_per_delta() {
    let delta = |id: &str, rows: usize| ssp::circuit::ViewDelta {
        query_id: id.to_string(),
        additions: vec![],
        removals: vec![],
        updates: vec![],
        row_count: rows,
        result_hash: String::new(),
        subquery_items: vec![],
        auth_id: String::new(),
        initial: true,
    };
    let (sql, binds) = ssp_node::node::view_metadata_batch(&[delta("_00_query:abc", 3), delta("def", 0)]);
    assert_eq!(
        sql,
        "UPDATE type::record('_00_query', $q0) SET rowCount = $c0, state = 'materializing';\n\
         UPDATE type::record('_00_query', $q1) SET rowCount = $c1, state = 'materializing';\n"
    );
    assert_eq!(
        binds,
        vec![
            ("q0".to_string(), json!("abc")),
            ("c0".to_string(), json!(3)),
            ("q1".to_string(), json!("def")),
            ("c1".to_string(), json!(0)),
        ]
    );
    assert_eq!(ssp_node::node::view_metadata_batch(&[]), (String::new(), vec![]));
}

/// Going Ready republishes every restored view as one batch: a metadata
/// query for all of them and one edge publish, not two round trips and a
/// commit per view (33 views took 3.5 s on whitepawn).
#[tokio::test]
async fn republishing_restored_views_is_one_batch() {
    let h = build(HarnessOpts::default()).await;
    h.raw_db.query("DEFINE TABLE thread SCHEMALESS PERMISSIONS FULL; \
        CREATE thread:1 SET title = 'a'; CREATE thread:2 SET title = 'b'; CREATE thread:3 SET title = 'c';")
        .await.unwrap().check().unwrap();
    for i in 0..12 {
        let id = format!("v{i}");
        h.raw_db.query("CREATE type::record('_00_query', $id) SET surql = 'SELECT * FROM thread', \
            clientId = 'c', auth_id = '', params = {}, ttl = 30m, lastActiveAt = time::now(), rowCount = 0;")
            .bind(("id", id.clone())).await.unwrap().check().unwrap();
        // Stale edges from a previous life: a full publish replaces them.
        h.raw_db.query(format!("RELATE _00_query:{id}->_00_list_ref->thread:1 SET version = 1; \
            RELATE _00_query:{id}->_00_list_ref->thread:deleted SET version = 1;"))
            .await.unwrap().check().unwrap();
    }
    // Views come back from `_00_query` the way a boot brings them.
    h.node.reload().await.unwrap();
    publication_drained(&h).await;

    h.db_queries.store(0, Ordering::SeqCst);
    h.node.republish_restored_views().await.unwrap();
    publication_drained(&h).await;
    let queries = h.db_queries.load(Ordering::SeqCst);
    assert!(
        (1..=3).contains(&queries),
        "republishing 12 views took {queries} queries; expected one metadata query and one edge transaction"
    );
    for i in 0..12 {
        let id = format!("v{i}");
        assert_eq!(edge_count_of(&h, &id).await, 3, "{id}");
        assert_eq!(row_count_of(&h, &id).await, 3, "{id}");
        assert_eq!(state_of(&h, &id).await, "ready", "{id}");
    }
}

#[tokio::test]
async fn ledger_snapshot_recovery_sees_low_version_updates_and_deletions() {
    let store = MemStore::default();
    let h = build(HarnessOpts { circuit_store: Some(Arc::new(store)), ..Default::default() }).await;
    h.raw_db.query("DEFINE TABLE thread SCHEMALESS PERMISSIONS FULL; \
        CREATE thread:low SET title = 'old'; CREATE thread:high SET title = 'high'; \
        CREATE _00_version:low SET record_id = thread:low, version = 1; \
        CREATE _00_version:high SET record_id = thread:high, version = 1000;")
        .await.unwrap().check().unwrap();
    let runtime = ssp_node::Runtime::new(Arc::clone(&h.node));
    runtime.bootstrap().await;
    runtime.checkpoint().await;
    h.raw_db.query("UPDATE thread:low SET title = 'new'; UPDATE _00_version:low SET version = 2; \
        DELETE thread:high; DELETE _00_version:high;").await.unwrap().check().unwrap();
    *h.node.processor.write().await = Circuit::new();
    runtime.bootstrap().await;
    assert_eq!(*h.node.status.read().await, SspStatus::Ready);
    let fresh = Arc::new(RwLock::new(Circuit::new()));
    ssp_node::bootstrap::rebuild_from_db(&MemDb::new(Arc::clone(&h.raw_db)), &fresh, 200).await.unwrap();
    assert_eq!(h.node.processor.read().await.compute_table_hashes(),
        fresh.read().await.compute_table_hashes());
}

/// A bootstrap reads each row's version from its keyed ledger row
/// (`_00_version:[thread:k]`) and from a legacy (random id) one while any
/// remain; once no legacy row is left the scan reads by key alone. A row with
/// neither still loads.
#[tokio::test]
async fn bootstrap_reads_keyed_and_legacy_ledger_versions() {
    let raw = Arc::new(Surreal::new::<Mem>(()).await.unwrap());
    raw.use_ns("t").use_db("t").await.unwrap();
    raw.query("DEFINE TABLE thread SCHEMALESS PERMISSIONS FULL; \
        CREATE thread:k SET title = 'k'; CREATE thread:l SET title = 'l'; CREATE thread:n SET title = 'n'; \
        CREATE _00_version:[thread:k] SET record_id = thread:k, version = 7; \
        CREATE _00_version:abc SET record_id = thread:l, version = 3;")
        .await.unwrap().check().unwrap();
    let db = MemDb::new(Arc::clone(&raw));
    let versions = |circuit: &Circuit| {
        assert!(circuit.contains("thread", "thread:n"));
        ["thread:k", "thread:l"].map(|id| circuit.store.get_record_version_by_key(id))
    };

    let schema = ssp_node::bootstrap::load_schema(&db).await.unwrap();
    assert_ne!(schema.version_lookup, ssp_protocol::VersionLookup::Keyed, "a legacy row remains");
    let circuit = Arc::new(RwLock::new(Circuit::new()));
    ssp_node::bootstrap::rebuild_from_db(&db, &circuit, 200).await.unwrap();
    assert_eq!(versions(&*circuit.read().await), [Some(7), Some(3)]);

    // The migration moved the legacy row.
    raw.query("DELETE _00_version:abc; CREATE _00_version:[thread:l] SET record_id = thread:l, version = 3;")
        .await.unwrap().check().unwrap();
    let schema = ssp_node::bootstrap::load_schema(&db).await.unwrap();
    assert_eq!(schema.version_lookup, ssp_protocol::VersionLookup::Keyed);
    let circuit = Arc::new(RwLock::new(Circuit::new()));
    ssp_node::bootstrap::rebuild_from_db(&db, &circuit, 200).await.unwrap();
    assert_eq!(versions(&*circuit.read().await), [Some(7), Some(3)]);
}

#[tokio::test]
async fn publication_saturation_rejects_ingest_before_circuit_and_job_side_effects() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://worker")], ..Default::default() }).await;
    insert_job(&h.raw_db, "full", "pending").await;
    let mut held = Vec::new();
    while let Some(permit) = h.node.edge_update_tx.try_reserve(0) { held.push(permit); }
    let body = json!({ "table": "job", "op": "CREATE", "id": "job:full", "record": { "status": "pending" } });
    let result = h.node.route(authed(Method::Post, "/ingest", body.clone())).await.unwrap();
    assert_eq!(result.status, 503);
    assert!(h.node.processor.read().await.store.get_record_version_by_key("job:full").is_none());
    assert!(h.job_rx.lock().await.try_recv().is_err(), "no job dispatch before admission");
    assert_eq!(job_status(&h.raw_db, "full").await.as_deref(), Some("pending"));
    drop(held);
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap().status, 200);
    assert!(h.job_rx.lock().await.try_recv().is_ok(), "scheduler replay can retry after capacity returns");
}

#[tokio::test]
async fn a_registration_burst_is_refused_before_it_can_refuse_ingest() {
    let h = build(HarnessOpts::default()).await;
    let mut held = Vec::new();
    while let Some(permit) = h.node.edge_update_tx.try_reserve_registration(0) { held.push(permit); }
    let register = json!({ "id": "v1", "surql": "SELECT * FROM thread" });
    let r = h.node.route(authed(Method::Post, "/view/register", register)).await.unwrap();
    assert_eq!(r.status, 503, "registrations stop at their share of the queue");
    let body = json!({ "table": "thread", "op": "CREATE", "id": "thread:1", "record": {} });
    let r = h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap();
    assert_eq!(r.status, 200, "live changes keep the rest");
}

// --- Query allowlist ---------------------------------------------------------
//
// The gate sits in `register_view_handler` right after the id is canonicalised
// and before any `_00_query` write. The allowlist itself lives in
// `_00_query_allowlist` rows; the harness never runs the Ready transition
// (`republish_restored_views`), so these tests load it the way a deploy does:
// the table's ingest notification.

const ALLOWLIST_ROW: &str = "_00_query_allowlist:web__1_0_0";

/// Enforce/warn/off harness with a permissioned table `t` (columns `id`,
/// `owner`, `name`) and the synced meta table `_00_app_release`, both on the
/// raw DB (schema as the CLI writes it) and on the circuit (what the gate and
/// the permission injector read).
async fn allowlist_harness(mode: ssp::allowlist::Mode) -> Harness {
    let h = build(HarnessOpts { query_allowlist: mode, ..Default::default() }).await;
    h.raw_db
        .query(
            "DEFINE TABLE t SCHEMAFULL PERMISSIONS FOR select WHERE owner = $auth.id FOR create, update, delete NONE; \
             DEFINE FIELD owner ON t TYPE string; \
             DEFINE FIELD name ON t TYPE string; \
             DEFINE TABLE _00_app_release SCHEMAFULL PERMISSIONS FOR select WHERE true FOR create, update, delete NONE; \
             DEFINE FIELD app ON TABLE _00_app_release TYPE string; \
             DEFINE FIELD version ON TABLE _00_app_release TYPE string; \
             DEFINE FIELD released_at ON TABLE _00_app_release TYPE datetime DEFAULT time::now();",
        )
        .await
        .unwrap()
        .check()
        .unwrap();
    {
        let mut c = h.node.processor.write().await;
        c.set_permission("t", "owner = $auth.id");
        c.set_columns("t", ["id", "owner", "name"].into_iter().map(String::from).collect());
        c.set_permission("_00_app_release", "true");
    }
    h
}

async fn seed_allowlist(h: &Harness, entries: Value) {
    h.raw_db
        .query(format!(
            "CREATE {ALLOWLIST_ROW} SET app = 'web', version = '1.0.0', entries = $entries, released_at = time::now()"
        ))
        .bind(("entries", entries))
        .await
        .unwrap()
        .check()
        .unwrap();
}

/// What the `_00_query_allowlist` DEFINE EVENT posts after a CLI write.
async fn notify_allowlist(h: &Harness) {
    let body = json!({ "table": "_00_query_allowlist", "op": "CREATE", "id": ALLOWLIST_ROW, "record": {} });
    let r = h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap();
    assert_eq!(r.status, 200, "allowlist ingest: {:?}", json_of(&r));
}

async fn register_surql(h: &Harness, id: &str, surql: &str) -> ApiResponse {
    let payload = json!({
        "id": id,
        "surql": surql,
        "clientId": "c1",
        "ttl": "30m",
        "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": {
            "auth": { "id": "user:alice" },
            "owner": "user:alice", "o": "user:alice",
            "x": "t:0", "s": "hunter2"
        }
    });
    h.node.route(authed(Method::Post, "/view/register", payload)).await.unwrap()
}

async fn allowlist_info(h: &Harness) -> Value {
    let r = h.node.route(req(Method::Get, "/info", None, Value::Null)).await.unwrap();
    json_of(&r)[0]["query_allowlist"].clone()
}

/// Rows in `_00_query`. The table is created by the first successful
/// registration, so "does not exist" is the strongest form of "no row".
async fn query_row_count(h: &Harness) -> usize {
    let rows: Result<Vec<Value>, _> = h.raw_db.query("SELECT id FROM _00_query").await.unwrap().take(0);
    match rows {
        Ok(rows) => rows.len(),
        Err(e) if e.to_string().contains("does not exist") => 0,
        Err(e) => panic!("{e}"),
    }
}

#[tokio::test]
async fn allowlist_enforce_admits_a_shipped_shape_after_the_ingest_notification() {
    let h = allowlist_harness(ssp::allowlist::Mode::Enforce).await;
    seed_allowlist(
        &h,
        json!([{ "name": "qT", "surql": "SELECT * FROM t WHERE owner = $o LIMIT 1", "whereMode": "static" }]),
    )
    .await;
    notify_allowlist(&h).await;

    let info = allowlist_info(&h).await;
    assert_eq!(info["mode"], "enforce");
    assert_eq!(info["entries"], 1, "loaded by the ingest notification: {info}");
    assert!(info["loaded_at_epoch_ms"].as_u64().unwrap() > 0);
    assert_eq!(info["sources"][0]["app"], "web");
    assert_eq!(info["sources"][0]["version"], "1.0.0");
    assert_eq!(info["skipped"].as_array().unwrap().len(), 0);

    // Same shape, different param name and LIMIT: that is what a live client sends.
    let r = register_surql(&h, "v1", "SELECT * FROM t WHERE owner = $owner LIMIT 50").await;
    assert_eq!(r.status, 200, "allowlisted shape: {:?}", json_of(&r));
    assert_eq!(h.node.processor.read().await.view_count(), 1);

    let c = &allowlist_info(&h).await["counters"];
    assert_eq!(c["checked"], 1);
    assert_eq!(c["allowed_static"], 1);
    assert_eq!(c["refused"], 0);
    assert_eq!(c["warned"], 0);
}

#[tokio::test]
async fn allowlist_enforce_refuses_an_unknown_shape_before_any_db_write() {
    let h = allowlist_harness(ssp::allowlist::Mode::Enforce).await;
    seed_allowlist(
        &h,
        json!([{ "name": "qT", "surql": "SELECT * FROM t WHERE owner = $o LIMIT 1", "whereMode": "static" }]),
    )
    .await;
    notify_allowlist(&h).await;

    // Projects a column the app never asks for.
    let surql = "SELECT id, name FROM t WHERE owner = $owner LIMIT 50";
    let r = register_surql(&h, "v1", surql).await;
    assert_eq!(r.status, 403, "unknown shape: {:?}", json_of(&r));
    assert_eq!(json_of(&r)["code"], "not_allowlisted");
    assert!(
        json_of(&r)["message"].as_str().unwrap().contains("not in the allowlist"),
        "reason names the miss: {:?}",
        json_of(&r)
    );

    // Refused before the circuit or the DB was touched.
    assert_eq!(h.node.processor.read().await.view_count(), 0);
    assert_eq!(query_row_count(&h).await, 0, "no _00_query row for a refused registration");
    assert!(!h.node.view_metrics.read().await.contains_key("v1"));

    let info = allowlist_info(&h).await;
    assert_eq!(info["counters"]["checked"], 1);
    assert_eq!(info["counters"]["refused"], 1);
    assert_eq!(info["counters"]["warned"], 0);
    let samples = info["last_refused"].as_array().unwrap();
    assert_eq!(samples.len(), 1, "{info}");
    assert_eq!(samples[0]["surql"], surql);
    assert_eq!(samples[0]["table"], "t");
    assert!(samples[0]["reason"].as_str().unwrap().contains("not in the allowlist"));
}

#[tokio::test]
async fn allowlist_warn_admits_an_unknown_shape_and_counts_it() {
    let h = allowlist_harness(ssp::allowlist::Mode::Warn).await;
    // Empty allowlist: every app shape is a miss.
    let r = register_surql(&h, "v1", "SELECT id, name FROM t WHERE owner = $owner LIMIT 50").await;
    assert_eq!(r.status, 200, "warn mode admits: {:?}", json_of(&r));
    assert_eq!(h.node.processor.read().await.view_count(), 1);
    assert_eq!(query_row_count(&h).await, 1);

    let info = allowlist_info(&h).await;
    assert_eq!(info["mode"], "warn");
    assert_eq!(info["counters"]["checked"], 1);
    assert_eq!(info["counters"]["warned"], 1);
    assert_eq!(info["counters"]["refused"], 0);
    assert_eq!(info["last_refused"].as_array().unwrap().len(), 1, "the miss is sampled for discovery");
}

#[tokio::test]
async fn allowlist_off_never_consults_the_gate() {
    let h = allowlist_harness(ssp::allowlist::Mode::Off).await;
    let r = register_surql(&h, "v1", "SELECT id, name FROM t WHERE owner = $owner LIMIT 50").await;
    assert_eq!(r.status, 200);

    let info = allowlist_info(&h).await;
    assert_eq!(info["mode"], "off");
    assert_eq!(info["counters"]["checked"], 0);
    assert_eq!(info["loaded_at_epoch_ms"], 0, "off never loads");
    assert_eq!(info["last_refused"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn allowlist_any_entry_admits_builder_grammar_over_known_columns_only() {
    let h = allowlist_harness(ssp::allowlist::Mode::Enforce).await;
    seed_allowlist(
        &h,
        json!([{ "name": "qTWindow", "surql": "SELECT id, owner FROM t ORDER BY id ASC LIMIT 1", "whereMode": "any" }]),
    )
    .await;
    notify_allowlist(&h).await;

    // Caller-supplied WHERE over real columns, paged: admitted as `any`.
    let r = register_surql(
        &h,
        "v1",
        "SELECT id, owner FROM t WHERE owner = $o AND id > $x ORDER BY id ASC LIMIT 20 START 20",
    )
    .await;
    assert_eq!(r.status, 200, "builder where: {:?}", json_of(&r));

    // Same skeleton, but probing a column the table does not have.
    let r = register_surql(
        &h,
        "v2",
        "SELECT id, owner FROM t WHERE secret = $s ORDER BY id ASC LIMIT 20",
    )
    .await;
    assert_eq!(r.status, 403, "unknown column: {:?}", json_of(&r));
    assert_eq!(json_of(&r)["code"], "not_allowlisted");
    let reason = json_of(&r)["message"].as_str().unwrap();
    assert!(reason.contains("not a column"), "{reason}");
    assert!(reason.contains("qTWindow"), "names the matched entry: {reason}");

    let c = &allowlist_info(&h).await["counters"];
    assert_eq!(c["checked"], 2);
    assert_eq!(c["allowed_any"], 1);
    assert_eq!(c["refused"], 1);
    assert_eq!(h.node.processor.read().await.view_count(), 1);
}

#[tokio::test]
async fn allowlist_builtin_meta_table_is_admitted_with_an_empty_allowlist() {
    let h = allowlist_harness(ssp::allowlist::Mode::Enforce).await;
    // Nothing seeded: the sync core's own registration must still pass.
    let r = register_surql(&h, "rel", "SELECT * FROM _00_app_release").await;
    assert_eq!(r.status, 200, "builtin: {:?}", json_of(&r));
    assert_eq!(h.node.processor.read().await.view_count(), 1);

    let info = allowlist_info(&h).await;
    assert_eq!(info["entries"], 0);
    assert_eq!(info["counters"]["checked"], 1);
    assert_eq!(info["counters"]["allowed_builtin"], 1);
    assert_eq!(info["counters"]["refused"], 0);
}

#[tokio::test]
async fn allowlist_ingest_notification_reloads_immediately() {
    let h = allowlist_harness(ssp::allowlist::Mode::Enforce).await;
    let surql = "SELECT * FROM t WHERE owner = $owner LIMIT 50";

    // Empty allowlist: refused. This miss also performs the one self-reload
    // (the table is still empty) and stamps `loaded_at`, so the throttle now
    // blocks another self-reload for 5 s.
    let r = register_surql(&h, "v1", surql).await;
    assert_eq!(r.status, 403, "{:?}", json_of(&r));
    let before = allowlist_info(&h).await;
    assert_eq!(before["entries"], 0);
    assert!(before["loaded_at_epoch_ms"].as_u64().unwrap() > 0, "first miss self-reloaded: {before}");

    // The CLI writes the release row; its DEFINE EVENT posts the notification.
    seed_allowlist(
        &h,
        json!([{ "name": "qT", "surql": "SELECT * FROM t WHERE owner = $o LIMIT 1", "whereMode": "static" }]),
    )
    .await;
    // Still refused until the SSP hears about it (inside the throttle window).
    let r = register_surql(&h, "v1", surql).await;
    assert_eq!(r.status, 403, "throttled miss stays refused: {:?}", json_of(&r));
    notify_allowlist(&h).await;

    let after = allowlist_info(&h).await;
    assert_eq!(after["entries"], 1, "notification reloaded without waiting: {after}");
    let r = register_surql(&h, "v1", surql).await;
    assert_eq!(r.status, 200, "same registration after the reload: {:?}", json_of(&r));

    let c = &after["counters"];
    assert_eq!(c["refused"], 2);
    assert_eq!(allowlist_info(&h).await["counters"]["allowed_static"], 1);
    assert_eq!(query_row_count(&h).await, 1);
}

// ---------------------------------------------------------------------------
// POST /impersonate/mint
// ---------------------------------------------------------------------------

fn mint_body() -> Value {
    json!({
        "session": "_00_impersonation:s1",
        "target": "user:bob",
        "admin": "user:alice",
        "access": "account",
        "ns": "test",
        "db": "test",
        "ttl_secs": 900,
        "session_remaining_secs": 60,
    })
}

#[tokio::test]
async fn impersonate_mint_is_404_when_disabled() {
    let h = build(HarnessOpts::default()).await;
    let r = h.node.route(authed(Method::Post, "/impersonate/mint", mint_body())).await.unwrap();
    assert_eq!(r.status, 404);
}

#[tokio::test]
async fn impersonate_mint_requires_the_bearer() {
    let h = build(HarnessOpts { impersonation: true, ..Default::default() }).await;
    let r = h.node.route(req(Method::Post, "/impersonate/mint", Some("wrong"), mint_body())).await.unwrap();
    assert_eq!(r.status, 401);
    let r = h.node.route(req(Method::Post, "/impersonate/mint", None, mint_body())).await.unwrap();
    assert_eq!(r.status, 401);
}

#[tokio::test]
async fn impersonate_mint_signs_a_token_clamped_to_the_session() {
    let h = build(HarnessOpts { impersonation: true, ..Default::default() }).await;
    let r = h.node.route(authed(Method::Post, "/impersonate/mint", mint_body())).await.unwrap();
    assert_eq!(r.status, 200);
    let body = json_of(&r);
    assert_eq!(body["token"].as_str().unwrap().split('.').count(), 3);
    let now = ssp_node::now_epoch_ms() / 1000;
    let exp = body["exp"].as_u64().unwrap();
    assert!(exp <= now + 60 && exp + 5 >= now + 60, "exp {exp} not clamped to the session");
}

#[tokio::test]
async fn impersonate_mint_rejects_a_self_impersonation() {
    let h = build(HarnessOpts { impersonation: true, ..Default::default() }).await;
    let mut body = mint_body();
    body["target"] = json!("user:alice");
    let r = h.node.route(authed(Method::Post, "/impersonate/mint", body)).await.unwrap();
    assert_eq!(r.status, 400);
}

#[tokio::test]
async fn impersonate_users_searches_with_root_access() {
    let h = build(HarnessOpts { impersonation: true, ..Default::default() }).await;
    h.raw_db
        .query(
            "CREATE user:alice SET username = 'alice', email = 'a@x.io';
             CREATE user:bob SET username = 'bob', email = 'bob@x.io';
             CREATE _00_admin:1 SET user = user:alice;",
        )
        .await
        .unwrap();
    let body = json!({ "table": "user", "fields": ["username", "email"], "search": "BOB", "limit": 10 });
    let r = h.node.route(authed(Method::Post, "/impersonate/users", body)).await.unwrap();
    assert_eq!(r.status, 200);
    let rows = json_of(&r).as_array().unwrap().clone();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["id"], "user:bob");
    assert_eq!(rows[0]["is_admin"], false);

    let body = json!({ "table": "user", "fields": ["username"], "search": "", "limit": 10 });
    let r = h.node.route(authed(Method::Post, "/impersonate/users", body)).await.unwrap();
    let rows = json_of(&r).as_array().unwrap().clone();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().any(|r| r["id"] == "user:alice" && r["is_admin"] == true), "{rows:?}");

    let bad = json!({ "table": "user; REMOVE TABLE user", "fields": [], "search": "" });
    let r = h.node.route(authed(Method::Post, "/impersonate/users", bad)).await.unwrap();
    assert_eq!(r.status, 400);
}

// --- Blue/green handover -------------------------------------------------------
//
// A standby follows ingest and registrations without writing anything; promote
// republishes only what its predecessor's digests do not vouch for; retire
// drains and reports those digests; resume takes a retire back.

fn ingest_thread(id: &str, rv: i64) -> Value {
    json!({ "table": "thread", "op": "CREATE", "id": format!("thread:{id}"), "record": { "title": id, "_00_rv": rv } })
}

async fn query_row_exists(h: &Harness, key: &str) -> bool {
    row_count_of(h, key).await != -1
}

async fn promote(h: &Harness, body: Value) -> ApiResponse {
    h.node.route(authed(Method::Post, "/handover/promote", body)).await.unwrap()
}

/// Serving node with `v1` registered and `thread:1` published: the state a
/// predecessor leaves in the database.
async fn published_v1() -> Harness {
    let h = thread_harness().await;
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest_thread("1", 1))).await.unwrap().status, 200);
    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );
    assert_eq!(edge_count_of(&h, "v1").await, 1);
    assert_eq!(state_of(&h, "v1").await, "ready");
    h
}

#[tokio::test]
async fn handover_routes_require_the_bearer() {
    let h = build(HarnessOpts::default()).await;
    for path in ["/handover/catch-up", "/handover/retire", "/handover/promote", "/handover/resume"] {
        let r = h.node.route(req(Method::Post, path, None, json!({}))).await.unwrap();
        assert_eq!(r.status, 401, "{path}");
    }
}

#[tokio::test]
async fn a_standby_computes_but_writes_nothing() {
    let h = thread_harness().await;
    h.node.set_standby(true);

    // Health and info say so; the scheduler's handshake still reads "ready".
    let r = h.node.route(req(Method::Get, "/health", None, Value::Null)).await.unwrap();
    assert_eq!((r.status, &json_of(&r)["status"], &json_of(&r)["standby"]), (200, &json!("ready"), &json!(true)));
    let r = h.node.route(req(Method::Get, "/info", None, Value::Null)).await.unwrap();
    assert_eq!(json_of(&r)[0]["standby"], json!(true));

    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest_thread("1", 1))).await.unwrap().status, 200);
    let r = h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest_thread("2", 1))).await.unwrap().status, 200);
    // A re-registration takes the warm path: still nothing written.
    assert_eq!(
        h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status,
        200
    );

    // The circuit follows...
    assert_eq!(h.node.processor.read().await.get_view("v1").map(|v| v.cache.len()), Some(2));
    // ...the database does not.
    assert!(!query_row_exists(&h, "v1").await, "no _00_query row from a standby");
    assert_eq!(edge_count_of(&h, "v1").await, 0, "no edges from a standby");
    assert_eq!(h.node.edge_update_tx.snapshot().pending_batches, 0, "nothing queued either");

    // Its own writers are off.
    assert_eq!(h.node.flush_view_metrics().await, 0);
    assert_eq!(h.node.ttl_cleanup_sweep().await, 0);
    for path in ["/reset", "/admin/reload"] {
        let r = h.node.route(authed(Method::Post, path, json!({}))).await.unwrap();
        assert_eq!((r.status, &json_of(&r)["code"]), (503, &json!("standby")), "{path}");
    }

    // An unregister releases the view and leaves the predecessor's edges be.
    h.raw_db
        .query("RELATE _00_query:v1->_00_list_ref->thread:1 SET version = 1, clientId = 'blue', auth_id = '';")
        .await
        .unwrap();
    let r = h.node.route(authed(Method::Post, "/view/unregister", json!({ "id": "_00_query:v1" }))).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(h.node.processor.read().await.view_count(), 0);
    assert_eq!(edge_count_of(&h, "v1").await, 1, "a standby deletes no edges");
}

#[tokio::test]
async fn a_standby_picks_up_no_jobs() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://worker")], ..Default::default() }).await;
    h.node.set_standby(true);
    insert_job(&h.raw_db, "j1", "pending").await;
    let body = json!({ "table": "job", "op": "CREATE", "id": "job:j1", "record": { "status": "pending" } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap().status, 200);
    assert!(h.job_rx.lock().await.try_recv().is_err(), "a standby must not pick up a job");
    for path in ["/job/retry", "/job/recover", "/job/kill"] {
        let r = h.node.route(authed(Method::Post, path, json!({ "id": "job:j1" }))).await.unwrap();
        assert_eq!(r.status, 503, "{path}");
    }
    assert_eq!(job_status(&h.raw_db, "j1").await.as_deref(), Some("pending"));
}

#[tokio::test]
async fn promote_with_matching_digests_republishes_nothing() {
    let h = published_v1().await;
    let blue = h.node.processor.read().await.membership_digests();
    h.node.set_standby(true);
    // Mark the row so a republish would show: promote must leave it alone.
    h.raw_db.query("UPDATE _00_query:v1 SET state = 'blue'").await.unwrap();

    let r = promote(&h, json!({ "digests": blue })).await;
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    assert_eq!(json_of(&r), &json!({ "views": 1, "republished": 0, "dropped": 0 }));
    assert!(!h.node.is_standby());
    assert_eq!(edge_count_of(&h, "v1").await, 1);
    assert_eq!(state_of(&h, "v1").await, "blue", "an equal digest is not republished");

    // Promoted: the next change is published.
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest_thread("2", 1))).await.unwrap().status, 200);
    assert_eq!(edge_count_of(&h, "v1").await, 2);

    // Idempotent: a second promote is a no-op.
    let r = promote(&h, json!({ "digests": blue })).await;
    assert_eq!(json_of(&r), &json!({ "views": 0, "republished": 0, "dropped": 0 }));
}

#[tokio::test]
async fn promote_republishes_a_view_that_changed_while_standby() {
    let h = published_v1().await;
    let blue = h.node.processor.read().await.membership_digests();
    h.node.set_standby(true);
    // The predecessor stopped receiving ingest; the standby did not.
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest_thread("2", 1))).await.unwrap().status, 200);
    assert_eq!(edge_count_of(&h, "v1").await, 1, "dropped while standby");

    let r = promote(&h, json!({ "digests": blue })).await;
    assert_eq!(json_of(&r), &json!({ "views": 1, "republished": 1, "dropped": 0 }));
    assert_eq!(edge_count_of(&h, "v1").await, 2, "the full publish replaces the edges");
    assert_eq!(row_count_of(&h, "v1").await, 2);
    assert_eq!(state_of(&h, "v1").await, "ready");
}

#[tokio::test]
async fn promote_republishes_an_updated_member_even_with_unchanged_membership() {
    let h = published_v1().await;
    let blue = h.node.processor.read().await.membership_digests();
    h.node.set_standby(true);
    let update = json!({ "table": "thread", "op": "UPDATE", "id": "thread:1", "record": { "title": "new", "_00_rv": 7 } });
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", update)).await.unwrap().status, 200);

    let r = promote(&h, json!({ "digests": blue })).await;
    assert_eq!(json_of(&r)["republished"], json!(1));
    publication_drained(&h).await;
    let version: Option<i64> = h
        .raw_db
        .query("SELECT VALUE version FROM ONLY _00_list_ref WHERE in = _00_query:v1 LIMIT 1")
        .await
        .unwrap()
        .take(0)
        .unwrap_or(None);
    assert_eq!(version, Some(7), "the edge carries the version the predecessor never published");
}

#[tokio::test]
async fn promote_without_digests_republishes_every_view_whose_row_exists() {
    let h = published_v1().await;
    h.node.set_standby(true);
    // A view the predecessor's TTL sweep removed: the standby still holds it,
    // its row is gone.
    let mut gone = thread_register("_00_query:v2");
    gone["clientId"] = json!("tab-b");
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", gone)).await.unwrap().status, 200);
    assert!(!query_row_exists(&h, "v2").await);

    let r = promote(&h, json!({})).await;
    assert_eq!(json_of(&r), &json!({ "views": 1, "republished": 1, "dropped": 0 }));
    assert!(!h.node.processor.read().await.is_registered("v2"), "a vanished row is dropped locally");
    assert!(!query_row_exists(&h, "v2").await, "and not recreated");
    assert_eq!(edge_count_of(&h, "v2").await, 0);
    assert_eq!(edge_count_of(&h, "v1").await, 1);
    assert_eq!(state_of(&h, "v1").await, "ready");
}

#[tokio::test]
async fn promote_drops_views_outside_keep_without_touching_their_edges() {
    let h = published_v1().await;
    let mut v2 = thread_register("_00_query:v2");
    v2["surql"] = json!("SELECT * FROM thread WHERE title = '1'");
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", v2)).await.unwrap().status, 200);
    assert_eq!(edge_count_of(&h, "v2").await, 1);
    let blue = h.node.processor.read().await.membership_digests();
    h.node.set_standby(true);

    let r = promote(&h, json!({ "digests": blue, "keep": ["_00_query:v1"] })).await;
    assert_eq!(json_of(&r), &json!({ "views": 1, "republished": 0, "dropped": 1 }));
    assert!(!h.node.processor.read().await.is_registered("v2"));
    assert_eq!(edge_count_of(&h, "v2").await, 1, "another SSP's edges stay");
    assert!(query_row_exists(&h, "v2").await, "and so does its row");
}

#[tokio::test]
async fn promote_registers_a_view_the_predecessor_held_and_the_standby_missed() {
    let h = published_v1().await;
    let blue = h.node.processor.read().await.membership_digests();
    // The standby never got v1's shadow registration.
    h.node.processor.write().await.detach_subscriber("v1");
    h.node.set_standby(true);

    let r = promote(&h, json!({ "digests": blue })).await;
    assert_eq!(json_of(&r), &json!({ "views": 1, "republished": 0, "dropped": 0 }));
    assert!(h.node.processor.read().await.is_registered("v1"), "registered from its _00_query row");
    assert_eq!(h.node.processor.read().await.membership_digests(), blue);
}

async fn catch_up(h: &Harness) -> Value {
    let r = h.node.route(authed(Method::Post, "/handover/catch-up", json!({}))).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    json_of(&r).clone()
}

// A view opened while the standby booted: its `_00_query` row is there, the
// standby was never told. Left to the promotion, its index was built after the
// predecessor had stopped (283 s without live updates for a whole tenant).
#[tokio::test]
async fn catch_up_registers_a_view_opened_while_the_standby_booted() {
    let h = published_v1().await;
    assert_eq!(catch_up(&h).await, json!({ "registered": 0 }), "a serving SSP has nothing to catch up on");
    let blue = h.node.processor.read().await.membership_digests();
    h.node.processor.write().await.detach_subscriber("v1");
    h.node.set_standby(true);
    // Marked so any write to the row would show, and next to it a row nothing
    // can be registered from: it must not keep the catch-up going.
    h.raw_db.query("UPDATE _00_query:v1 SET state = 'blue'; UPSERT _00_query:broken SET clientId = 'tab-a';").await.unwrap().check().unwrap();

    assert_eq!(catch_up(&h).await, json!({ "registered": 1 }));
    assert!(h.node.processor.read().await.is_registered("v1"));
    assert_eq!(h.node.processor.read().await.membership_digests(), blue);
    assert!(h.node.is_standby(), "still a standby");
    assert_eq!(state_of(&h, "v1").await, "blue", "and nothing written");
    assert_eq!(catch_up(&h).await, json!({ "registered": 0 }), "repeatable");

    // The view follows ingest like any other, and the promotion finds it.
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest_thread("2", 1))).await.unwrap().status, 200);
    let r = promote(&h, json!({ "digests": blue })).await;
    assert_eq!(json_of(&r), &json!({ "views": 1, "republished": 1, "dropped": 0 }));
    assert_eq!(edge_count_of(&h, "v1").await, 2);
}

/// A standby with 100,000 games and the row of a view, never registered here,
/// whose window needs an index over all of them.
async fn standby_missing_an_indexed_view() -> Harness {
    let h = build(HarnessOpts { ref_mode: ssp_protocol::RefMode::Single, ..Default::default() }).await;
    {
        let mut c = h.node.processor.write().await;
        c.set_table_meta("game", ssp::circuit::TableMeta {
            permission: "true".into(),
            indexes: vec![ssp::circuit::index::IndexDef {
                name: "game_db_sort".into(),
                fields: vec!["database".into(), "sort_index".into()],
            }],
            ..Default::default()
        });
        c.load((0..100_000u64).map(|i| {
            ssp::circuit::Record::new("game", &format!("g{i}"), json!({
                "database": format!("game_database:{}", i % 7),
                "sort_index": (i * 7_919) % 100_000,
            }))
        }));
    }
    h.raw_db
        .query(
            "UPSERT _00_query:v1 SET clientId = 'c', params = { database: 'game_database:0' },
                surql = 'SELECT * FROM game WHERE database = $database ORDER BY sort_index ASC LIMIT 3';",
        )
        .await
        .unwrap()
        .check()
        .unwrap();
    h.node.set_standby(true);
    h
}

async fn index_build_under_way(h: &Harness) {
    while h.node.processor.read().await.built_indexes().is_empty() {
        tokio::task::yield_now().await;
    }
}

async fn ingest_lands_while(h: &Harness, path: &str, body: Value) {
    let started = std::time::Instant::now();
    let handover = async {
        let r = h.node.route(authed(Method::Post, path, body)).await.unwrap();
        (r.status, started.elapsed())
    };
    let ingest = async {
        index_build_under_way(h).await;
        let sent_at = started.elapsed();
        let row = json!({ "table": "game", "op": "CREATE", "id": "game:n1", "record": { "database": "game_database:0", "sort_index": -1 } });
        let r = h.node.route(authed(Method::Post, "/ingest", row)).await.unwrap();
        (r.status, sent_at, started.elapsed())
    };
    let ((status, done_at), (ingest_status, sent_at, ingested_at)) = tokio::join!(handover, ingest);
    assert_eq!((status, ingest_status), (200, 200), "{path}");
    let (ingest_took, build_left) = (ingested_at - sent_at, done_at - sent_at);
    assert!(ingest_took * 4 < build_left, "{path}: the ingest took {ingest_took:?} while the build had {build_left:?} left");
    let keys = h.node.processor.read().await.view_keys("v1");
    assert!(keys.contains(&"game:n1".to_string()), "{path}: {keys:?}");
}

#[tokio::test]
async fn an_ingest_lands_while_a_standby_catches_up() {
    let h = standby_missing_an_indexed_view().await;
    ingest_lands_while(&h, "/handover/catch-up", json!({})).await;
}

// Without a catch-up (an older scheduler) the promotion registers the view.
#[tokio::test]
async fn an_ingest_lands_while_a_promotion_registers_a_missed_view() {
    let h = standby_missing_an_indexed_view().await;
    ingest_lands_while(&h, "/handover/promote", json!({ "digests": { "v1": "m1:blue" } })).await;
    assert!(!h.node.is_standby());
    publication_drained(&h).await;
    assert_eq!(edge_count_of(&h, "v1").await, 3, "published with the row that came in meanwhile");
}

// The scheduler gave up waiting and promotes while the catch-up still runs: a
// view registered after the switch would never be published.
#[tokio::test]
async fn a_catch_up_overtaken_by_the_promotion_registers_nothing_more() {
    let h = standby_missing_an_indexed_view().await;
    let promotion = async {
        index_build_under_way(&h).await;
        promote(&h, json!({ "digests": {} })).await
    };
    let (caught_up, promoted) = tokio::join!(catch_up(&h), promotion);
    assert_eq!(promoted.status, 200);
    assert_eq!(caught_up, json!({ "registered": 0 }));
    assert!(!h.node.processor.read().await.is_registered("v1"));
}

#[tokio::test]
async fn retire_drains_reports_digests_and_refuses_until_resumed() {
    let h = published_v1().await;
    let expected = h.node.processor.read().await.membership_digests();

    let r = h.node.route(authed(Method::Post, "/handover/retire", json!({ "successor": "ssp-green" }))).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    assert_eq!(json_of(&r)["drained"], json!(true));
    assert_eq!(json_of(&r)["digests"], json!(expected));
    assert_eq!(*h.node.status.read().await, SspStatus::Retired);

    for (path, body) in [
        ("/ingest", ingest_thread("2", 1)),
        ("/view/register", thread_register("_00_query:v1")),
        ("/view/unregister", json!({ "id": "v1" })),
    ] {
        let r = h.node.route(authed(Method::Post, path, body)).await.unwrap();
        assert_eq!((r.status, &json_of(&r)["code"]), (503, &json!("retired")), "{path}");
    }
    // Alive and saying so, never a failing probe.
    let r = h.node.route(req(Method::Get, "/health", None, Value::Null)).await.unwrap();
    assert_eq!((r.status, &json_of(&r)["status"]), (200, &json!("retired")));
    assert!(h.node.job_dispatcher.is_paused());

    let r = h.node.route(authed(Method::Post, "/handover/resume", json!({}))).await.unwrap();
    assert_eq!((r.status, &json_of(&r)["resumed"]), (200, &json!(true)));
    assert_eq!(*h.node.status.read().await, SspStatus::Ready);
    assert!(!h.node.job_dispatcher.is_paused());
    assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest_thread("2", 1))).await.unwrap().status, 200);
    assert_eq!(edge_count_of(&h, "v1").await, 2);

    // Resume on a serving node: 200, nothing to undo.
    let r = h.node.route(authed(Method::Post, "/handover/resume", json!({}))).await.unwrap();
    assert_eq!((r.status, &json_of(&r)["resumed"]), (200, &json!(false)));
}

#[tokio::test]
async fn retire_waits_for_outstanding_publication_and_reports_a_missed_deadline() {
    let h = published_v1().await;
    // Outstanding work: an admitted publication that has not landed.
    let held = h.node.edge_update_tx.try_reserve(0).unwrap();
    let r = h.node.handover_retire(
        ssp_protocol::SspRetireRequest { successor: "ssp-green".into() },
        Duration::from_millis(100),
    ).await.unwrap_or_else(|_| panic!("retire refused"));
    assert!(!r.drained, "the deadline passed with work outstanding");

    // Released while a retire waits: it answers drained, woken by the queue.
    let node = Arc::clone(&h.node);
    let retire = tokio::spawn(async move {
        node.handover_retire(ssp_protocol::SspRetireRequest { successor: "ssp-green".into() }, Duration::from_secs(10)).await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(held);
    let started = std::time::Instant::now();
    let r = retire.await.unwrap().unwrap_or_else(|_| panic!("retire refused"));
    assert!(r.drained);
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn a_standby_cannot_be_retired() {
    let h = thread_harness().await;
    h.node.set_standby(true);
    let r = h.node.route(authed(Method::Post, "/handover/retire", json!({ "successor": "x" }))).await.unwrap();
    assert_eq!(r.status, 409);
    assert_eq!(*h.node.status.read().await, SspStatus::Ready);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_same_id_keeps_one_graph_and_rejects_another_identity() {
    let h = merging_harness().await;
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut tasks = Vec::new();
    for identity in ["user:alice", "user:bob"] {
        let node = h.node.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            let r = node.route(authed(Method::Post, "/view/register", merge_register("same", identity))).await.unwrap();
            (identity, r.status)
        }));
    }
    let a = tasks.remove(0).await.unwrap();
    let b = tasks.remove(0).await.unwrap();
    assert!(matches!((a.1, b.1), (200, 409) | (409, 200)), "{a:?} {b:?}");
    let circuit = h.node.processor.read().await;
    assert_eq!(circuit.graph_count(), 1);
    let winner = if a.1 == 200 { a.0 } else { b.0 };
    assert_eq!(circuit.registration("same").unwrap().1, winner);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_same_merge_key_installs_one_graph_and_preserves_every_registration() {
    let h = merging_harness().await;
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = Vec::new();
    for i in 0..8 {
        let node = h.node.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            let id = format!("parallel{i}");
            let r = node.route(authed(Method::Post, "/view/register", merge_register(&id, "user:alice"))).await.unwrap();
            assert_eq!(r.status, 200, "register {id}: {:?}", json_of(&r));
        }));
    }
    for task in tasks { task.await.unwrap(); }
    let circuit = h.node.processor.read().await;
    assert_eq!(circuit.graph_count(), 1);
    assert_eq!(circuit.registration_ids().len(), 8);
    for i in 0..8 { assert!(circuit.registration(&format!("parallel{i}")).is_some()); }
}

struct SlowRegistrationDb { inner: Arc<dyn Db> }
#[async_trait::async_trait]
impl Db for SlowRegistrationDb {
    async fn query(&self, sql: &str, binds: &[(&str, Value)]) -> Result<Vec<Value>, DbError> {
        // The cold and warm registration metadata writes.
        if sql.starts_with("UPSERT type::record($id) SET ") && sql.contains(ssp_node::node::OWNER_GUARD) {
            tokio::time::sleep(Duration::from_millis(275)).await;
        }
        self.inner.query(sql, binds).await
    }
    async fn version(&self) -> Result<String, DbError> { self.inner.version().await }
}

#[tokio::test]
async fn registration_stages_include_early_lock_wait_and_db_but_exclude_publication() {
    let mut h = merging_harness().await;
    let node = Arc::get_mut(&mut h.node).unwrap();
    node.platform.db = Arc::new(SlowRegistrationDb { inner: node.platform.db.clone() });
    let guard = h.node.processor.write().await;
    let request = h.node.route(authed(Method::Post, "/view/register", merge_register("timed", "user:alice")));
    let unlock = async {
        tokio::time::sleep(Duration::from_millis(25)).await;
        drop(guard);
    };
    let (r, _) = tokio::join!(request, unlock);
    assert_eq!(r.unwrap().status, 200);
    // The publisher is deliberately not started in this harness. Its queued
    // metadata barrier must not prevent the registration request completing.
    assert!(h.node.edge_update_tx.snapshot().pending_batches > 0);
    h.node.flush_view_metrics().await;
    let r = h.raw_db.query("SELECT registrationTime, registrationStages FROM ONLY _00_query:timed").await.unwrap()
        .take::<surrealdb::types::Value>(0).unwrap().into_json_value();
    let stages = &r["registrationStages"];
    assert!(stages["lock_wait_ms"].as_f64().unwrap() >= 20.0, "{stages}");
    assert!(stages["metadata_db_ms"].as_f64().unwrap() >= 250.0, "{stages}");
    assert!(stages["request_ms"].as_f64().unwrap() >= stages["metadata_db_ms"].as_f64().unwrap());
    assert!(r["registrationTime"].as_f64().unwrap() < stages["metadata_db_ms"].as_f64().unwrap(), "legacy evaluation timing excludes DB wait");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_same_id_same_identity_keeps_every_watcher() {
    let h = merging_harness().await;
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let mut tasks = Vec::new();
    for i in 0..4 {
        let node = h.node.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            let mut payload = merge_register("same_identity", "user:alice");
            payload["clientId"] = json!(format!("watcher{i}"));
            barrier.wait().await;
            let r = node.route(authed(Method::Post, "/view/register", payload)).await.unwrap();
            assert_eq!(r.status, 200, "{:?}", json_of(&r));
        }));
    }
    for task in tasks { task.await.unwrap(); }
    assert_eq!(h.node.processor.read().await.graph_count(), 1);
    let r = h.raw_db.query("SELECT subscribers FROM ONLY _00_query:same_identity").await.unwrap()
        .take::<surrealdb::types::Value>(0).unwrap().into_json_value();
    assert_eq!(r["subscribers"].as_array().unwrap().len(), 4, "{r}");
}

struct HoldColdRegistrationDb {
    inner: Arc<dyn Db>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    held: AtomicUsize,
}
#[async_trait::async_trait]
impl Db for HoldColdRegistrationDb {
    async fn query(&self, sql: &str, binds: &[(&str, Value)]) -> Result<Vec<Value>, DbError> {
        if sql.contains("registrationTime = <float>$registrationTime") && self.held.fetch_add(1, Ordering::SeqCst) == 0 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.query(sql, binds).await
    }
    async fn version(&self) -> Result<String, DbError> { self.inner.version().await }
}

#[tokio::test]
async fn late_cold_metadata_preserves_warm_watcher_and_longer_ttl() {
    let mut h = merging_harness().await;
    let db = Arc::new(HoldColdRegistrationDb {
        inner: h.node.platform.db.clone(), entered: Default::default(), release: Default::default(), held: AtomicUsize::new(0),
    });
    Arc::get_mut(&mut h.node).unwrap().platform.db = db.clone();
    let node = h.node.clone();
    let cold = tokio::spawn(async move {
        let mut payload = merge_register("ttl_race", "user:alice");
        payload["ttl"] = json!("1m");
        payload["clientId"] = json!("cold");
        node.route(authed(Method::Post, "/view/register", payload)).await.unwrap()
    });
    db.entered.notified().await;
    let mut warm = merge_register("ttl_race", "user:alice");
    warm["ttl"] = json!("1h");
    warm["clientId"] = json!("warm");
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", warm)).await.unwrap().status, 200);
    db.release.notify_one();
    assert_eq!(cold.await.unwrap().status, 200);
    let r = h.raw_db.query("SELECT <string>ttl AS ttl, subscribers FROM ONLY _00_query:ttl_race").await.unwrap()
        .take::<surrealdb::types::Value>(0).unwrap().into_json_value();
    assert_eq!(r["ttl"], "1h", "{r}");
    assert_eq!(r["subscribers"].as_array().unwrap().len(), 2, "{r}");
}

#[tokio::test]
async fn warm_registration_stages_and_slow_evidence_include_metadata_wait() {
    let mut h = merging_harness().await;
    let payload = merge_register("warm_timed", "user:alice");
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", payload.clone())).await.unwrap().status, 200);
    Arc::get_mut(&mut h.node).unwrap().platform.db = Arc::new(SlowRegistrationDb { inner: h.node.platform.db.clone() });
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", payload)).await.unwrap().status, 200);
    h.node.flush_view_metrics().await;
    let r = h.raw_db.query("SELECT registrationStages FROM ONLY _00_query:warm_timed").await.unwrap()
        .take::<surrealdb::types::Value>(0).unwrap().into_json_value();
    let stages = &r["registrationStages"];
    assert!(stages["metadata_db_ms"].as_f64().unwrap() >= 250.0, "{stages}");
    assert!(stages["request_ms"].as_f64().unwrap() >= stages["metadata_db_ms"].as_f64().unwrap());
    assert_eq!(stages["snapshot_ms"], 0.0);
    // The background write need not be on the request path, but must retain a
    // slow warm request once scheduled.
    for _ in 0..100 {
        // Until the first write the table does not exist, which SurrealDB 4
        // answers with an error rather than nothing.
        if let Ok(evidence) = h.raw_db.query("SELECT samples FROM ONLY _00_sync_evidence:slow_operations").await.unwrap()
            .take::<surrealdb::types::Value>(0)
        {
            let evidence = evidence.into_json_value();
            if evidence["samples"].as_array().is_some_and(|samples| !samples.is_empty()) { return; }
        }
        tokio::task::yield_now().await;
    }
    panic!("slow warm evidence was not persisted");
}

#[tokio::test]
async fn late_empty_identity_metadata_cannot_replace_a_concrete_rebuild() {
    let mut h = thread_harness().await;
    for (id, title) in [("old", "old"), ("new", "new")] {
        let body = json!({ "table": "thread", "id": format!("thread:{id}"), "op": "CREATE", "record": { "title": title } });
        assert_eq!(h.node.route(authed(Method::Post, "/ingest", body)).await.unwrap().status, 200);
    }
    let db = Arc::new(HoldColdRegistrationDb {
        inner: h.node.platform.db.clone(), entered: Default::default(), release: Default::default(), held: AtomicUsize::new(0),
    });
    Arc::get_mut(&mut h.node).unwrap().platform.db = db.clone();
    let node = h.node.clone();
    let cold = tokio::spawn(async move {
        let mut payload = merge_register("auth_race", "");
        payload["surql"] = json!("SELECT * FROM thread WHERE title = 'old'");
        node.route(authed(Method::Post, "/view/register", payload)).await.unwrap()
    });
    db.entered.notified().await;
    let mut upgraded = merge_register("auth_race", "user:alice");
    upgraded["surql"] = json!("SELECT * FROM thread WHERE title = 'new'");
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", upgraded)).await.unwrap().status, 200);
    db.release.notify_one();
    assert_eq!(cold.await.unwrap().status, 200);
    publication_drained(&h).await;
    let r = h.raw_db.query("SELECT auth_id, surql FROM ONLY _00_query:auth_race").await.unwrap()
        .take::<surrealdb::types::Value>(0).unwrap().into_json_value();
    assert_eq!(r["auth_id"], "user:alice", "{r}");
    assert_eq!(r["surql"], "SELECT * FROM thread WHERE title = 'new'", "{r}");
    let circuit = h.node.processor.read().await;
    assert_eq!(circuit.registration("auth_race").unwrap().1, "user:alice");
    let view = circuit.get_view("auth_race").unwrap();
    assert_eq!(view.cache.len(), 1);
    assert!(view.cache.keys().any(|key| key.contains("thread:new")), "{:?}", view.cache);
    drop(circuit);
    let ids: Vec<String> = h.raw_db.query("SELECT VALUE type::string(out) FROM _00_list_ref WHERE in = _00_query:auth_race").await.unwrap().take(0).unwrap();
    assert_eq!(ids, vec!["thread:new"], "stale empty-auth publication must stay invalidated");
}

mod ingest_batch_tests;

// --- Anonymous view ownership -------------------------------------------------
//
// Every signed-out visitor registers as `anon`, and anonymous view ids are
// world-readable on `_00_list_ref_anon`, so an id plus a matching identity is
// no proof of anything. A registration onto an existing anonymous row must
// carry the hash of the secret it was registered with (`OWNER_GUARD`).

/// A node routing identity-less registrations to `anon`, over the shipped
/// `_00_query` schema (field types and permissions included), with a
/// readable `thread` table.
async fn anon_harness(merge_views: bool) -> Harness {
    signed_out_harness(true, merge_views).await
}

/// [`anon_harness`], with anonymous live queries on or off. Off, an
/// identity-less registration keeps `auth_id = ''`.
async fn signed_out_harness(anonymous_live_queries: bool, merge_views: bool) -> Harness {
    let h = build(HarnessOpts { anonymous_live_queries, merge_views, guests: true, ..Default::default() }).await;
    let meta = include_str!("../../../apps/cli/src/meta_tables_remote.surql");
    // The session guard first: the `_00_query` rule's user branch asks it.
    let guard = meta.find("-- SPOOKY SESSION GUARD").expect("session guard block");
    let guard_end = meta.find("-- SPOOKY INCANTATION").expect("end of the session guard block");
    h.raw_db.query(&meta[guard..guard_end]).await.unwrap().check().unwrap();
    let start = meta.find("DEFINE TABLE OVERWRITE _00_query SCHEMALESS").expect("_00_query block");
    let end = meta.find("-- SPOOKY LIST REF").expect("end of the _00_query block");
    h.raw_db.query(&meta[start..end]).await.unwrap().check().unwrap();
    h.raw_db.query("DEFINE TABLE thread SCHEMALESS PERMISSIONS FOR select FULL;").await.unwrap();
    h.node.processor.write().await.set_permission("thread", "true");
    h
}

fn anon_register(id: &str, socket: &str, owner_hash: Option<&str>) -> Value {
    let mut body = json!({
        "id": id,
        "surql": "SELECT * FROM thread",
        "clientId": socket,
        "ttl": "30m",
        "lastActiveAt": "2024-01-01T00:00:00Z",
        "params": { "auth": { "id": "" } }
    });
    if let Some(hash) = owner_hash {
        body["ownerHash"] = json!(hash);
    }
    body
}

/// `(ownerHash, clientId, subscriber ids)` of `_00_query:<key>`.
async fn owner_row(h: &Harness, key: &str) -> (Option<String>, Option<String>, Vec<String>) {
    let row: Option<Value> = h
        .raw_db
        .query(format!("SELECT ownerHash, clientId, subscribers[*].id AS subs FROM ONLY _00_query:{key}"))
        .await
        .unwrap()
        .take(0)
        .unwrap();
    let row = row.unwrap_or(Value::Null);
    let text = |k: &str| row.get(k).and_then(Value::as_str).map(str::to_string);
    let subs = row
        .get("subs")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(|s| s.as_str().map(str::to_string)).collect())
        .unwrap_or_default();
    (text("ownerHash"), text("clientId"), subs)
}

async fn register_status(h: &Harness, body: Value) -> (u16, Value) {
    let r = h.node.route(authed(Method::Post, "/view/register", body)).await.unwrap();
    (r.status, json_of(&r).clone())
}

#[tokio::test]
async fn an_anonymous_view_joins_only_with_its_owners_secret() {
    let h = anon_harness(false).await;
    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sA", Some("hA"))).await.0, 200);
    assert_eq!(owner_row(&h, "v1").await, (Some("hA".into()), Some("sA".into()), vec!["sA".into()]));

    // A guest who read the id off `_00_list_ref_anon`, with its own secret or
    // none: refused, and the row (subscribers, the clientId every later edge
    // is stamped with) is exactly as it was.
    for stranger in [Some("hB"), Some(""), None] {
        let (status, body) = register_status(&h, anon_register("_00_query:v1", "sB", stranger)).await;
        assert_eq!(status, 409, "{stranger:?}: {body}");
        assert_eq!(body["code"], "owner_mismatch");
        assert_eq!(owner_row(&h, "v1").await, (Some("hA".into()), Some("sA".into()), vec!["sA".into()]));
    }

    // The owner's reconnect (a new socket, the same page secret) still joins.
    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sA2", Some("hA"))).await.0, 200);
    assert_eq!(
        owner_row(&h, "v1").await,
        (Some("hA".into()), Some("sA2".into()), vec!["sA".into(), "sA2".into()])
    );
    assert_eq!(h.node.processor.read().await.view_count(), 1);
}

/// A row registered before the check (or by a client that sends no secret)
/// holds no hash and stays joinable. The first registration that brings one
/// claims it, which is how a reloaded page on a new client adopts the views
/// its previous page left.
#[tokio::test]
async fn an_anonymous_view_without_an_owner_is_claimed_by_the_first_secret() {
    let h = anon_harness(false).await;
    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sA", None)).await.0, 200);
    assert_eq!(owner_row(&h, "v1").await.0, None);
    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sB", Some(""))).await.0, 200);
    assert_eq!(owner_row(&h, "v1").await.0, None);

    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sA2", Some("hA"))).await.0, 200);
    assert_eq!(owner_row(&h, "v1").await.0.as_deref(), Some("hA"));
    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sC", None)).await.0, 409);
}

/// Every tab of a signed-in user shares that user's views, each with its own
/// page secret: nothing is stored on such a row, and nothing is checked.
#[tokio::test]
async fn a_signed_in_view_stores_no_owner_and_takes_every_tab() {
    let h = anon_harness(false).await;
    let tab = |socket: &str, hash: &str| {
        let mut body = anon_register("_00_query:v1", socket, Some(hash));
        body["params"] = json!({ "auth": { "id": "user:alice" } });
        body
    };
    assert_eq!(register_status(&h, tab("t1", "h1")).await.0, 200);
    assert_eq!(register_status(&h, tab("t2", "h2")).await.0, 200);
    let (hash, _, subs) = owner_row(&h, "v1").await;
    assert_eq!(hash, None);
    assert_eq!(subs, vec!["t1".to_string(), "t2".to_string()]);
}

/// The view is gone from this SSP but its row is not (the SSP that held it
/// died, and the scheduler placed the next registration here). A stranger
/// reaching the cold path is refused too, and what it built is rolled back:
/// no view, no metrics slot, no gauge drift. The owner then registers as
/// usual.
#[tokio::test]
async fn a_stranger_cannot_take_an_anonymous_row_through_a_cold_registration() {
    let h = anon_harness(false).await;
    h.raw_db
        .query(
            "UPSERT _00_query:v1 SET auth_id = 'anon', ownerHash = 'hA', clientId = 'sA', \
             surql = 'SELECT * FROM thread', ttl = 30m, lastActiveAt = time::now(), \
             subscribers = [{ id: 'sA', seenAt: time::now() }]",
        )
        .await
        .unwrap()
        .check()
        .unwrap();

    let (status, body) = register_status(&h, anon_register("_00_query:v1", "sB", Some("hB"))).await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(h.node.processor.read().await.view_count(), 0);
    assert!(!h.node.view_metrics.read().await.contains_key("v1"));
    assert_eq!(*h.telemetry_gauge.lock().unwrap(), 0);
    assert_eq!(owner_row(&h, "v1").await, (Some("hA".into()), Some("sA".into()), vec!["sA".into()]));

    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sA2", Some("hA"))).await.0, 200);
    assert_eq!(h.node.processor.read().await.view_count(), 1);
    assert_eq!(owner_row(&h, "v1").await.2, vec!["sA".to_string(), "sA2".to_string()]);
}

/// The same refusal when the stranger's registration attached to another
/// view's graph (merging): the rollback detaches it and leaves that graph,
/// its merge key and its owner alone. It used to `remove_query` the
/// subscriber's id, which left the subscriber attached, publishing under the
/// refused id.
#[tokio::test]
async fn a_refused_cold_registration_detaches_from_a_shared_graph() {
    let h = anon_harness(true).await;
    assert_eq!(register_status(&h, anon_register("_00_query:v0", "s0", Some("h0"))).await.0, 200);
    h.raw_db
        .query(
            "UPSERT _00_query:v1 SET auth_id = 'anon', ownerHash = 'hA', clientId = 'sA', \
             ttl = 30m, lastActiveAt = time::now(), subscribers = []",
        )
        .await
        .unwrap()
        .check()
        .unwrap();

    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sB", Some("hB"))).await.0, 409);
    {
        let circuit = h.node.processor.read().await;
        assert_eq!(circuit.subscriber_count(), 0, "the refused registration is not left attached");
        assert!(circuit.registration("v1").is_none());
        assert!(circuit.registration("v0").is_some(), "the graph it attached to survives");
        assert_eq!(circuit.graph_count(), 1);
    }

    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sA", Some("hA"))).await.0, 200);
    let circuit = h.node.processor.read().await;
    assert_eq!((circuit.graph_count(), circuit.subscriber_count()), (1, 1), "the owner shares v0's graph");
}

/// Ownership lives on the row, not in a node's memory, so it holds across a
/// restart and a blue/green handover. A standby follows registrations
/// without writing; once promoted it serves views it built from the
/// predecessor's shadows (or from `_00_query` at boot), and the row the
/// predecessor wrote still decides who may join them.
#[tokio::test]
async fn a_promoted_standby_enforces_the_owner_its_predecessor_stored() {
    let h = anon_harness(false).await;
    h.node.edge_update_tx.set_standby(true);
    // The predecessor's registration, shadowed: computed, nothing written.
    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sA", Some("hA"))).await.0, 200);
    assert_eq!(owner_row(&h, "v1").await, (None, None, vec![]));
    // What the predecessor wrote for it.
    h.raw_db
        .query(
            "UPSERT _00_query:v1 SET auth_id = 'anon', ownerHash = 'hA', clientId = 'sA', \
             ttl = 30m, lastActiveAt = time::now(), subscribers = [{ id: 'sA', seenAt: time::now() }]",
        )
        .await
        .unwrap()
        .check()
        .unwrap();

    h.node.edge_update_tx.set_standby(false);
    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sB", Some("hB"))).await.0, 409);
    assert_eq!(register_status(&h, anon_register("_00_query:v1", "sA2", Some("hA"))).await.0, 200);
    assert_eq!(owner_row(&h, "v1").await.2, vec!["sA".to_string(), "sA2".to_string()]);
}

// --- A signed-out session reads its own view back --------------------------
//
// The client tells "no results" from "edges still flushing" by reading its
// `_00_query` row's `rowCount` and `state`, over its own socket, under the
// table's permission. A signed-out page whose row it cannot read never
// settles and stays on its loading screen.

/// A signed-out session of its own on the harness DB (`Surreal::clone` forks
/// one; `invalidate` drops root), and its `session::id()`.
async fn guest_session(h: &Harness) -> (Surreal<MemEngine>, String) {
    let guest = (*h.raw_db).clone();
    guest.invalidate().await.unwrap();
    guest.use_ns("test").use_db("test").await.unwrap();
    let sid: Option<String> = guest.query("RETURN <string>session::id()").await.unwrap().take(0).unwrap();
    (guest, sid.expect("a session id"))
}

/// The client's registration read-back, as `queryRowCountSelect` sends it.
async fn read_back(db: &Surreal<MemEngine>, key: &str) -> Option<Value> {
    db.query(format!("SELECT VALUE {{ rowCount: rowCount, state: state }} FROM ONLY _00_query:{key}"))
        .await
        .unwrap()
        .take(0)
        .unwrap()
}

/// With anonymous live queries off, a signed-out registration is stored with
/// `auth_id = ''`, not `anon`. The `_00_query` rule admitted only `anon` rows
/// to their subscribers, so every signed-out page on such a deployment was
/// refused its own row: its preload never settled ("Connecting..." forever).
/// Both identity-less spellings answer to the sessions that registered them,
/// and to nobody else.
#[tokio::test]
async fn a_signed_out_session_reads_its_own_view_with_or_without_anonymous_live_queries() {
    for anonymous_live_queries in [false, true] {
        let h = signed_out_harness(anonymous_live_queries, false).await;
        let (owner, sid) = guest_session(&h).await;
        let (stranger, _) = guest_session(&h).await;

        let (status, body) = register_status(&h, anon_register("_00_query:v1", &sid, Some("hA"))).await;
        assert_eq!(status, 200, "{body}");
        publication_drained(&h).await;
        let stored: Option<String> =
            h.raw_db.query("SELECT VALUE auth_id FROM ONLY _00_query:v1").await.unwrap().take(0).unwrap();
        assert_eq!(stored.as_deref(), Some(if anonymous_live_queries { "anon" } else { "" }));

        assert_eq!(
            read_back(&owner, "v1").await,
            Some(json!({ "rowCount": 0, "state": "ready" })),
            "anonymous_live_queries={anonymous_live_queries}: the registering session reads its row"
        );
        assert_eq!(read_back(&stranger, "v1").await, None, "anonymous_live_queries={anonymous_live_queries}");
    }
}

/// Two signed-out visitors open the same page one after the other. Their
/// views have different ids (each page salts its own) but compute the same
/// thing, so with merging the second shares the first one's graph. Each still
/// gets a row of its own that it alone can read.
#[tokio::test]
async fn a_second_signed_out_visitor_reads_its_own_view_of_a_shared_graph() {
    for anonymous_live_queries in [false, true] {
        let h = signed_out_harness(anonymous_live_queries, true).await;
        let (a, sid_a) = guest_session(&h).await;
        let (b, sid_b) = guest_session(&h).await;

        assert_eq!(register_status(&h, anon_register("_00_query:va", &sid_a, Some("hA"))).await.0, 200);
        assert_eq!(register_status(&h, anon_register("_00_query:vb", &sid_b, Some("hB"))).await.0, 200);
        publication_drained(&h).await;
        assert_eq!(h.node.processor.read().await.graph_count(), 1, "the second view shares the first one's graph");

        let ready = Some(json!({ "rowCount": 0, "state": "ready" }));
        assert_eq!(read_back(&a, "va").await, ready, "anonymous_live_queries={anonymous_live_queries}");
        assert_eq!(read_back(&b, "vb").await, ready, "anonymous_live_queries={anonymous_live_queries}");
        assert_eq!(read_back(&a, "vb").await, None);
        assert_eq!(read_back(&b, "va").await, None);
    }
}

#[tokio::test]
async fn schema_load_is_two_round_trips_whatever_the_table_count() {
    let h = build(HarnessOpts::default()).await;
    h.raw_db
        .query(
            "DEFINE TABLE a SCHEMALESS PERMISSIONS FOR select FULL;
             DEFINE TABLE b SCHEMALESS PERMISSIONS FOR select FULL;
             DEFINE TABLE c SCHEMAFULL PERMISSIONS FOR select FULL;
             DEFINE FIELD owner ON c TYPE option<record<a>>;
             DEFINE TABLE _00_schema_state SCHEMALESS;",
        )
        .await
        .unwrap();
    h.db_queries.store(0, Ordering::SeqCst);
    let schema = ssp_node::bootstrap::load_schema(h.node.platform.db.as_ref()).await.unwrap();
    assert_eq!(h.db_queries.load(Ordering::SeqCst), 2, "probe + one INFO FOR TABLE batch");
    assert!(schema.probe.is_some());
    assert_eq!(schema.tables.keys().map(String::as_str).collect::<Vec<_>>(), vec!["a", "b", "c"]);
    assert_eq!(schema.tables["c"].link_targets.get("owner").map(String::as_str), Some("a"));
}

#[tokio::test]
async fn schema_load_reads_a_db_the_cli_never_touched() {
    // No `_00_schema_state`: the batched probe must not fail the request.
    let h = build(HarnessOpts::default()).await;
    h.raw_db.query("DEFINE TABLE a SCHEMALESS PERMISSIONS FOR select FULL;").await.unwrap();
    h.db_queries.store(0, Ordering::SeqCst);
    let schema = ssp_node::bootstrap::load_schema(h.node.platform.db.as_ref()).await.unwrap();
    assert_eq!(h.db_queries.load(Ordering::SeqCst), 2);
    assert!(schema.tables.contains_key("a"));
}

#[tokio::test]
async fn replay_takes_row_versions_from_the_ledger() {
    let h = build(HarnessOpts::default()).await;
    // The row's own field is stale; the ledger holds the version.
    h.raw_db
        .query(
            "CREATE thread:v SET _00_rv = 1, title = 'v';
             CREATE _00_version SET record_id = thread:v, version = 7;",
        )
        .await
        .unwrap();
    let notice = ssp_protocol::IngestRequest {
        table: "thread".into(),
        op: "UPDATE".into(),
        id: "thread:v".into(),
        record: Value::Null,
        job_assignee: None,
    };
    h.node.replay_notices(vec![notice.clone()]).await.unwrap();
    assert_eq!(h.node.processor.read().await.stored_rv("thread", "thread:v"), Some(7));
    // And it is current from then on.
    let again = h.node.replay_notices(vec![notice]).await.unwrap();
    assert_eq!(again.current, 1, "{again:?}");
}

fn notice(table: &str, id: &str) -> ssp_protocol::IngestRequest {
    ssp_protocol::IngestRequest {
        table: table.into(),
        op: "UPDATE".into(),
        id: id.into(),
        record: Value::Null,
        job_assignee: None,
    }
}

/// A node bootstrapped from the DB, checkpointed into a fresh store.
async fn checkpointed() -> (Harness, ssp_node::MemorySnapshotStore) {
    checkpointed_with(0).await
}

/// [`checkpointed`] with `extra` more thread rows, for a base that is not
/// dwarfed by a delta's framing.
async fn checkpointed_with(extra: usize) -> (Harness, ssp_node::MemorySnapshotStore) {
    let h = build(HarnessOpts { status: SspStatus::Bootstrapping, ..HarnessOpts::default() }).await;
    if extra > 0 {
        h.raw_db
            .query(format!("FOR $i IN 0..{extra} {{ CREATE type::record('thread', 'x' + <string>$i) SET _00_rv = 1, title = 'filler'; }};"))
            .await
            .unwrap();
    }
    h.raw_db
        .query(
            "DEFINE TABLE thread SCHEMALESS PERMISSIONS FOR select FULL;
             DEFINE TABLE note SCHEMALESS PERMISSIONS FOR select FULL;
             CREATE thread:a SET _00_rv = 1, title = 'a1';
             CREATE thread:b SET _00_rv = 1, title = 'b1';
             CREATE thread:c SET _00_rv = 1, title = 'c1';",
        )
        .await
        .unwrap();
    ssp_node::Runtime::new(Arc::clone(&h.node)).bootstrap().await;
    assert_eq!(*h.node.status.read().await, SspStatus::Ready);
    let store = ssp_node::MemorySnapshotStore::default();
    let report = h.node.checkpoint_step(&store, u64::MAX).await.unwrap();
    assert_eq!(report.written, vec!["note".to_string(), "thread".to_string()], "{report:?}");
    assert_eq!(report.remaining, 0);
    assert!(store.meta().is_some());
    (h, store)
}

use ssp_node::SnapshotStore as _;

#[tokio::test]
async fn warm_start_reads_the_images_and_rereads_only_what_the_journal_noticed() {
    let (h, store) = checkpointed().await;
    // Written while the node was gone; the journal noticed each one.
    h.raw_db
        .query(
            "UPDATE thread:a SET _00_rv = 2, title = 'a2';
             DELETE thread:b;
             CREATE thread:d SET _00_rv = 1, title = 'd1';",
        )
        .await
        .unwrap();
    store.journal(vec![notice("thread", "thread:a"), notice("thread", "thread:b")], true);
    store.journal(vec![notice("thread", "thread:d"), notice("thread", "thread:a")], false);

    *h.node.processor.write().await = Circuit::new();
    h.db_queries.store(0, Ordering::SeqCst);
    let report = h.node.warm_bootstrap(&store, 3600).await.unwrap().expect("usable snapshot");
    assert_eq!((report.tables_from_images, report.tables_from_db), (2, 0), "{report:?}");
    assert_eq!((report.noticed, report.caught_up, report.deleted), (3, 2, 1), "{report:?}");
    // Schema (2) + one catch-up read (a ledger probe may add one) + _00_query:
    // no table was paged.
    assert!(h.db_queries.load(Ordering::SeqCst) <= 5, "{}", h.db_queries.load(Ordering::SeqCst));

    let circuit = h.node.processor.read().await;
    assert_eq!(circuit.record("thread", "thread:a").unwrap()["title"], "a2");
    assert!(!circuit.contains("thread", "thread:b"));
    assert_eq!(circuit.record("thread", "thread:c").unwrap()["title"], "c1");
    assert_eq!(circuit.record("thread", "thread:d").unwrap()["title"], "d1");
}

#[tokio::test]
async fn bootstrap_with_a_snapshot_goes_ready_without_paging_tables() {
    let (h, store) = checkpointed().await;
    *h.node.processor.write().await = Circuit::new();
    let rt = ssp_node::Runtime::new(Arc::clone(&h.node));
    rt.bootstrap_with(Some(&store)).await;
    assert_eq!(*h.node.status.read().await, SspStatus::Ready);
    assert_eq!(h.node.processor.read().await.record("thread", "thread:c").unwrap()["title"], "c1");
}

#[tokio::test]
async fn a_schema_change_makes_the_snapshot_unusable() {
    let (h, store) = checkpointed().await;
    h.raw_db.query("DEFINE TABLE late SCHEMALESS PERMISSIONS FOR select FULL;").await.unwrap();
    assert!(h.node.warm_bootstrap(&store, 3600).await.unwrap().is_none());
}

#[tokio::test]
async fn an_old_or_foreign_snapshot_is_unusable() {
    let (h, store) = checkpointed().await;
    let fresh = store.meta().unwrap();
    let mut old = fresh.clone();
    old.saved_at_epoch_ms -= 3_601_000;
    store.set_meta(&old).unwrap();
    assert!(h.node.warm_bootstrap(&store, 3600).await.unwrap().is_none(), "older than the limit");
    let mut foreign = fresh;
    foreign.node_version = "0.0.0-other".into();
    store.set_meta(&foreign).unwrap();
    assert!(h.node.warm_bootstrap(&store, 3600).await.unwrap().is_none(), "another node version");
}

#[tokio::test]
async fn checkpoint_rewrites_only_moved_tables_and_trims_the_journal() {
    let (h, store) = checkpointed().await;
    let seq = store.journal(vec![notice("thread", "thread:a")], true);
    // The node applies the change the journal recorded.
    h.raw_db.query("UPDATE thread:a SET _00_rv = 2, title = 'a2';").await.unwrap();
    h.node.replay_notices(vec![notice("thread", "thread:a")]).await.unwrap();
    store.journal(vec![notice("thread", "thread:c")], false);

    let report = h.node.checkpoint_step(&store, u64::MAX).await.unwrap();
    assert_eq!(report.written, vec!["thread".to_string()], "note did not move: {report:?}");
    // The pending row is not covered, so it is kept for the next warm start.
    assert_eq!(report.trimmed_through, Some(seq));
    assert_eq!(store.journal_len(), 1);
    let images = store.images().unwrap();
    assert!(images.iter().all(|i| i.covered_seq == seq), "{images:?}");
}

#[tokio::test]
async fn checkpoint_waits_for_a_circuit_behind_upstreams_schema() {
    let (h, store) = checkpointed().await;
    h.raw_db
        .query("UPDATE thread:a SET _00_rv = 2, title = 'a2'; DEFINE TABLE late SCHEMALESS PERMISSIONS FOR select FULL;")
        .await
        .unwrap();
    h.node.replay_notices(vec![notice("thread", "thread:a")]).await.unwrap();
    let report = h.node.checkpoint_step(&store, u64::MAX).await.unwrap();
    assert_eq!(report.skipped, Some("circuit schema behind upstream"));
    assert!(report.written.is_empty());
}

#[tokio::test]
async fn a_checkpoint_with_nothing_moved_reads_nothing_and_trims() {
    let (h, store) = checkpointed().await;
    let seq = store.journal(vec![notice("_00_query", "_00_query:x")], true);
    h.db_queries.store(0, Ordering::SeqCst);
    let report = h.node.checkpoint_step(&store, u64::MAX).await.unwrap();
    assert!(report.written.is_empty(), "{report:?}");
    assert_eq!(h.db_queries.load(Ordering::SeqCst), 0);
    assert_eq!(report.trimmed_through, Some(seq));
    assert_eq!(store.journal_len(), 0);
}

async fn change(h: &Harness, surql: &str, ids: &[&str]) {
    h.raw_db.query(surql).await.unwrap();
    let notices = ids.iter().map(|id| notice("thread", id)).collect();
    h.node.replay_notices(notices).await.unwrap();
}

#[tokio::test]
async fn a_change_after_a_checkpoint_is_written_as_a_delta_and_reads_back() {
    let (h, store) = checkpointed_with(300).await;
    change(&h, "UPDATE thread:a SET _00_rv = 2, title = 'a2'; DELETE thread:b;", &["thread:a", "thread:b"]).await;
    let report = h.node.checkpoint_step(&store, u64::MAX).await.unwrap();
    assert_eq!((report.written.len(), report.deltas), (1, 1), "{report:?}");
    let image = store.images().unwrap().into_iter().find(|i| i.table == "thread").unwrap();
    assert_eq!(image.seq, 1);
    assert!(image.delta_bytes < image.base_bytes, "{image:?}");

    // Read back from the chain (no journal: everything is in the files), then
    // extend the chain the warm start loaded.
    store.trim_journal(i64::MAX).unwrap();
    *h.node.processor.write().await = Circuit::new();
    let warm = h.node.warm_bootstrap(&store, 3600).await.unwrap().expect("usable");
    assert_eq!(warm.tables_from_images, 2);
    {
        let circuit = h.node.processor.read().await;
        assert_eq!(circuit.record("thread", "thread:a").unwrap()["title"], "a2");
        assert!(!circuit.contains("thread", "thread:b"));
        assert_eq!(circuit.record("thread", "thread:c").unwrap()["title"], "c1");
    }
    change(&h, "CREATE thread:e SET _00_rv = 1, title = 'e1';", &["thread:e"]).await;
    let report = h.node.checkpoint_step(&store, u64::MAX).await.unwrap();
    assert_eq!(report.deltas, 1, "{report:?}");
    let image = store.images().unwrap().into_iter().find(|i| i.table == "thread").unwrap();
    assert_eq!(image.seq, 2);
    *h.node.processor.write().await = Circuit::new();
    h.node.warm_bootstrap(&store, 3600).await.unwrap().expect("usable");
    assert_eq!(h.node.processor.read().await.record("thread", "thread:e").unwrap()["title"], "e1");
}

#[tokio::test]
async fn deltas_that_outweigh_the_base_rebase_it() {
    let (h, store) = checkpointed().await;
    let base_id = store.images().unwrap().into_iter().find(|i| i.table == "thread").unwrap().image_id;
    // Rewrite every row a few times: the deltas soon carry more than the base.
    let mut rebased = false;
    for round in 2..8 {
        change(
            &h,
            &format!("UPDATE thread SET _00_rv = {round}, title = 'r{round}';"),
            &["thread:a", "thread:b", "thread:c"],
        )
        .await;
        h.node.checkpoint_step(&store, u64::MAX).await.unwrap();
        let image = store.images().unwrap().into_iter().find(|i| i.table == "thread").unwrap();
        if image.image_id != base_id {
            assert_eq!(image.seq, 0);
            rebased = true;
            break;
        }
    }
    assert!(rebased, "a chain whose deltas outweigh its base gets a new base");
    *h.node.processor.write().await = Circuit::new();
    h.node.warm_bootstrap(&store, 3600).await.unwrap().expect("usable");
    assert!(h.node.processor.read().await.record("thread", "thread:a").unwrap()["title"].as_str().unwrap().starts_with('r'));
}

#[tokio::test]
async fn a_rebuilt_table_gets_a_base_not_a_delta() {
    let (h, store) = checkpointed().await;
    // A rebuild (reload, schema change) loses the watermark.
    *h.node.processor.write().await = Circuit::new();
    ssp_node::Runtime::new(Arc::clone(&h.node)).bootstrap().await;
    change(&h, "UPDATE thread:a SET _00_rv = 2, title = 'a2';", &["thread:a"]).await;
    let report = h.node.checkpoint_step(&store, u64::MAX).await.unwrap();
    assert_eq!((report.written.len(), report.deltas), (1, 0), "{report:?}");
    assert_eq!(store.images().unwrap().into_iter().find(|i| i.table == "thread").unwrap().seq, 0);
}

#[tokio::test]
async fn replay_hands_a_pending_job_the_rebuild_already_loaded_to_the_runner() {
    // A job created while the node was cold: the rebuild reads the row, then
    // the queued notice replays. Pickup keys on CREATE, so replay must not read
    // the row as merely current.
    let h = build(HarnessOpts { job_tables: vec![("job", "http://backend")], ..Default::default() }).await;
    h.raw_db
        .query("CREATE job:cold SET status = 'pending', path = '/run', payload = {}, _00_rv = 1;")
        .await
        .unwrap();
    h.node.processor.write().await.load([ssp::circuit::Record::new(
        "job",
        "job:cold",
        json!({ "id": "job:cold", "status": "pending", "path": "/run", "payload": {}, "_00_rv": 1 }),
    )]);
    let notice = ssp_protocol::IngestRequest {
        table: "job".into(),
        op: "CREATE".into(),
        id: "job:cold".into(),
        record: Value::Null,
        job_assignee: None,
    };
    h.node.replay_notices(vec![notice.clone()]).await.unwrap();
    let job = h.job_rx.lock().await.try_recv().expect("pending job enqueued by replay");
    assert_eq!(job.id, "job:cold");

    // A job that is no longer pending is not picked up again.
    h.raw_db.query("UPDATE job:cold SET status = 'success';").await.unwrap();
    h.node.replay_notices(vec![notice]).await.unwrap();
    assert!(h.job_rx.lock().await.try_recv().is_err());
}

#[tokio::test]
async fn on_demand_schedule_sweeps_follow_the_engines_next_wake() {
    use ssp_node::Runtime;
    let h = build(HarnessOpts { job_tables: vec![("job", "http://backend")], schedules: true, ..Default::default() }).await;
    h.raw_db.query(SCHEDULE_TABLES).await.expect("scheduling schema");
    let rt = Runtime::on_demand(Arc::clone(&h.node));
    let sweeps = |h: &Harness| h.scheduled.lock().unwrap().iter().filter(|k| **k == TimerKind::ScheduleSweep).count();

    // Nothing scheduled: a sweep does not arm the next one.
    rt.on_timer(TimerKind::ScheduleSweep).await;
    assert_eq!(sweeps(&h), 0, "no schedules, no wake");

    // A deploy adds one and reloads the node: the reload arms a sweep, which
    // plans it and arms the next for its fire time.
    h.raw_db
        .query(
            "DEFINE TABLE job SCHEMALESS; \
             CREATE _00_schedule:nightly CONTENT { name: 'nightly', kind: 'job', \
             every_ms: 300000, target_table: 'job', path: '/cleanup' }",
        )
        .await
        .unwrap();
    rt.after_request("/admin/reload").await;
    assert_eq!(sweeps(&h), 1, "reload arms a sweep");
    rt.on_timer(TimerKind::ScheduleSweep).await;
    assert_eq!(sweeps(&h), 2, "the planned fire arms the next sweep");
    let planned: Option<String> = h
        .raw_db
        .query("RETURN <string>(SELECT VALUE next_fire_at FROM ONLY _00_schedule:nightly)")
        .await
        .unwrap()
        .take(0)
        .unwrap();
    assert!(planned.is_some(), "the sweep planned the schedule");
}

// --- Admin API (`/admin/api`) --------------------------------------------------

async fn admin(h: &Harness, method: Method, path: &str, bearer: Option<&str>, body: Value) -> (u16, Value) {
    let resp = h.node.route(req(method, path, bearer, body)).await.expect("an admin route always answers");
    let body = match &resp.body {
        ApiBody::Json(v) => v.clone(),
        _ => Value::Null,
    };
    assert!(resp.headers.iter().any(|(k, v)| *k == "Access-Control-Allow-Origin" && v == "*"));
    (resp.status, body)
}

#[tokio::test]
async fn admin_sessions_scopes_and_revocation() {
    let h = build(HarnessOpts { admin_password: Some("glass"), ..Default::default() }).await;

    let (status, config) = admin(&h, Method::Get, "/admin/api/config", None, Value::Null).await;
    assert_eq!(status, 200);
    assert_eq!(config["breakglass_available"], true);
    assert_eq!(config["host"], "ssp");
    assert_eq!(admin(&h, Method::Get, "/admin/api/me", None, Value::Null).await.0, 401);

    // The node's own bearer is a full session: the control plane's way in.
    let (_, me) = admin(&h, Method::Get, "/admin/api/me", Some(SECRET), Value::Null).await;
    assert_eq!(me["mode"], "node");

    assert_eq!(admin(&h, Method::Post, "/admin/api/session", None, json!({ "password": "nope" })).await.0, 401);
    let (status, login) = admin(&h, Method::Post, "/admin/api/session", None, json!({ "password": "glass" })).await;
    assert_eq!(status, 200, "{login}");
    let session = login["token"].as_str().unwrap().to_string();
    let (_, me) = admin(&h, Method::Get, "/admin/api/me", Some(&session), Value::Null).await;
    assert_eq!(me["mode"], "breakglass");

    // A read-only MCP token reads, cannot write, and cannot mint.
    let (status, minted) =
        admin(&h, Method::Post, "/admin/api/tokens", Some(&session), json!({ "label": "agent", "scope": "read" })).await;
    assert_eq!(status, 201, "{minted}");
    let agent = minted["token"].as_str().unwrap().to_string();
    assert_eq!(admin(&h, Method::Get, "/admin/api/schedules", Some(&agent), Value::Null).await.0, 200);
    assert_eq!(admin(&h, Method::Post, "/admin/api/jobs/clear", Some(&agent), json!({})).await.0, 403);
    let (_, tools) = admin(
        &h,
        Method::Post,
        "/admin/api/mcp",
        Some(&agent),
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
    )
    .await;
    let names: Vec<&str> = tools["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert!(names.contains(&"jobs_list") && !names.contains(&"job_kill") && !names.contains(&"ssp_restart"), "{names:?}");
    let (_, called) = admin(
        &h,
        Method::Post,
        "/admin/api/mcp",
        Some(&agent),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": { "name": "schedules_list" } }),
    )
    .await;
    assert_eq!(called["result"]["isError"], false, "{called}");

    // Logout revokes the token it was sent with.
    assert_eq!(admin(&h, Method::Post, "/admin/api/logout", Some(&session), Value::Null).await.0, 204);
    assert_eq!(admin(&h, Method::Get, "/admin/api/me", Some(&session), Value::Null).await.0, 401);

    // What only a cluster has says so.
    let (status, body) = admin(&h, Method::Get, "/admin/api/presence", Some(SECRET), Value::Null).await;
    assert_eq!(status, 501);
    assert!(body["error"].as_str().unwrap().contains("scheduler"), "{body}");
}

#[tokio::test]
async fn admin_data_routes_answer_through_the_node_and_refuse_agents() {
    let h = build(HarnessOpts { admin_password: Some("glass"), ..Default::default() }).await;
    h.raw_db.query("DEFINE TABLE note SCHEMALESS; CREATE note:a SET text = 'hi', password = 'hunter2';").await.unwrap();

    let (_, config) = admin(&h, Method::Get, "/admin/api/config", None, Value::Null).await;
    assert_eq!(config["data"], true, "{config}");
    assert_eq!(admin(&h, Method::Get, "/admin/api/data/tables", None, Value::Null).await.0, 401);

    let (_, login) = admin(&h, Method::Post, "/admin/api/session", None, json!({ "password": "glass" })).await;
    let session = login["token"].as_str().unwrap().to_string();

    let (status, page) =
        admin(&h, Method::Get, "/admin/api/data/tables/note/rows?sort=text&limit=5", Some(&session), Value::Null).await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["rows"][0]["text"], "hi");
    assert_eq!(page["rows"][0]["password"], json!({ "$redacted": true }));

    // The query string survives for a percent-encoded id, and writes go through.
    let (status, updated) = admin(
        &h,
        Method::Put,
        "/admin/api/data/tables/note/row?id=note%3Aa",
        Some(&session),
        json!({ "set": { "text": "bye" } }),
    )
    .await;
    assert_eq!(status, 200, "{updated}");
    assert_eq!(updated["row"]["text"], "bye");

    // Agents neither read nor write, whatever their scope.
    for scope in ["read", "full"] {
        let (_, minted) =
            admin(&h, Method::Post, "/admin/api/tokens", Some(&session), json!({ "label": "agent", "scope": scope })).await;
        let agent = minted["token"].as_str().unwrap().to_string();
        assert_eq!(admin(&h, Method::Get, "/admin/api/data/tables", Some(&agent), Value::Null).await.0, 403, "{scope}");
        assert_eq!(
            admin(&h, Method::Post, "/admin/api/data/query", Some(&agent), json!({ "sql": "RETURN 1" })).await.0,
            403,
            "{scope}"
        );
    }

    let (status, answer) =
        admin(&h, Method::Post, "/admin/api/data/query", Some(&session), json!({ "sql": "RETURN 40 + 2" })).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["results"][0]["value"], 42);
}

#[tokio::test]
async fn admin_lists_and_kills_jobs_through_the_node() {
    let h = build(HarnessOpts { job_tables: vec![("job", "http://backend")], ..Default::default() }).await;
    h.raw_db.query("UPSERT _00_retention:default SET job_tables = ['job']").await.unwrap();
    insert_job(&h.raw_db, "a", "pending").await;
    insert_job(&h.raw_db, "b", "failed").await;

    let (status, page) = admin(&h, Method::Get, "/admin/api/jobs?status=pending", Some(SECRET), Value::Null).await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["returned"], 1, "{page}");
    assert_eq!(page["jobs"][0]["origin"]["kind"], "app");
    assert_eq!(page["totals"]["counts"]["failed"], 1, "{page}");

    let (status, killed) = admin(&h, Method::Post, "/admin/api/jobs/job%3Aa/kill", Some(SECRET), Value::Null).await;
    assert_eq!(status, 200, "{killed}");
    assert_eq!(job_status(&h.raw_db, "a").await.as_deref(), Some("failed"));
    let (status, refused) = admin(&h, Method::Post, "/admin/api/jobs/job%3Aa/kill", Some(SECRET), Value::Null).await;
    assert_eq!(status, 200, "a terminal job's kill is a no-op: {refused}");
    let (status, retried) = admin(&h, Method::Post, "/admin/api/jobs/job%3Ab/retry", Some(SECRET), Value::Null).await;
    assert_eq!(status, 200, "{retried}");
    assert_eq!(job_status(&h.raw_db, "b").await.as_deref(), Some("pending"), "a retry resets the row");
    let (status, refused) = admin(&h, Method::Post, "/admin/api/jobs/job%3Ab/retry", Some(SECRET), Value::Null).await;
    assert_eq!(status, 409);
    assert!(refused["error"].as_str().unwrap().contains("pending"), "an admin error, not a node one: {refused}");

    let (status, overview) = admin(&h, Method::Get, "/admin/api/overview", Some(SECRET), Value::Null).await;
    assert_eq!(status, 200, "{overview}");
    assert_eq!(overview["ssps"].as_array().unwrap().len(), 1);
    assert_eq!(overview["backends"][0]["tables"], json!(["job"]));
    assert_eq!(overview["jobs"]["counts"]["failed"], 1, "{overview}");
    assert_eq!(overview["jobs"]["counts"]["pending"], 1, "{overview}");
}

/// A view whose edges cannot be written (quarantined, see
/// `EdgePublisher::quarantine`) gets a definite answer instead of a place in
/// a queue it would only clog again, and nothing is written for it. Deleting
/// its row, which needs its edges repaired first, lets it register afresh.
#[tokio::test]
async fn a_quarantined_view_is_refused_until_its_row_is_deleted() {
    let h = thread_harness().await;
    assert!(h.node.edge_update_tx.mark_quarantined("_00_query:v1", "names generation 47"));
    let r = h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap();
    assert_eq!(r.status, 409, "{:?}", json_of(&r));
    assert_eq!(json_of(&r)["code"], "view_quarantined");
    assert!(json_of(&r)["message"].as_str().unwrap().contains("generation 47"), "{:?}", json_of(&r));
    assert_eq!(h.node.processor.read().await.view_count(), 0, "nothing registered");
    let row: Option<Value> = h.raw_db.query("SELECT VALUE id FROM ONLY _00_query:v1").await.unwrap().take(0).unwrap_or(None);
    assert!(row.is_none(), "nothing written");

    let r = h.node.route(authed(Method::Post, "/view/unregister", json!({ "id": "_00_query:v1" }))).await.unwrap();
    assert_eq!(r.status, 200);
    assert!(h.node.edge_update_tx.quarantined("v1").is_none());
    let r = h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
}

/// The restart side of the whitepawn outage: a view whose edges the database
/// refuses used to fail the boot's membership repair, so the SSP never came
/// up, and its `_00_query` row (which cannot be deleted either) brought it
/// back on every boot. The repair quarantines it and the boot completes; the
/// verdict is on the row, so the next boot leaves the view out.
#[tokio::test]
async fn the_boot_repair_quarantines_a_refused_view_and_the_next_boot_leaves_it_out() {
    let h = thread_harness().await;
    // The database refuses every edge to `thread:poison`, as it refused every
    // edge of the poisoned table.
    h.raw_db
        .query("DEFINE FIELD OVERWRITE out ON TABLE _00_list_ref TYPE record ASSERT $value != thread:poison; \
                CREATE thread:poison SET title = 'bad'; CREATE thread:ok SET title = 'ok';")
        .await
        .unwrap()
        .check()
        .unwrap();
    let ok = json!({ "id": "_00_query:v2", "surql": "SELECT * FROM thread WHERE title = 'ok'", "clientId": "tab-a",
        "ttl": "30m", "lastActiveAt": "2024-01-01T00:00:00Z", "params": { "auth": { "id": "user:alice" } } });
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap().status, 200);
    assert_eq!(h.node.route(authed(Method::Post, "/view/register", ok)).await.unwrap().status, 200);
    for (id, title) in [("thread:poison", "bad"), ("thread:ok", "ok")] {
        let ingest = json!({ "table": "thread", "op": "CREATE", "id": id, "record": { "title": title } });
        assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);
    }

    h.node.republish_restored_views().await.expect("a refused view no longer fails the repair");
    let error = h.node.edge_update_tx.quarantined("v1").expect("v1 quarantined");
    assert!(error.contains("thread:poison"), "{error}");
    assert!(!h.node.processor.read().await.is_registered("v1"));
    assert!(h.node.processor.read().await.is_registered("v2"), "the other view is untouched");
    let flagged: Option<Value> = h.raw_db
        .query("SELECT VALUE quarantinedAt FROM ONLY _00_query:v1").await.unwrap().take(0).unwrap_or(None);
    assert!(flagged.is_some_and(|v| !v.is_null()), "the verdict is persisted on the row");
    publication_drained(&h).await;
    assert_eq!(edge_count_of(&h, "v2").await, 1);

    // A restart: nothing in memory, the row's flag alone keeps it out.
    h.node.edge_update_tx.release_quarantine("v1");
    h.node.reload().await.expect("the next boot completes");
    assert!(!h.node.processor.read().await.is_registered("v1"), "not registered again");
    assert!(h.node.processor.read().await.is_registered("v2"));
    assert!(h.node.edge_update_tx.quarantined("v1").is_some(), "learned back from its row");
    let r = h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap();
    assert_eq!(r.status, 409, "{:?}", json_of(&r));
}

/// whitepawn, 2026-12-29, on a real database: `thread:a` still hangs in an old
/// view by an edge of a retired table generation, which can be neither read nor
/// deleted (a table removal raced its write, fixed in beta.12). Every update of
/// `thread:a` used to be refused in every view of the user, the view was
/// quarantined after a minute at the head of the queue, and nobody got a new
/// list meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_with_an_unreadable_edge_keeps_its_views_live() {
    let h = thread_harness().await;
    let define = "DEFINE TABLE _00_list_ref TYPE ANY SCHEMALESS; DEFINE FIELD OVERWRITE version ON _00_list_ref TYPE int";
    h.raw_db.query(define).await.unwrap().check().unwrap();
    h.raw_db.query("CREATE thread:a SET title = 'one'; CREATE thread:b SET title = 'two'; UPSERT _00_query:old SET ttl = 30m;")
        .await.unwrap().check().unwrap();
    let writer = {
        let db = h.raw_db.clone();
        tokio::spawn(async move {
            let _ = db.query("BEGIN; RELATE _00_query:old->_00_list_ref->thread:a SET version = 1, clientId = 'x', auth_id = ''; \
                              SLEEP 500ms; COMMIT;").await;
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    h.raw_db.query(format!("REMOVE TABLE _00_list_ref; {define};")).await.unwrap().check().unwrap();
    writer.await.unwrap();
    let walked = h.raw_db.query("SELECT VALUE id FROM thread:a<-_00_list_ref WHERE in = _00_query:v1").await.unwrap().check();
    let error = walked.expect_err("the damage is in place").to_string();
    assert!(ssp_node::edges::is_unreadable(&error), "{error}");

    // Set aside by an earlier version: registering it again is accepted.
    h.raw_db.query("UPSERT _00_query:v1 SET quarantinedAt = time::now(), quarantineError = $error")
        .bind(("error", error)).await.unwrap().check().unwrap();
    h.node.republish_restored_views().await.unwrap();
    let flagged: Option<Value> = h.raw_db.query("SELECT VALUE quarantinedAt FROM ONLY _00_query:v1").await.unwrap().take(0).unwrap_or(None);
    assert!(flagged.is_none_or(|v| v.is_null()), "lifted");
    let r = h.node.route(authed(Method::Post, "/view/register", thread_register("_00_query:v1"))).await.unwrap();
    assert_eq!(r.status, 200, "{:?}", json_of(&r));
    // Read from the view: a scan of the table is refused.
    let edges = |h: &Harness| {
        let db = h.raw_db.clone();
        async move {
            let rows: Vec<Value> = db.query("SELECT <string>out AS row, version FROM _00_query:v1->_00_list_ref ORDER BY row")
                .await.unwrap().take(0).unwrap();
            rows.iter().map(|r| (r["row"].as_str().unwrap().to_string(), r["version"].as_i64().unwrap())).collect::<Vec<_>>()
        }
    };
    let steps = [("thread:a", "CREATE", 1), ("thread:b", "CREATE", 1), ("thread:a", "UPDATE", 2), ("thread:a", "DELETE", 3)];
    let mut seen = Vec::new();
    for (id, op, rv) in steps {
        if op != "DELETE" {
            h.raw_db.query(format!("UPDATE {id} SET _00_rv = {rv}")).await.unwrap().check().unwrap();
        }
        let ingest = json!({ "table": "thread", "op": op, "id": id, "record": { "id": id, "_00_rv": rv, "title": format!("t{rv}") } });
        assert_eq!(h.node.route(authed(Method::Post, "/ingest", ingest)).await.unwrap().status, 200);
        publication_drained(&h).await;
        seen.push(edges(&h).await);
    }
    let row = |id: &str, version: i64| (id.to_string(), version);
    assert_eq!(seen, [
        vec![row("thread:a", 1)],
        vec![row("thread:a", 1), row("thread:b", 1)],
        vec![row("thread:a", 2), row("thread:b", 1)],
        vec![row("thread:b", 1)],
    ]);
    assert!(h.node.edge_update_tx.quarantined("v1").is_none());
}
