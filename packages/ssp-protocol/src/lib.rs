use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub mod admin_live;
pub mod admin_mcp;
pub mod admin_session;
#[cfg(feature = "console-grant")]
pub mod console_grant;
pub mod impersonation;
pub mod index_demand;
pub mod range_hash;
pub mod schema;
pub mod snapshot_hash;
pub mod version_ledger;

/// Storage mode for the SSP's per-query reference tables (`_00_query`,
/// `_00_list_ref`). Shared by the CLI (reads from `sp00ky.yml`), the SSP
/// server (runtime routing), and downstream codegen so all three agree
/// on the table-name convention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RefMode {
    /// One shared `_00_list_ref` for every user. Subject to a
    /// SurrealDB v3 LIVE-permission gap that drops cross-session
    /// INSERT notifications; kept for the eventual upstream fix.
    Single,
    /// Per-user `_00_list_ref_user_<id>` table, created lazily by the
    /// SSP on first registration. Its permission rule is hardcoded
    /// against the owning user's record id, sidestepping the
    /// LIVE-permission gap. `_00_query` stays global in both modes.
    Dedicated,
}

impl Default for RefMode {
    fn default() -> Self {
        RefMode::Dedicated
    }
}

impl RefMode {
    /// Stable lowercase token used in env vars and codegen output.
    pub fn as_str(&self) -> &'static str {
        match self {
            RefMode::Single => "single",
            RefMode::Dedicated => "dedicated",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "single" => Some(RefMode::Single),
            "dedicated" => Some(RefMode::Dedicated),
            _ => None,
        }
    }
}

/// Sentinel `auth_id` used for unauthenticated clients when anonymous live
/// queries are enabled (`anonymousLiveQueries: true`). It carries no `user:`
/// prefix, so it can never collide with a real user id: every authenticated
/// caller arrives as `"user:<id>"`. Both the SSP (when it sees an empty
/// `auth_id`) and the client (while signed out) substitute this value so they
/// agree on the `_00_list_ref_anon` table name.
pub const ANON_AUTH_ID: &str = "anon";

/// Marker baked into the `COMMENT` of a `DEFINE TABLE` when the schema marks a
/// table `-- @nosync`. The CLI appends `COMMENT 'sp00ky:nosync'` to the server
/// schema; the scheduler and SSP detect it in the `DEFINE TABLE` string
/// returned by `INFO FOR DB` and exclude the table from snapshots and from the
/// in-memory circuit. The table stays a normal table in the main DB, so it is
/// still backed up. Shared here so the CLI (writer) and both runtime services
/// (readers) agree on a single token.
pub const NOSYNC_TABLE_COMMENT: &str = "sp00ky:nosync";

/// True when a `DEFINE TABLE ...` string (as returned by `INFO FOR DB`) carries
/// the `@nosync` marker and must be excluded from sync.
pub fn define_str_is_nosync(define_table: &str) -> bool {
    define_table.contains(NOSYNC_TABLE_COMMENT)
}

/// Marker baked into the `COMMENT` of a `DEFINE FIELD` whose VALUE must never
/// enter the sync machinery — the field-level counterpart of
/// [`NOSYNC_TABLE_COMMENT`]. The CLI emits it for both exclusion classes
/// (`-- @nosync` and `-- @opaque` on a field, the latter including a CRDT edit
/// log's update bytes), because the runtime
/// treatment is identical in every case: the value is never held in the
/// scheduler replica, never held in an SSP circuit row, and therefore never
/// part of an integrity hash.
///
/// This marker is what makes those exclusions *symmetric*. The sp00ky ingest
/// events already omit these fields from their payload, but until the marker
/// existed nothing told the replica clone or the SSP bootstrap `SELECT *` to
/// skip them. The result was permanent drift: the replica applies an update
/// with `UPDATE … MERGE` (so a field absent from the payload keeps its cloned
/// value forever) while the circuit replaces the whole row (so the field
/// disappears). The two sides then hash differently for the rest of the
/// deployment. Readers turn this marker into an `OMIT` list, so the value never
/// reaches either side and the hashes agree by construction.
pub const OPAQUE_FIELD_COMMENT: &str = "sp00ky:opaque";

/// True when a `DEFINE FIELD ...` string (as returned by `INFO FOR TABLE`)
/// carries the opaque marker and must be projected out of every row scan.
pub fn define_str_is_opaque(define_field: &str) -> bool {
    define_field.contains(OPAQUE_FIELD_COMMENT)
}

/// Field names to `OMIT` from row scans of `table`, read out of an
/// `INFO FOR TABLE` response's `fields` map.
///
/// `id` and any `_00_*` name can never be omitted, whatever the schema says:
/// `id` is the row key every consumer joins on, and `_00_rv` carries the
/// record version that drives catch-up. A marker on either is a schema bug, so
/// it is ignored rather than honored.
///
/// Nested paths (`meta.secret`) are returned verbatim. SurrealDB's `OMIT`
/// accepts an idiom, so `OMIT meta.secret` removes just that leaf. A name that
/// does not exist on the table is harmless — `OMIT` on an absent field is a
/// no-op, not an error.
pub fn opaque_fields_from_info(info_for_table: &serde_json::Value) -> BTreeSet<String> {
    let Some(fields) = info_for_table.get("fields").and_then(|f| f.as_object()) else {
        return BTreeSet::new();
    };
    fields
        .iter()
        .filter(|(name, _)| name.as_str() != "id" && !name.starts_with("_00_"))
        .filter(|(_, define)| define.as_str().is_some_and(define_str_is_opaque))
        .map(|(name, _)| name.clone())
        .collect()
}

/// Root column names of a table from its `INFO FOR TABLE` output: the head
/// segment of every declared field (`meta.secret` → `meta`, `tags[*]` →
/// `tags`), minus the `_00_*` bookkeeping fields. This is what a builder
/// `where` may reference when the query allowlist admits a caller-supplied
/// predicate (`ssp::allowlist::validate_builder_where`).
pub fn columns_from_info(info_for_table: &serde_json::Value) -> BTreeSet<String> {
    let Some(fields) = info_for_table.get("fields").and_then(|f| f.as_object()) else {
        return BTreeSet::new();
    };
    fields
        .keys()
        .map(|name| {
            name.split(|c| c == '.' || c == '[')
                .next()
                .unwrap_or(name)
                .to_string()
        })
        .filter(|root| !root.is_empty() && !root.starts_with("_00_"))
        .collect()
}

/// Render an `OMIT` clause for a `SELECT` over `fields`, e.g. `" OMIT a, b"`.
/// Empty when there is nothing to omit, so callers can splice it into a query
/// string unconditionally. Shared so every producer (scheduler replica, SSP
/// bootstrap, `spky verify`) emits a byte-identical projection — a difference
/// between them is exactly the drift this marker exists to prevent.
pub fn omit_clause(fields: &BTreeSet<String>) -> String {
    if fields.is_empty() {
        return String::new();
    }
    format!(
        " OMIT {}",
        fields.iter().cloned().collect::<Vec<_>>().join(", ")
    )
}

/// Marker on the `DEFINE TABLE` of a generated CRDT edit log
/// (`<parent>__crdt_log`): `COMMENT 'sp00ky:crdt_log content=prosemirror,summary=text'`.
/// It names the parent's `@crdt` fields and each one's document kind, which
/// the SSP fold needs to render the parent's plain-text mirror.
pub const CRDT_LOG_COMMENT: &str = "sp00ky:crdt_log";
/// Suffix of a generated CRDT edit log table.
pub const CRDT_LOG_SUFFIX: &str = "__crdt_log";
/// Suffix of a generated CRDT presence table.
pub const CRDT_PRESENCE_SUFFIX: &str = "__crdt_presence";

/// True for the tables the CLI generates for `@crdt` fields.
pub fn is_crdt_aux_table(table: &str) -> bool {
    table.ends_with(CRDT_LOG_SUFFIX) || table.ends_with(CRDT_PRESENCE_SUFFIX)
}

/// The `field -> kind` map of a CRDT edit log, read out of its `DEFINE TABLE`
/// string (as returned by `INFO FOR DB`). `None` when the marker is absent.
/// Field names that are not plain identifiers are dropped: the fold
/// interpolates them into an `UPDATE ... SET <field> = ...`.
pub fn crdt_log_fields(define_table: &str) -> Option<BTreeMap<String, String>> {
    let start = define_table.find(CRDT_LOG_COMMENT)? + CRDT_LOG_COMMENT.len();
    let rest = &define_table[start..];
    let end = rest.find(['\'', '"']).unwrap_or(rest.len());
    let fields = rest[..end]
        .split(',')
        .filter_map(|pair| pair.trim().split_once('='))
        .filter(|(field, kind)| is_identifier(field.trim()) && is_identifier(kind.trim()))
        .map(|(field, kind)| (field.trim().to_string(), kind.trim().to_string()))
        .collect();
    Some(fields)
}

fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// `_00_*` meta tables that DO participate in sync: server-written rows the
/// client subscribes to live (feature-flag assignments, app-release
/// announcements). Every other `_00_*` table stays runtime-internal and is
/// excluded from snapshots, bootstrap loads and integrity hashes.
pub const SYNCED_META_TABLES: &[&str] = &["_00_user_feature", "_00_app_release"];

/// True when `table` must be excluded from sync machinery (snapshot clone,
/// circuit bootstrap, integrity hashing): any `_00_*` table except the
/// explicitly synced meta tables above. Shared so the scheduler and the SSP
/// agree on the exact same table set (a mismatch breaks integrity hashes).
pub fn table_excluded_from_sync(table: &str) -> bool {
    table.starts_with("_00_") && !SYNCED_META_TABLES.contains(&table)
}

/// Sanitize a user record id (e.g. `"user:abc123"`) into the segment
/// that goes into a dedicated table name (e.g. `"abc123"`). Returns
/// `None` if the id is empty, missing the `user:` prefix, or contains
/// characters that aren't valid in a SurrealDB table identifier. The
/// SSP and the client mirror this function so both sides land on the
/// exact same table name.
pub fn sanitize_user_id(auth_id: &str) -> Option<String> {
    let raw = auth_id.strip_prefix("user:").unwrap_or(auth_id);
    if raw.is_empty() {
        return None;
    }
    if raw
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        Some(raw.to_string())
    } else {
        None
    }
}

/// Returns the `_00_list_ref` table name for a given mode + user.
/// The `_00_query` registration table stays global in both modes so
/// the client can compute its record id without knowing the user;
/// only `_00_list_ref` splits per user because that's where the
/// SurrealDB LIVE permission gap lives.
pub fn list_ref_table_for(mode: RefMode, auth_id: &str) -> String {
    // Anonymous clients (flag-enabled) share one dedicated, world-readable
    // table in both modes — checked before the mode match so it never lands on
    // the per-user or the auth-gated global table. The bare `"anon"` sentinel
    // never collides with a real user (those arrive as `"user:<id>"`).
    if auth_id == ANON_AUTH_ID {
        return "_00_list_ref_anon".to_string();
    }
    match mode {
        RefMode::Single => "_00_list_ref".to_string(),
        RefMode::Dedicated => match sanitize_user_id(auth_id) {
            Some(uid) => format!("_00_list_ref_user_{}", uid),
            None => "_00_list_ref".to_string(),
        },
    }
}

// --- Ingest API (snake_case wire format) ---

/// Hard admission bounds for a single ordered circuit step. Large records
/// retain the single-record path; batching never waits to fill a window.
pub const MAX_INGEST_BATCH_RECORDS: usize = 128;
pub const MAX_INGEST_BATCH_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestBatchRequest {
    pub records: Vec<IngestRequest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestRequest {
    pub table: String,
    pub op: String,
    pub id: String,
    pub record: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_assignee: Option<String>,
}

// --- View API (camelCase wire format via serde rename) ---

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ViewRegisterRequest {
    pub id: String,
    pub surql: String,
    pub client_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_active_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    /// `sha256` of the registering page's owner secret, computed by
    /// `fn::query::register` ('' when the client sent none). The SSP stores it
    /// on an anonymous `_00_query` row and refuses a later registration of
    /// that id that does not present the same hash. Every relay of this
    /// request (the scheduler, the standby shadow) must carry it, or the SSP
    /// reads the owner's own re-registration as a stranger's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_hash: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ViewUnregisterRequest {
    pub id: String,
}

// --- SSP Management API (snake_case wire format) ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SspRegistration {
    pub ssp_id: String,
    pub url: String,
    pub version: String,
    /// Explicit capability: absent on older SSPs, which receive `/ingest`
    /// one record at a time even during a rolling upgrade.
    #[serde(default)]
    pub ingest_batch_limit: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<std::collections::HashMap<String, String>>,
    /// Blue/green: the id of the live SSP this instance is meant to replace
    /// (`SPKY_SSP_REPLACES`). When that SSP is still serving, the scheduler
    /// takes this one in as its standby: it bootstraps and follows ingest
    /// without publishing, and is promoted in its predecessor's place once it
    /// has caught up. Absent, or naming an SSP that is gone, it registers
    /// like any other. Older schedulers ignore the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SspRegistrationResponse {
    pub snapshot_seq: u64,
    /// Per-table content hashes (blake3, hex with `b3:` prefix) at
    /// `snapshot_seq`. The SSP must produce the same hashes after loading
    /// its circuit store; mismatch ⇒ retry-then-fatal so the supervisor
    /// re-registers from a fresh frozen snapshot.
    #[serde(default)]
    pub table_hashes: BTreeMap<String, String>,
    /// The scheduler took this SSP in as the standby for `replaces`: it must
    /// not write anything to the database (edges, `_00_query` state, metrics,
    /// TTL sweeps, jobs, row checkpoints) until `POST /handover/promote`.
    /// Older schedulers never send it, which reads as a normal registration.
    #[serde(default)]
    pub standby: bool,
}

// --- SSP blue/green handover (scheduler -> SSP, bearer `SPKY_AUTH_SECRET`) ---

/// `POST /handover/retire`, sent to the SSP being replaced once its standby
/// has caught up. The scheduler has stopped fanning out events and holds view
/// registrations while this runs, so the SSP's state is final: it stops
/// taking ingest and registrations (503 `retired`), stops every database
/// writer of its own (TTL sweep, metrics flush, job pickup, row checkpoints),
/// lets its publication queue drain, and answers with what it published.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SspRetireRequest {
    /// The SSP taking over, for the logs.
    pub successor: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SspRetireResponse {
    /// Registration id (`_00_query` id) -> hash of the membership this SSP
    /// last computed for it (the circuit's per-view result hash). With the
    /// queue drained, this is what the edges in the database hold.
    #[serde(default)]
    pub digests: BTreeMap<String, String>,
    /// `false` when the publication queue did not drain before the deadline:
    /// the digests then describe intent, not the database, and the successor
    /// must republish every view instead of trusting them.
    #[serde(default)]
    pub drained: bool,
}

/// `POST /handover/catch-up`, sent to a ready standby while its predecessor
/// still serves. The standby registers every view it has not heard of yet: the
/// ones clients opened while it was booting, which it got no copy of. Building
/// their indexes can take minutes, and this is the moment when nobody waits
/// for it. Empty body; answered once nothing is missing. Repeatable.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SspCatchUpRequest {}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SspCatchUpResponse {
    /// Views this call registered.
    #[serde(default)]
    pub registered: usize,
}

/// `POST /handover/promote`, sent to the standby once its predecessor has
/// retired. The standby compares the predecessor's digests with its own,
/// republishes only the views that differ (or that the predecessor never
/// had), drops the views it should not own, and from then on publishes and
/// runs its database writers like any SSP.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SspPromoteRequest {
    /// The predecessor's [`SspRetireResponse::digests`]. `None` when it could
    /// not supply trustworthy ones (an older SSP, a queue that did not drain):
    /// every view is republished, exactly as a warm restart does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digests: Option<BTreeMap<String, String>>,
    /// Registration ids this SSP is to own after promotion. Views outside the
    /// set are dropped from the circuit WITHOUT touching their edges, which
    /// belong to another SSP. `None` keeps every view (single-SSP tenants).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SspPromoteResponse {
    /// Views kept after promotion.
    #[serde(default)]
    pub views: usize,
    /// Views whose membership was republished because it differed.
    #[serde(default)]
    pub republished: usize,
    /// Views dropped because another SSP owns them.
    #[serde(default)]
    pub dropped: usize,
}

/// `POST /handover/resume` takes back a retire when the promotion behind it
/// failed: the SSP returns to serving as if it had never been asked. Empty
/// body. Answered 200 by an SSP that is not retired, too.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SspResumeRequest {}

/// Sent by an SSP whose post-bootstrap integrity check disagreed with the
/// hashes handed out at registration, carrying the hashes it actually computed
/// over its freshly loaded circuit.
///
/// The scheduler's `table_hashes` are a *cache* maintained incrementally as
/// events drain; the replica content is the authority. So a disagreement is
/// resolved by rehashing the disputed tables **from replica content** rather
/// than by assuming the SSP is wrong — the SSP loaded its rows from that same
/// replica, so a stale cache would otherwise crash-loop it forever.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SspBootstrapVerifyRequest {
    pub ssp_id: String,
    /// The SSP's own per-table hashes, in the same `b3:`-prefixed form.
    #[serde(default)]
    pub table_hashes: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SspBootstrapVerifyResponse {
    /// Hashes recomputed from replica content for the disputed tables, so the
    /// SSP can log (and re-diff) against corrected values.
    #[serde(default)]
    pub table_hashes: BTreeMap<String, String>,
    /// Tables that still disagree after the content rehash — a genuine
    /// divergence. Empty means the scheduler's cache was simply stale and has
    /// now been repaired; the SSP may go Ready.
    #[serde(default)]
    pub diverging: Vec<String>,
    /// Breaker escalation: proceed to Ready despite `diverging`, because
    /// withholding this SSP any longer costs more (no ready SSP ⇒ no sync)
    /// than admitting a marginally divergent circuit.
    #[serde(default)]
    pub admit: bool,
    /// The scheduler re-cloned its replica from upstream; the SSP's circuit is
    /// stale by construction and it must bootstrap again.
    #[serde(default)]
    pub recloned: bool,
}

/// How far along an SSP is in loading its circuit from the scheduler's frozen
/// snapshot.
///
/// This rides its own fire-and-forget message rather than the heartbeat,
/// because the heartbeat loop deliberately stays silent until the SSP reaches
/// `Ready` (see `apps/ssp/src/lib.rs`) — which is exactly the window this
/// describes. Every field is `serde(default)`-friendly, so an older SSP that
/// never sends it and a newer one that does both work against either
/// scheduler; a dashboard with no progress falls back to rendering the phase
/// and its elapsed time.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BootstrapProgress {
    /// Tables fully loaded so far.
    #[serde(default)]
    pub tables_done: usize,
    /// Tables the bootstrap intends to load in total. 0 ⇒ not yet known.
    #[serde(default)]
    pub tables_total: usize,
    /// Rows loaded across all tables so far.
    #[serde(default)]
    pub rows_loaded: u64,
    /// The table currently being loaded, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_table: Option<String>,
}

/// `POST /ssp/bootstrap-progress` — advisory, best-effort, and never retried.
/// Losing one costs a slightly stale progress bar and nothing else, so the
/// scheduler answers it without touching any bootstrap decision.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SspBootstrapProgressRequest {
    pub ssp_id: String,
    #[serde(flatten)]
    pub progress: BootstrapProgress,
}

/// Body of the 409 the scheduler answers a heartbeat with when it wants the
/// SSP gone. The SSP's response to a 409 is to exit and let its supervisor
/// relaunch it, so this is the one message that can ride along on the way out.
///
/// `clean` asks the SSP to drop its on-disk circuit snapshot first, so the
/// relaunch is a cold rebuild rather than a snapshot restore plus catch-up.
/// Older SSPs read the body as free text and simply restart; older schedulers
/// send free text, which parses to `clean: false`. Both directions degrade to
/// a plain restart, never to a refused one.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ResyncDirective {
    pub reason: String,
    #[serde(default)]
    pub clean: bool,
}

impl ResyncDirective {
    /// Parse a heartbeat 409 body, tolerating the pre-directive plain-text
    /// form so an SSP never treats an old scheduler's reply as garbage.
    pub fn parse(body: &str) -> Self {
        serde_json::from_str(body).unwrap_or_else(|_| ResyncDirective {
            reason: body.trim().to_string(),
            clean: false,
        })
    }
}

/// Bounded, sanitized publication backlog details. No source rows or bindings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationViewMetrics {
    pub query_id: String,
    pub pending_operations: u64,
    pub pending_bytes: u64,
    pub oldest_age_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationConnectionMetrics {
    pub generation: u64,
    pub last_reconnect_duration_ms: Option<u64>,
    pub reconnect_failures: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationMetrics {
    pub pending_batches: u64,
    pub pending_operations: u64,
    pub pending_bytes: u64,
    pub oldest_age_ms: u64,
    pub parked_batches: u64,
    pub last_success_at_ms: Option<u64>,
    pub overload_total: u64,
    #[serde(default)]
    pub connection: Option<PublicationConnectionMetrics>,
    /// At most eight views, ranked by backlog by the publisher.
    #[serde(default)]
    pub worst_views: Vec<PublicationViewMetrics>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SspHeartbeat {
    pub ssp_id: String,
    pub timestamp: u64,
    pub views: usize,
    pub cpu_usage: Option<f64>,
    pub memory_usage: Option<f64>,
    pub version: String,
    /// Absent on older SSPs. Older schedulers ignore this additional field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<PublicationMetrics>,
}

#[cfg(test)]
mod crdt_marker_tests {
    use super::*;

    #[test]
    fn reads_fields_and_kinds_from_the_table_comment() {
        let define = "DEFINE TABLE thread__crdt_log TYPE NORMAL SCHEMAFULL COMMENT 'sp00ky:crdt_log content=prosemirror,summary=text' PERMISSIONS FOR select WHERE true";
        let fields = crdt_log_fields(define).unwrap();
        assert_eq!(fields.get("content").map(String::as_str), Some("prosemirror"));
        assert_eq!(fields.get("summary").map(String::as_str), Some("text"));
        assert_eq!(fields.len(), 2);
    }

    #[test]
    fn unmarked_tables_and_unsafe_names_are_rejected() {
        assert!(crdt_log_fields("DEFINE TABLE thread SCHEMAFULL").is_none());
        let fields = crdt_log_fields("DEFINE TABLE t COMMENT \"sp00ky:crdt_log a=text,b c=text,d=pro-se\"").unwrap();
        assert_eq!(fields.keys().collect::<Vec<_>>(), vec!["a"]);
        assert!(is_crdt_aux_table("thread__crdt_log"));
        assert!(is_crdt_aux_table("thread__crdt_presence"));
        assert!(!is_crdt_aux_table("thread"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_publication_is_backward_compatible() {
        let legacy = serde_json::json!({
            "ssp_id": "ssp-0", "timestamp": 123, "views": 2,
            "cpu_usage": null, "memory_usage": null, "version": "old"
        });
        let heartbeat: SspHeartbeat = serde_json::from_value(legacy.clone()).unwrap();
        assert!(heartbeat.publication.is_none());
        assert_eq!(serde_json::to_value(heartbeat).unwrap(), legacy);

        let mut current = legacy;
        current["publication"] = serde_json::json!({
            "pending_batches": 2, "pending_operations": 15, "pending_bytes": 512,
            "oldest_age_ms": 500, "parked_batches": 1,
            "last_success_at_ms": null, "overload_total": 0
        });
        let heartbeat: SspHeartbeat = serde_json::from_value(current).unwrap();
        let publication = heartbeat.publication.unwrap();
        assert_eq!(publication.pending_operations, 15);
        assert!(publication.connection.is_none());
        assert!(publication.worst_views.is_empty());
    }

    /// The scheduler parses `fn::query::register`'s body into this struct and
    /// re-serializes it for the SSP and its standbys, so a key the struct does
    /// not name is dropped on the way. `ownerHash` must survive the trip, and a
    /// body from an older `fn::query::register` (no key) must still parse.
    #[test]
    fn view_register_request_relays_the_owner_hash() {
        let body = serde_json::json!({
            "id": "_00_query:q", "surql": "SELECT * FROM t", "clientId": "s1",
            "params": "{}", "ttl": "10m", "lastActiveAt": "now", "format": "flat",
            "ownerHash": "ab12"
        });
        let request: ViewRegisterRequest = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(request.owner_hash.as_deref(), Some("ab12"));
        assert_eq!(serde_json::to_value(&request).unwrap(), body);

        let mut legacy = body;
        legacy.as_object_mut().unwrap().remove("ownerHash");
        let request: ViewRegisterRequest = serde_json::from_value(legacy.clone()).unwrap();
        assert!(request.owner_hash.is_none());
        assert_eq!(serde_json::to_value(&request).unwrap(), legacy);
    }

    #[test]
    fn anon_routes_to_dedicated_anon_table_in_both_modes() {
        assert_eq!(list_ref_table_for(RefMode::Dedicated, ANON_AUTH_ID), "_00_list_ref_anon");
        assert_eq!(list_ref_table_for(RefMode::Single, ANON_AUTH_ID), "_00_list_ref_anon");
    }

    #[test]
    fn authenticated_user_is_unaffected_by_anon_sentinel() {
        assert_eq!(
            list_ref_table_for(RefMode::Dedicated, "user:abc"),
            "_00_list_ref_user_abc"
        );
        assert_eq!(list_ref_table_for(RefMode::Single, "user:abc"), "_00_list_ref");
        // A user whose id sanitizes to "anon" still carries the `user:` prefix,
        // so it never matches the bare sentinel.
        assert_eq!(
            list_ref_table_for(RefMode::Dedicated, "user:anon"),
            "_00_list_ref_user_anon"
        );
    }

    #[test]
    fn empty_auth_id_keeps_legacy_global_fallback() {
        assert_eq!(list_ref_table_for(RefMode::Dedicated, ""), "_00_list_ref");
        assert_eq!(list_ref_table_for(RefMode::Single, ""), "_00_list_ref");
    }

    /// Shape taken verbatim from a real `INFO FOR TABLE` on SurrealDB 3.1.2 —
    /// note that the engine renders `COMMENT` before `PERMISSIONS`.
    fn info_fixture() -> Value {
        serde_json::json!({
            "events": {},
            "fields": {
                "blob": "DEFINE FIELD blob ON user TYPE none | bytes COMMENT 'sp00ky:opaque' PERMISSIONS FULL",
                "email": "DEFINE FIELD email ON user TYPE string PERMISSIONS FULL",
                "meta.secret": "DEFINE FIELD meta.secret ON user TYPE string COMMENT 'sp00ky:opaque' PERMISSIONS FULL",
                "secret_token": "DEFINE FIELD secret_token ON user TYPE string COMMENT 'audit trail sp00ky:opaque' PERMISSIONS FULL"
            },
            "indexes": {},
            "lives": {},
            "tables": {}
        })
    }

    #[test]
    fn opaque_fields_read_marker_from_field_defines() {
        let got = opaque_fields_from_info(&info_fixture());
        // `secret_token` proves a merged comment (marker appended to existing
        // text) is still detected.
        assert_eq!(
            got.iter().cloned().collect::<Vec<_>>(),
            vec!["blob", "meta.secret", "secret_token"]
        );
    }

    #[test]
    fn opaque_fields_never_include_id_or_reserved_names() {
        // A marker on `id` or `_00_rv` is a schema bug: omitting either breaks
        // every consumer (row key, catch-up version). Ignore rather than honor.
        let info = serde_json::json!({
            "fields": {
                "id": "DEFINE FIELD id ON user TYPE record COMMENT 'sp00ky:opaque'",
                "_00_rv": "DEFINE FIELD _00_rv ON user TYPE int COMMENT 'sp00ky:opaque'",
                "blob": "DEFINE FIELD blob ON user TYPE bytes COMMENT 'sp00ky:opaque'"
            }
        });
        assert_eq!(
            opaque_fields_from_info(&info).iter().cloned().collect::<Vec<_>>(),
            vec!["blob"]
        );
    }

    #[test]
    fn opaque_fields_tolerate_missing_or_malformed_info() {
        assert!(opaque_fields_from_info(&Value::Null).is_empty());
        assert!(opaque_fields_from_info(&serde_json::json!({})).is_empty());
        assert!(opaque_fields_from_info(&serde_json::json!({ "fields": [] })).is_empty());
    }

    #[test]
    fn omit_clause_is_empty_when_nothing_to_omit() {
        assert_eq!(omit_clause(&BTreeSet::new()), "");
    }

    #[test]
    fn record_id_literal_keeps_the_returned_spelling() {
        assert_eq!(record_id_literal("game", "game:abc"), "game:abc");
        assert_eq!(record_id_literal("game", "game:42"), "game:42");
        assert_eq!(record_id_literal("game", "game:`a-b`"), "game:`a-b`");
        assert_eq!(
            record_id_literal("game", "game:u'0190d5d6-0000-7000-8000-000000000000'"),
            "game:u'0190d5d6-0000-7000-8000-000000000000'"
        );
        assert_eq!(record_id_literal("game", "abc"), "game:abc");
        // A table whose name extends this one's is not this table's prefix.
        assert_eq!(record_id_literal("game", "games:abc"), "game:games:abc");
    }

    #[test]
    fn omit_clause_is_sorted_and_comma_separated() {
        // Sorted output is not cosmetic: every producer must emit a
        // byte-identical projection or their hashes drift.
        let fields: BTreeSet<String> =
            ["secret_token", "blob"].iter().map(|s| s.to_string()).collect();
        assert_eq!(omit_clause(&fields), " OMIT blob, secret_token");
    }

    #[test]
    fn version_lookup_is_keyed_once_no_legacy_row_remains() {
        for v in [Some("surrealdb-4.0.1"), Some("3.3.5"), None] {
            assert_eq!(VersionLookup::for_ledger(v, false), VersionLookup::Keyed, "{v:?}");
        }
        for (v, want) in [
            (Some("surrealdb-4.0.0-beta.1"), VersionLookup::KeyedThenParentId),
            (Some("4.0.1"), VersionLookup::KeyedThenParentId),
            (Some("v4.1.2"), VersionLookup::KeyedThenParentId),
            (Some("surrealdb-3.3.5"), VersionLookup::KeyedThenBoundId),
            (Some("3.1.5"), VersionLookup::KeyedThenBoundId),
            (Some("portable-mem"), VersionLookup::KeyedThenBoundId),
            (Some(""), VersionLookup::KeyedThenBoundId),
            (None, VersionLookup::KeyedThenBoundId),
        ] {
            assert_eq!(VersionLookup::for_ledger(v, true), want, "{v:?}");
        }
    }

    #[test]
    fn durable_versions_read_the_keyed_row_first() {
        let page = "SELECT * OMIT blob FROM game WHERE id > game:a ORDER BY id LIMIT 10";
        let keyed = with_durable_row_versions(page);
        assert_eq!(keyed, with_durable_row_versions_using(page, VersionLookup::Keyed));
        assert!(keyed.starts_with("SELECT *, type::record('_00_version', [id]).version ?? _00_rv ?? 1 AS _00_rv OMIT blob FROM game"), "{keyed}");
        assert!(!keyed.contains("record_id"), "no index lookup at all: {keyed}");
        let v3 = with_durable_row_versions_using(page, VersionLookup::KeyedThenBoundId);
        assert!(v3.starts_with("SELECT *, type::record('_00_version', [id]).version ?? { LET $spky_row_id = id;"), "{v3}");
        assert!(v3.contains("record_id = $spky_row_id"), "{v3}");
        let v4 = with_durable_row_versions_using(page, VersionLookup::KeyedThenParentId);
        assert!(v4.starts_with("SELECT *, type::record('_00_version', [id]).version ?? (SELECT VALUE version FROM _00_version WHERE record_id = $parent.id LIMIT 1)[0] ?? _00_rv ?? 1 AS _00_rv OMIT blob FROM game"), "{v4}");
        assert!(!v4.contains("$spky_row_id"), "{v4}");
    }
}

/// How a scan reads each row's version from the `_00_version` ledger (see
/// [`version_ledger`]).
///
/// A keyed ledger row is one key read per scanned row on every server:
/// measured 2026-11-16, a 1000-row page over a 200k-row ledger took 13 ms on
/// SurrealDB 4.0.1 and 25 ms on 3.3.5. While legacy rows remain, a row with no
/// keyed entry falls back to the old correlated `record_id` subquery, which
/// the two SurrealDB lines plan in opposite ways (3.3.5 seeks the index for
/// an id bound in a block first and scans the ledger on `$parent.id`; 4.0.1
/// the reverse; the wrong form took 84 s for 1000 rows on a 200k ledger). The
/// fallback is behind `??`, which evaluates its right side only when the
/// keyed read is NONE, so a migrated row never pays for it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VersionLookup {
    /// Every ledger row is keyed: no fallback, the same on every server.
    #[default]
    Keyed,
    /// Legacy rows remain: keyed, else the lookup with the outer id bound
    /// first (`LET`), the form SurrealDB 3 plans as an index read.
    KeyedThenBoundId,
    /// Legacy rows remain: keyed, else the lookup on `$parent.id`, the form
    /// SurrealDB 4 plans as an index read.
    KeyedThenParentId,
}

impl VersionLookup {
    /// The lookup for a ledger that still holds legacy rows (or not) on a
    /// server whose `/version` reads `server_version` (`surrealdb-4.0.1`,
    /// `3.3.5`; `None` when it could not be read). Without legacy rows the
    /// server does not matter. Resolve it per scan (see
    /// [`version_ledger::HEAD_QUERY`]): both inputs change under a running
    /// process, when the migration finishes or the server is upgraded.
    pub fn for_ledger(server_version: Option<&str>, legacy_rows_remain: bool) -> Self {
        if !legacy_rows_remain {
            return Self::Keyed;
        }
        let major = server_version.and_then(|v| {
            let v = v.trim();
            let v = v.strip_prefix("surrealdb-").unwrap_or(v);
            let v = v.strip_prefix('v').unwrap_or(v);
            v.split('.').next().and_then(|major| major.parse::<u32>().ok())
        });
        match major {
            Some(major) if major >= 4 => Self::KeyedThenParentId,
            _ => Self::KeyedThenBoundId,
        }
    }
}

/// Include durable row versions when scanning upstream application tables.
/// Call only when INFO FOR DB contains `_00_version`; replicas already carry
/// `_00_rv`, and bare integration databases may have no version table.
/// The keyed form; see [`with_durable_row_versions_using`].
pub fn with_durable_row_versions(page_query: &str) -> String {
    with_durable_row_versions_using(page_query, VersionLookup::Keyed)
}

/// [`with_durable_row_versions`] with the given [`VersionLookup`].
pub fn with_durable_row_versions_using(page_query: &str, lookup: VersionLookup) -> String {
    let projection = match lookup {
        VersionLookup::Keyed => {
            "SELECT *, type::record('_00_version', [id]).version ?? _00_rv ?? 1 AS _00_rv"
        }
        // Bind the outer id before planning the lookup. A correlated $parent.id
        // predicate makes SurrealDB 3 scan the entire ledger for every source row.
        VersionLookup::KeyedThenBoundId => "SELECT *, type::record('_00_version', [id]).version ?? { LET $spky_row_id = id; RETURN (SELECT VALUE version FROM _00_version WHERE record_id = $spky_row_id LIMIT 1)[0]; } ?? _00_rv ?? 1 AS _00_rv",
        // SurrealDB 4 scans the ledger for a bound id and seeks the index on this.
        VersionLookup::KeyedThenParentId => "SELECT *, type::record('_00_version', [id]).version ?? (SELECT VALUE version FROM _00_version WHERE record_id = $parent.id LIMIT 1)[0] ?? _00_rv ?? 1 AS _00_rv",
    };
    page_query.replacen("SELECT *", projection, 1)
}

/// The SurrealQL literal for a record id as a SELECT returns it: SurrealDB's
/// own spelling (`t:abc`, `` t:`a-b` ``, `t:42`, `t:u'…'`, `t:[1, 2]`), which
/// parses back to the same id, key type included. An id without the `table:`
/// prefix is taken as the key.
///
/// What a keyset pager resumes from. `type::record('t', '<key>')` made every
/// key a string: after a numeric key the next page skipped every other number
/// (a table of numeric ids ended after its first page) and a uuid key did not
/// parse. A `<record> '<id>'` cast round-trips too, but SurrealDB 3.1 cannot
/// check it before decoding each row, which made a keyset page 3-4x slower.
pub fn record_id_literal(table: &str, id: &str) -> String {
    if id.starts_with(table) && id[table.len()..].starts_with(':') {
        id.to_string()
    } else {
        format!("{table}:{id}")
    }
}

#[cfg(test)]
mod ingest_batch_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn old_registration_defaults_to_single_ingest_and_new_capability_roundtrips() {
        let old: SspRegistration = serde_json::from_value(json!({"ssp_id":"a","url":"http://ssp","version":"old"})).unwrap();
        assert_eq!(old.ingest_batch_limit, 0);
        let modern: SspRegistration = serde_json::from_value(json!({
            "ssp_id":"a","url":"http://ssp","version":"modern","ingest_batch_limit":MAX_INGEST_BATCH_RECORDS
        })).unwrap();
        let value = serde_json::to_value(modern).unwrap();
        assert_eq!(value["ingest_batch_limit"], MAX_INGEST_BATCH_RECORDS);
        assert!(table_excluded_from_sync("_00_sync_evidence"));
    }

    #[test]
    fn batch_uses_existing_single_record_wire_shape() {
        let body = json!({"records":[{"table":"thread","op":"UPDATE","id":"thread:a","record":{"_00_rv":4}}]});
        let batch: IngestBatchRequest = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(batch.records[0].id,"thread:a");
        assert_eq!(batch.records[0].job_assignee,None);
        assert_eq!(serde_json::to_value(batch).unwrap()["records"][0]["record"],body["records"][0]["record"]);
    }
}
