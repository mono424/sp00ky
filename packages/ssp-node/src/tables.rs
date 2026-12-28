//! Per-user dedicated table helpers for `_00_query` / `_00_list_ref`.
//!
//! The SurrealDB v3 LIVE-permission path silently filters notifications when
//! the inserter and the LIVE-subscriber are different sessions — even when the
//! subscriber's permission expression would pass for the new row. As a
//! workaround the SSP can be configured (via `SPKY_SSP_REF_MODE=dedicated`) to
//! use a per-user pair of tables `_00_query_user_<id>` and
//! `_00_list_ref_user_<id>` whose permission rule is hardcoded against a
//! literal user record id.
//!
//! Ported onto the [`Db`] port (was `apps/ssp/src/tables.rs`): DDL runs through
//! `db.query`, and errors already surface as `DbError` (the SDK's `.check()`
//! semantics fold into `SurrealSdkDb::query`). `INFO FOR DB` parsing uses the
//! port's flattened-JSON convention (`{"tables": {name: "DEFINE ..."}}`).

use anyhow::{Context, Result};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::{debug, warn};

use ssp_protocol::{list_ref_table_for, sanitize_user_id, RefMode, ANON_AUTH_ID};

use crate::db_retry::query_retrying;
use crate::ports::Db;

/// Per-user tables this process has already defined, keyed by sanitized uid.
///
/// `ensure_user_tables` used to issue `DEFINE TABLE OVERWRITE` on EVERY
/// registration. A client registering its 70 views after a bootstrap fired 70
/// schema statements against the same table inside a few seconds, and
/// SurrealDB answered some of them with a transaction conflict, which the
/// register handler turned into a 500 for that registration. The DDL is
/// idempotent and the definition only changes with a release, so once per
/// process per user is enough. The drop paths evict the entry so a re-created
/// table is defined again.
static ENSURED_USER_TABLES: std::sync::OnceLock<std::sync::Mutex<HashSet<String>>> =
    std::sync::OnceLock::new();
static ENSURED_ANON_TABLE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn ensured_user_tables() -> &'static std::sync::Mutex<HashSet<String>> {
    ENSURED_USER_TABLES.get_or_init(|| std::sync::Mutex::new(HashSet::new()))
}

fn user_table_ensured(uid: &str) -> bool {
    ensured_user_tables()
        .lock()
        .map(|set| set.contains(uid))
        .unwrap_or(false)
}

fn mark_user_table_ensured(uid: &str) {
    if let Ok(mut set) = ensured_user_tables().lock() {
        set.insert(uid.to_string());
    }
}

fn forget_user_table(uid: &str) {
    if let Ok(mut set) = ensured_user_tables().lock() {
        set.remove(uid);
    }
}

/// One in-flight `DEFINE` per user. A login registers its views in one burst,
/// and before this every registration issued the same DDL against the same
/// catalog at once; RocksDB refused all but one with "Resource busy", the
/// retry budget (no backoff) lost the same race five times over, and the
/// registration answered 500 — five times in one second for one user on
/// whitepawn, 2026-09-15. The first caller defines the table; the rest wait
/// on its lock and then find the memo set.
static ENSURING_USER_TABLES: std::sync::OnceLock<
    std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
> = std::sync::OnceLock::new();

fn ensure_lock(uid: &str) -> Arc<tokio::sync::Mutex<()>> {
    let map = ENSURING_USER_TABLES.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    let mut map = map.lock().unwrap_or_else(|e| e.into_inner());
    Arc::clone(map.entry(uid.to_string()).or_default())
}

fn release_ensure_lock(uid: &str) {
    if let Some(map) = ENSURING_USER_TABLES.get() {
        if let Ok(mut map) = map.lock() {
            map.remove(uid);
        }
    }
}

/// Returns the `_00_list_ref` table name for the given mode + user.
pub fn list_ref_table(mode: RefMode, auth_id: &str) -> String {
    list_ref_table_for(mode, auth_id)
}

/// Whether a query failed only because the table it names was never defined.
///
/// The per-user `_00_list_ref_user_<id>` table is created the first time that
/// user registers a view. Deleting a record owned by someone who never did
/// therefore targets a table that does not exist — vacuously nothing to
/// clean, but SurrealDB answers with an error and the orphan-proof delete
/// logged it as one, several times a minute, forever.
pub fn is_missing_table_error(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    m.contains("does not exist") && m.contains("table")
}

/// Field DDL shared by the anon and per-user `_00_list_ref_*` tables. `mark`
/// is the comment on the last field, see [`define_unless_current`].
fn list_ref_fields(tbl: &str, mark: &str) -> String {
    format!(
        r#"
DEFINE FIELD OVERWRITE in ON TABLE {tbl} TYPE record;
DEFINE FIELD OVERWRITE out ON TABLE {tbl} TYPE record;
DEFINE FIELD OVERWRITE clientId ON TABLE {tbl} TYPE string;
DEFINE FIELD OVERWRITE auth_id ON TABLE {tbl} TYPE string DEFAULT '';
DEFINE FIELD OVERWRITE version ON TABLE {tbl} TYPE int;
DEFINE FIELD OVERWRITE updatedAt ON TABLE {tbl} TYPE datetime VALUE time::now() READONLY;
DEFINE FIELD OVERWRITE parent ON TABLE {tbl} TYPE option<record<{tbl}>>;
DEFINE FIELD OVERWRITE parent_rel ON TABLE {tbl} TYPE option<string> COMMENT '{mark}';
"#,
        tbl = tbl,
    )
}

/// The mark a definition leaves on its table: a digest of its whole DDL, so
/// any change to the rule or the fields makes a new one.
fn definition_mark(ddl: impl Fn(&str) -> String) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(ddl("").as_bytes());
    let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!("sp00ky:{hex}")
}

/// Run a table's DDL in one transaction, unless the table already carries
/// this definition's mark.
///
/// Every restart starts with an empty memo, and used to redefine the table of
/// each user who came back although nothing about it had changed. Redefining
/// a table that exists is not free: SurrealDB 4 queues its rows for a
/// migration pass, and the statement took 0.25 s on a small machine and over
/// 4 s during a sign-in, all while the publication gate was held and every
/// other user's updates waited. Reading the mark takes a few milliseconds.
///
/// The mark sits on the last field and the DDL is one transaction, so a table
/// that has it has the rule and the other fields too. A read that fails
/// counts as "not current": the DDL is idempotent.
async fn define_unless_current(db: &dyn Db, tbl: &str, ddl: impl Fn(&str) -> String) -> Result<()> {
    let mark = definition_mark(&ddl);
    let current = db.query(&format!("INFO FOR TABLE {tbl}"), &[]).await.ok().is_some_and(|info| {
        info.first()
            .and_then(|v| v.pointer("/fields/parent_rel"))
            .and_then(|v| v.as_str())
            .is_some_and(|field| field.contains(&format!("COMMENT '{mark}'")))
    });
    if current {
        return Ok(());
    }
    query_retrying(db, &in_one_transaction(&ddl(&mark)), &[]).await?;
    Ok(())
}

/// Define the shared `_00_list_ref_anon` table used for unauthenticated
/// clients when `anonymousLiveQueries` is enabled. Unlike the per-user tables
/// it is `select FULL` (world-readable): a logged-out session has
/// `$auth = NONE`, so it can't be gated on `$auth.id`. Safe because the edges
/// only reference records the client could already read one-shot (the public
/// tables are readable by everyone). FULL rather than the equivalent
/// `WHERE true`, which SurrealDB 4.0.1 plans without indexes for record users.
/// Writes stay SSP-only (root bypasses the rule). Independent of `RefMode` and
/// never auto-dropped.
///
/// Readable by every signed-out session, but not delivered to every one: each
/// client's LIVE is filtered to edges whose `clientId` names one of its own
/// sockets (`listRefLive` in both client cores), which is why the edge writer
/// restamps `clientId` on this table's version bumps. Filtering by permission
/// instead would hide a reconnected client's own older edges from its
/// membership reads.
pub async fn ensure_anon_table(db: &dyn Db) -> Result<()> {
    ensure_anon_table_with(db, None).await
}

async fn ensure_anon_table_with(db: &dyn Db, gate: Option<&tokio::sync::Mutex<()>>) -> Result<()> {
    use std::sync::atomic::Ordering;
    if ENSURED_ANON_TABLE.load(Ordering::Acquire) {
        return Ok(());
    }
    let _publication = match gate {
        Some(gate) => Some(gate.lock().await),
        None => None,
    };
    if ENSURED_ANON_TABLE.load(Ordering::Acquire) {
        return Ok(());
    }
    let tbl = "_00_list_ref_anon";
    let ddl = |mark: &str| format!(
        "DEFINE TABLE OVERWRITE {tbl} SCHEMALESS \
         PERMISSIONS FOR select FULL, \
                     FOR create, update WHERE false, \
                     FOR delete WHERE false;{fields}",
        fields = list_ref_fields(tbl, mark),
    );
    define_unless_current(db, tbl, ddl)
        .await
        .context("Failed to ensure anonymous list_ref table")?;
    ENSURED_ANON_TABLE.store(true, Ordering::Release);
    Ok(())
}

/// `fn::sp00ky::session_live()` with its default body, defined only where the
/// internal schema has not defined it yet. The per-user tables below ask it,
/// and a rule calling a function that does not exist denies every row: an SSP
/// running ahead of `spky migrate` would otherwise blank every signed-in view.
/// `IF NOT EXISTS` never replaces the app's guard; the next migrate replaces
/// this default (`DEFINE FUNCTION OVERWRITE` in `meta_tables_remote.surql`).
pub const SESSION_GUARD_DEFAULT_DDL: &str =
    "DEFINE FUNCTION IF NOT EXISTS fn::sp00ky::session_live() -> bool { RETURN true; } PERMISSIONS FULL;";

/// DDL for one user's `_00_list_ref_user_<uid>` table, led by the guard's
/// default. Readable only by that user, and only while the app's session guard
/// holds for the reading session: SurrealDB re-evaluates the rule for every
/// LIVE notification with the subscriber's `$auth` and `$token`, so a socket
/// the app ended (say, one that authenticated before a password reset) stops
/// receiving edges without reconnecting. See the SESSION GUARD block in
/// `meta_tables_remote.surql`.
fn user_list_ref_ddl(tbl: &str, uid: &str, mark: &str) -> String {
    format!(
        "{guard}\
         DEFINE TABLE OVERWRITE {tbl} SCHEMALESS \
         PERMISSIONS FOR select WHERE $auth.id = user:{uid} AND fn::sp00ky::session_live(), \
                     FOR create, update WHERE false, \
                     FOR delete WHERE false;{fields}",
        guard = SESSION_GUARD_DEFAULT_DDL,
        fields = list_ref_fields(tbl, mark),
    )
}

/// A table's DDL as one transaction: the table, its rule and its fields
/// appear (or change) together. Run as separate statements, a fresh table
/// existed for a moment without its fields or its rule, and each statement
/// gave it a layout generation of its own while edge writes were landing.
fn in_one_transaction(ddl: &str) -> String {
    format!("BEGIN TRANSACTION;\n{ddl}\nCOMMIT TRANSACTION;")
}

/// Issue idempotent `DEFINE TABLE OVERWRITE` + field DDL for the per-user
/// `_00_list_ref_user_<id>` table. No-op in `RefMode::Single`, and when
/// `auth_id` doesn't sanitize cleanly (falls back to the global table, logged
/// at the call site). Idempotent via `OVERWRITE`.
///
/// For a caller that already holds the publication gate (the publisher, and
/// the cleanup it runs). Everyone else uses [`ensure_user_tables_gated`].
pub async fn ensure_user_tables(db: &dyn Db, mode: RefMode, auth_id: &str) -> Result<()> {
    ensure_user_tables_with(db, mode, auth_id, None).await
}

/// [`ensure_user_tables`] that takes the publication `gate` before any DDL,
/// so the DDL never runs beside a publication round writing to the table.
/// Free when the table is already defined: the gate is only taken when there
/// is DDL to issue.
///
/// DDL on an edge table racing edge writes to it is what left rows SurrealDB
/// 4.0.1 could no longer read or delete ("names generation 47, outside the
/// table's generations 48 to 48", whitepawn 2026-11-21): a table removed and
/// defined again starts a new generation ring, and a write that was already
/// in flight lands its rows in the generation that just left it.
pub async fn ensure_user_tables_gated(
    db: &dyn Db,
    mode: RefMode,
    auth_id: &str,
    gate: &tokio::sync::Mutex<()>,
) -> Result<()> {
    ensure_user_tables_with(db, mode, auth_id, Some(gate)).await
}

async fn ensure_user_tables_with(
    db: &dyn Db,
    mode: RefMode,
    auth_id: &str,
    gate: Option<&tokio::sync::Mutex<()>>,
) -> Result<()> {
    // Anonymous clients share the dedicated `_00_list_ref_anon` table in both
    // ref modes (the handler only ever passes the sentinel when the flag is on).
    if auth_id == ANON_AUTH_ID {
        return ensure_anon_table_with(db, gate).await;
    }
    if mode == RefMode::Single {
        return Ok(());
    }
    let Some(uid) = sanitize_user_id(auth_id) else {
        if auth_id.is_empty() {
            // Routine, not a fault: `fn::query::register` sends
            // `<string>($auth.id OR '')`, so any registration issued before
            // the session's auth is established carries ''. It used to warn
            // once per registration, which on a busy client meant dozens of
            // WARN lines a minute for something the register handler now
            // repairs itself (`Node::adopt_view_identity`).
            debug!(
                target: "ssp::tables",
                "registration asserted no identity; per-user tables skipped until one does"
            );
        } else {
            warn!(
                target: "ssp::tables",
                auth_id = %auth_id,
                "auth_id is not a valid table-name segment; dedicated tables skipped, falling back to global"
            );
        }
        return Ok(());
    };

    if user_table_ensured(&uid) {
        return Ok(());
    }
    // Gate first, then the per-user lock: the publisher calls in holding the
    // gate, so the other order could deadlock against it.
    let _publication = match gate {
        Some(gate) => Some(gate.lock().await),
        None => None,
    };
    let lock = ensure_lock(&uid);
    let _in_flight = lock.lock().await;
    // A concurrent registration for the same user may have defined it while
    // this one waited.
    if user_table_ensured(&uid) {
        return Ok(());
    }

    let tbl = format!("_00_list_ref_user_{}", uid);
    // Retried: this DDL is issued from `/view/register`, and a registration
    // burst has every client defining its own table against the same catalog
    // at once. `db_retry`'s own doc names `_00_list_ref_*` as a hot row for
    // exactly this reason — it was just never wired up here, so a lost
    // optimistic-concurrency race 500'd the registration outright and the
    // client's view never came up. Seen on whitepawn: twelve of these inside
    // one second during a re-registration storm.
    define_unless_current(db, &tbl, |mark| user_list_ref_ddl(&tbl, &uid, mark))
        .await
        .with_context(|| format!("Failed to ensure per-user list_ref table for {}", auth_id))?;
    mark_user_table_ensured(&uid);
    release_ensure_lock(&uid);
    Ok(())
}

/// Inverse of `ensure_user_tables`: remove the per-user table when the owning
/// `user` record is deleted. No-op in `RefMode::Single` / when `auth_id`
/// doesn't sanitize. Idempotent (`REMOVE TABLE IF EXISTS`).
pub async fn drop_user_tables(db: &dyn Db, mode: RefMode, auth_id: &str) -> Result<()> {
    if mode == RefMode::Single {
        return Ok(());
    }
    let Some(uid) = sanitize_user_id(auth_id) else {
        return Ok(());
    };
    // Forget first: if the REMOVE fails half-way the next registration
    // re-issues the DEFINE, which is harmless; the reverse order could skip
    // a DEFINE the table now needs.
    forget_user_table(&uid);
    let ddl = format!("REMOVE TABLE IF EXISTS _00_list_ref_user_{};", uid);
    db.query(&ddl, &[])
        .await
        .with_context(|| format!("Failed to drop per-user list_ref table for {}", auth_id))?;
    Ok(())
}

/// Drop a user's per-user table iff they have no remaining registered query in
/// `_00_query`. Called after a TTL sweep. No-op in `RefMode::Single`.
pub async fn drop_user_table_if_unused(db: &dyn Db, mode: RefMode, auth_id: &str) -> Result<()> {
    if mode == RefMode::Single {
        return Ok(());
    }
    let results = db
        .query(
            "SELECT VALUE count() FROM _00_query WHERE auth_id = $a GROUP ALL",
            &[("a", json!(auth_id))],
        )
        .await
        .with_context(|| format!("count remaining queries for {}", auth_id))?;
    let count = results
        .first()
        .and_then(first_i64)
        .unwrap_or(0);
    if count == 0 {
        drop_user_tables(db, mode, auth_id).await?;
    }
    Ok(())
}

/// Best-effort: drop every `_00_list_ref_user_<id>` table whose owner has no
/// live query in `_00_query`. No-op in `RefMode::Single`.
pub async fn drop_orphaned_user_tables(db: &dyn Db, mode: RefMode) -> Result<()> {
    for uid in orphaned_user_tables(db, mode).await? {
        remove_user_table(db, &uid).await;
    }
    Ok(())
}

/// Forget and remove `_00_list_ref_user_<uid>`, logging a failure.
pub async fn remove_user_table(db: &dyn Db, uid: &str) {
    forget_user_table(uid);
    let tbl = format!("_00_list_ref_user_{uid}");
    if let Err(e) = db.query(&format!("REMOVE TABLE IF EXISTS {tbl};"), &[]).await {
        warn!(target: "ssp::tables", table = %tbl, error = %e, "drop orphaned per-user table failed");
    }
}

/// The sanitized uids of the `_00_list_ref_user_<uid>` tables whose owner has
/// no query in `_00_query`, for [`drop_orphaned_user_tables`]. Empty in
/// `RefMode::Single`.
pub async fn orphaned_user_tables(db: &dyn Db, mode: RefMode) -> Result<Vec<String>> {
    if mode == RefMode::Single {
        return Ok(Vec::new());
    }

    // Flattened JSON: INFO FOR DB → { "tables": { name: "DEFINE ..." } }.
    let info = db.query("INFO FOR DB", &[]).await.context("INFO FOR DB")?;
    let per_user: Vec<String> = info
        .first()
        .and_then(|v| v.get("tables"))
        .and_then(|t| t.as_object())
        .map(|m| {
            m.keys()
                .filter(|n| n.starts_with("_00_list_ref_user_"))
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    if per_user.is_empty() {
        return Ok(Vec::new());
    }

    // Sanitized uids that still back a live query.
    let auth_rows = db
        .query("SELECT VALUE auth_id FROM _00_query", &[])
        .await
        .context("select live auth_ids")?;
    let live_uids: HashSet<String> = auth_rows
        .first()
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str())
                .filter_map(sanitize_user_id)
                .collect()
        })
        .unwrap_or_default();

    Ok(per_user
        .iter()
        .map(|tbl| tbl.trim_start_matches("_00_list_ref_user_").to_string())
        .filter(|uid| !live_uids.contains(uid))
        .collect())
}

/// Extract a leading integer from a flattened query result (`GROUP ALL count()`
/// returns `[count]` or a bare number depending on shape).
fn first_i64(v: &serde_json::Value) -> Option<i64> {
    match v {
        serde_json::Value::Array(a) => a.first().and_then(|x| x.as_i64()),
        other => other.as_i64(),
    }
}

#[cfg(test)]
mod missing_table_tests {
    use super::is_missing_table_error;

    #[test]
    fn recognises_surrealdb_s_missing_table_wording() {
        // Verbatim from whitepawn's SSP log.
        assert!(is_missing_table_error(
            "query: The table '_00_list_ref_user_b2go6j6xwozr621ve5dm' does not exist"
        ));
    }

    #[test]
    fn leaves_every_other_failure_an_error() {
        assert!(!is_missing_table_error("Transaction conflict: Resource busy"));
        assert!(!is_missing_table_error("The field 'x' does not exist"));
    }
}
#[cfg(test)]
mod ensure_once_tests {
    use super::*;
    use crate::ports::DbError;
    use std::sync::Mutex;

    /// Records every statement it is asked to run and answers nothing.
    #[derive(Default)]
    struct RecordingDb {
        statements: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl Db for RecordingDb {
        async fn query(
            &self,
            surql: &str,
            _binds: &[(&str, serde_json::Value)],
        ) -> Result<Vec<serde_json::Value>, DbError> {
            self.statements.lock().unwrap().push(surql.to_string());
            // Stay in flight for a moment so concurrent callers overlap the way
            // a real DDL round-trip lets them.
            tokio::task::yield_now().await;
            Ok(vec![])
        }
        async fn version(&self) -> Result<String, DbError> {
            Ok("test".into())
        }
    }

    /// The login burst: every view of a fresh session registers at once, so
    /// `ensure_user_tables` runs N times concurrently for one user. One DDL
    /// must reach the database, not N racing copies of it.
    #[tokio::test]
    async fn a_concurrent_burst_for_one_user_defines_the_table_once() {
        let auth_id = "user:ensureburst_d4e5f6";
        let db = RecordingDb::default();
        let (a, b, c, d, e) = tokio::join!(
            ensure_user_tables(&db, RefMode::Dedicated, auth_id),
            ensure_user_tables(&db, RefMode::Dedicated, auth_id),
            ensure_user_tables(&db, RefMode::Dedicated, auth_id),
            ensure_user_tables(&db, RefMode::Dedicated, auth_id),
            ensure_user_tables(&db, RefMode::Dedicated, auth_id),
        );
        for r in [a, b, c, d, e] {
            r.expect("ensure");
        }
        assert_eq!(ddl_count(&db, "DEFINE TABLE OVERWRITE _00_list_ref_user_ensureburst_d4e5f6"), 1, "one DEFINE for the burst");
    }

    fn ddl_count(db: &RecordingDb, needle: &str) -> usize {
        db.statements
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.contains(needle))
            .count()
    }

    #[tokio::test]
    async fn per_user_ddl_runs_once_per_process_until_the_table_is_dropped() {
        // Unique per test: the cache is process-wide and tests run in parallel.
        let auth_id = "user:ensureonce_a1b2c3";
        let db = RecordingDb::default();

        ensure_user_tables(&db, RefMode::Dedicated, auth_id).await.unwrap();
        ensure_user_tables(&db, RefMode::Dedicated, auth_id).await.unwrap();
        ensure_user_tables(&db, RefMode::Dedicated, auth_id).await.unwrap();
        assert_eq!(
            ddl_count(&db, "DEFINE TABLE OVERWRITE _00_list_ref_user_ensureonce_a1b2c3"),
            1,
            "a burst of registrations issues the DDL once"
        );

        // Dropping the table (user deleted, or TTL sweep found it unused)
        // must make the next registration define it again.
        drop_user_tables(&db, RefMode::Dedicated, auth_id).await.unwrap();
        ensure_user_tables(&db, RefMode::Dedicated, auth_id).await.unwrap();
        assert_eq!(ddl_count(&db, "REMOVE TABLE IF EXISTS _00_list_ref_user_ensureonce_a1b2c3"), 1);
        assert_eq!(
            ddl_count(&db, "DEFINE TABLE OVERWRITE _00_list_ref_user_ensureonce_a1b2c3"),
            2,
            "re-defined after a drop"
        );
    }

    /// A registration burst has every client defining its own per-user table
    /// against the same catalog at once, so this DDL loses
    /// optimistic-concurrency races. Without a retry the loser 500s
    /// `/view/register` and that client's view never comes up.
    #[tokio::test]
    async fn a_write_conflict_on_the_define_is_retried() {
        struct ConflictThenOk {
            attempts: std::sync::atomic::AtomicUsize,
        }
        #[async_trait::async_trait]
        impl Db for ConflictThenOk {
            async fn query(
                &self,
                surql: &str,
                _binds: &[(&str, serde_json::Value)],
            ) -> Result<Vec<serde_json::Value>, DbError> {
                if surql.starts_with("INFO") {
                    return Ok(vec![]);
                }
                let n = self.attempts.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                if n == 0 {
                    return Err(DbError::Query(
                        "Transaction conflict: Resource busy: . This transaction can be retried"
                            .into(),
                    ));
                }
                Ok(vec![])
            }
            async fn version(&self) -> Result<String, DbError> {
                Ok("test".into())
            }
        }

        let db = ConflictThenOk {
            attempts: std::sync::atomic::AtomicUsize::new(0),
        };
        ensure_user_tables(&db, RefMode::Dedicated, "user:retried_after_conflict_q1")
            .await
            .expect("a write conflict must be retried, not surfaced as a 500");
        assert_eq!(
            db.attempts.load(std::sync::atomic::Ordering::Acquire),
            2,
            "the DDL should have run twice: the conflict, then the retry"
        );
    }

    #[tokio::test]
    async fn a_failed_define_is_not_remembered() {
        struct FailingDb;
        #[async_trait::async_trait]
        impl Db for FailingDb {
            async fn query(
                &self,
                _surql: &str,
                _binds: &[(&str, serde_json::Value)],
            ) -> Result<Vec<serde_json::Value>, DbError> {
                Err(DbError::Transport("resource busy".into()))
            }
            async fn version(&self) -> Result<String, DbError> {
                Ok("test".into())
            }
        }
        let auth_id = "user:ensureonce_failed_x9";
        assert!(ensure_user_tables(&FailingDb, RefMode::Dedicated, auth_id).await.is_err());

        // The conflict was transient; the next attempt must actually run the DDL.
        let db = RecordingDb::default();
        ensure_user_tables(&db, RefMode::Dedicated, auth_id).await.unwrap();
        assert_eq!(ddl_count(&db, "DEFINE TABLE OVERWRITE _00_list_ref_user_ensureonce_failed_x9"), 1);
    }

    /// The DDL never runs beside a publication round: while a round holds
    /// the gate, a registration that has a table to define waits for it. A
    /// table this process already defined needs no gate at all, so the
    /// registrations that follow are not held behind rounds.
    #[tokio::test]
    async fn the_define_waits_for_the_publication_gate_and_a_defined_table_does_not() {
        let gate = tokio::sync::Mutex::new(());
        let db = RecordingDb::default();
        let auth_id = "user:gated_ddl_k7";
        let round = gate.lock().await;
        let define = ensure_user_tables_gated(&db, RefMode::Dedicated, auth_id, &gate);
        tokio::pin!(define);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut define).await.is_err(),
            "no DDL while a round holds the gate"
        );
        assert_eq!(ddl_count(&db, "DEFINE TABLE OVERWRITE _00_list_ref_user_gated_ddl_k7"), 0);
        drop(round);
        define.await.unwrap();
        assert_eq!(ddl_count(&db, "DEFINE TABLE OVERWRITE _00_list_ref_user_gated_ddl_k7"), 1);

        let _round = gate.lock().await;
        tokio::time::timeout(
            std::time::Duration::from_millis(50),
            ensure_user_tables_gated(&db, RefMode::Dedicated, auth_id, &gate),
        )
        .await
        .expect("a defined table takes no gate")
        .unwrap();
    }

    /// The table, its rule and its fields land together: a table defined in
    /// separate statements was briefly there without its fields or its rule.
    #[tokio::test]
    async fn the_table_and_its_fields_are_defined_in_one_transaction() {
        let db = RecordingDb::default();
        ensure_user_tables(&db, RefMode::Dedicated, "user:one_tx_m3").await.unwrap();
        let statements = db.statements.lock().unwrap();
        let ddl = statements
            .iter()
            .find(|s| s.contains("DEFINE TABLE OVERWRITE _00_list_ref_user_one_tx_m3"))
            .expect("the DDL ran");
        assert!(ddl.starts_with("BEGIN TRANSACTION;"), "{ddl}");
        assert!(ddl.trim_end().ends_with("COMMIT TRANSACTION;"), "{ddl}");
        assert!(ddl.contains("DEFINE TABLE OVERWRITE _00_list_ref_user_one_tx_m3"));
        assert!(ddl.contains("DEFINE FIELD OVERWRITE parent_rel ON TABLE _00_list_ref_user_one_tx_m3"));
    }

    /// Answers `INFO FOR TABLE` with one definition of the last field.
    struct DefinedDb {
        parent_rel: String,
        inner: RecordingDb,
    }

    #[async_trait::async_trait]
    impl Db for DefinedDb {
        async fn query(
            &self,
            surql: &str,
            binds: &[(&str, serde_json::Value)],
        ) -> Result<Vec<serde_json::Value>, DbError> {
            self.inner.query(surql, binds).await?;
            Ok(if surql.starts_with("INFO") { vec![json!({ "fields": { "parent_rel": self.parent_rel } })] } else { vec![] })
        }
        async fn version(&self) -> Result<String, DbError> {
            Ok("test".into())
        }
    }

    /// After a restart the memo is empty, but the tables are still there.
    /// One that carries this definition's mark is left alone; one with an
    /// older mark, or none, is defined again.
    #[tokio::test]
    async fn a_restart_redefines_only_a_table_whose_definition_changed() {
        let define = "DEFINE TABLE OVERWRITE _00_list_ref_user_restart_r8";
        let first = RecordingDb::default();
        ensure_user_tables(&first, RefMode::Dedicated, "user:restart_r8").await.unwrap();
        let ddl = first.statements.lock().unwrap().iter().find(|s| s.contains(define)).cloned().expect("defined");
        let mark = ddl.split("COMMENT '").nth(1).and_then(|s| s.split('\'').next()).expect("the DDL leaves a mark").to_string();

        for (comment, defines) in [(format!(" COMMENT '{mark}'"), 0), (" COMMENT 'sp00ky:0000000000000000'".into(), 1), (String::new(), 1)] {
            forget_user_table("restart_r8"); // what a restart does
            let db = DefinedDb {
                parent_rel: format!("DEFINE FIELD parent_rel ON _00_list_ref_user_restart_r8 TYPE none | string{comment} PERMISSIONS FULL"),
                inner: RecordingDb::default(),
            };
            ensure_user_tables(&db, RefMode::Dedicated, "user:restart_r8").await.unwrap();
            assert_eq!(ddl_count(&db.inner, define), defines, "comment: {comment:?}");
        }
    }

    /// The mark follows the definition: another rule or another table makes
    /// another mark.
    #[test]
    fn the_mark_is_a_digest_of_the_definition() {
        let of = |tbl: &'static str, uid: &'static str| definition_mark(move |mark| user_list_ref_ddl(tbl, uid, mark));
        assert_eq!(of("t", "a"), of("t", "a"));
        assert_ne!(of("t", "a"), of("t", "b"));
        assert_ne!(of("t", "a"), of("u", "a"));
    }
}
