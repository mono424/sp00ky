//! Tail SurrealDB's native change feed instead of letting `DEFINE EVENT`s
//! `http::post` every mutation out of the user's transaction.
//!
//! # Why
//!
//! The generated `_00_<table>_mutation` events used to call the scheduler's
//! `/ingest` INSIDE the transaction that made the change. That put the
//! scheduler's latency, the SSP's admission and the SSP's locks inside every
//! user write: a slow scheduler stalled writes, a scheduler restart failed
//! them, a transaction that failed at commit had already announced a change
//! that never happened, and a `DELETE _00_query` could deadlock against the
//! SSP's own TTL sweep through `/view/unregister` (2026-09-14).
//!
//! A `CHANGEFEED` clause on a table makes SurrealDB write the change into the
//! same transaction's commit, so `SHOW CHANGES FOR DATABASE SINCE <vs>` is
//! post-commit only, ordered by versionstamp, durable and resumable.
//! Verified on 3.1.5: cancelled and failed transactions never appear, a
//! versionstamp is `(unix_ms << 16) | counter`, and `SINCE` is inclusive.
//!
//! The feed is ordered by versionstamp, but it does not BECOME VISIBLE in that
//! order. `Transaction::commit` (3.1.5 `kvs/tx.rs`) takes the stamp in
//! `store_changes` and only then commits the storage transaction, which for a
//! big write takes a while. A small transaction that starts committing later
//! gets a later stamp and can be visible first; a tail that moved its cursor
//! past it never reads the big one. whitepawn lost whole 200-game imports that
//! way (2026-09-24 and 2026-09-27; drift repair put them back ten minutes
//! later). The tail's look-back sweep ([`TailerConfig::lookback_ms`]) re-reads
//! the last few seconds below the cursor and delivers what it had not seen.
//!
//! Within a transaction the feed is not in order either. A record written more
//! than once has one change per write, and the changes an event made come
//! before the write that fired it: a client's `UPDATE a SET next = 1` whose
//! event moves `next` to `x` reads `{x: 1, next: ""}`, then `{x: 0, next: 1}`
//! (verified on 4.0.1). All of them belong to the one ledger version the
//! transaction ended on. Delivered as they come, the last one, a state nobody
//! ever saw, stayed in the store, and the ones after the first carried a
//! version that did not advance, so the SSP made one up from its floor: from
//! then on the row was numbered in another count than its ledger, and clients
//! read every own write as a conflict. Such a record is delivered once, as the
//! database has it ([`ChangeSource::current_rows`]). That may be the state of a
//! later transaction already, whose own change of the record is then dropped.
//!
//! This module is the host-independent half: parsing, cursor arithmetic, gap
//! detection and the tail loop over two small traits. The scheduler and the
//! standalone SSP provide the source (a database handle) and the sink (their
//! ingest path).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use tracing::{debug, info, warn};

use crate::db::ReconnectingDb;

/// Table whose row every synced mutation touches inside the same transaction
/// (the generated events CREATE/UPDATE/DELETE a version row per record), so
/// one live query on it is a wake-up signal for every table with no extra
/// write and no hot row.
pub const DOORBELL_TABLE: &str = "_00_version";

/// Tables the doorbell also watches, best effort: they carry a changefeed but
/// their writes never touch `_00_version`, and their changes are wanted in
/// milliseconds rather than on the fallback interval. `_00_push_message` is a
/// direct push somebody is waiting to see on their screen.
pub const DOORBELL_EXTRA_TABLES: &[&str] = &["_00_push_message"];

/// Meta tables that carry a `CHANGEFEED` clause besides the user's synced
/// tables. `_00_version` rides along only to stamp `_00_rv`; `_00_query`
/// only for its DELETE (view teardown); `_00_heartbeat` for the probe;
/// `_00_push_message` for direct pushes, which the push host intercepts on the
/// ingest path (the table stays excluded from sync).
pub const CHANGEFEED_META_TABLES: &[&str] = &[
    "_00_version",
    "_00_query",
    "_00_user_feature",
    "_00_app_release",
    "_00_heartbeat",
    "_00_query_allowlist",
    "_00_push_message",
];

/// How far past `poll_limit` the tail widens a poll that one transaction
/// filled on its own.
const MAX_POLL_LIMIT_FACTOR: usize = 64;

/// SurrealDB clamps a `SHOW CHANGES` `LIMIT` to this (3.1.5 `cf/reader.rs`).
/// A larger limit comes back with at most this many keys, which `is_full`
/// would read as the end of the feed, so no poll ever asks for more.
pub const MAX_SHOW_CHANGES_LIMIT: usize = 1000;

/// The widest poll the tail makes for `poll_limit`.
fn widest_limit(poll_limit: usize) -> usize {
    poll_limit
        .saturating_mul(MAX_POLL_LIMIT_FACTOR)
        .min(MAX_SHOW_CHANGES_LIMIT)
}

/// Low 16 bits of a versionstamp are a per-millisecond counter.
const STAMP_SHIFT: u32 = 16;

/// Commit time (unix ms) encoded in a versionstamp.
pub fn stamp_ms(versionstamp: u64) -> u64 {
    versionstamp >> STAMP_SHIFT
}

/// The smallest versionstamp a commit at `unix_ms` could carry.
pub fn stamp_from_ms(unix_ms: u64) -> u64 {
    unix_ms << STAMP_SHIFT
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Parse a SurrealDB duration literal (`1d`, `12h`, `90m`, `30s`, `1d12h`)
/// into milliseconds. Only the units SurrealDB renders for a `CHANGEFEED`
/// clause are accepted; anything else is `None`.
pub fn parse_duration_ms(text: &str) -> Option<u64> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let mut total: u64 = 0;
    let mut num = String::new();
    let mut seen_unit = false;
    for c in text.chars() {
        if c.is_ascii_digit() {
            num.push(c);
            continue;
        }
        let n: u64 = num.parse().ok()?;
        num.clear();
        let unit_ms = match c {
            'w' => 7 * 24 * 3_600_000,
            'd' => 24 * 3_600_000,
            'h' => 3_600_000,
            'm' => 60_000,
            's' => 1_000,
            _ => return None,
        };
        total = total.checked_add(n.checked_mul(unit_ms)?)?;
        seen_unit = true;
    }
    if !num.is_empty() || !seen_unit {
        return None;
    }
    Some(total)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOp {
    Create,
    Update,
    Delete,
}

impl ChangeOp {
    pub fn as_str(&self) -> &'static str {
        match self {
            ChangeOp::Create => "CREATE",
            ChangeOp::Update => "UPDATE",
            ChangeOp::Delete => "DELETE",
        }
    }
}

/// One committed row change, ready to become an ingest.
#[derive(Debug, Clone)]
pub struct ChangeRecord {
    pub versionstamp: u64,
    pub table: String,
    /// Full record id, `table:key`.
    pub id: String,
    pub op: ChangeOp,
    /// The row after the change (`_00_rv` stamped when the transaction also
    /// wrote its version row). `None` for a delete: the feed carries only the
    /// id, the sink supplies the before-image if it needs one.
    pub record: Option<Value>,
    pub rv: Option<i64>,
    /// The transaction wrote the record several times, and the feed does not
    /// say which state it ended on (see the module docs): `record` is a guess
    /// until the tail has read the row back.
    pub reread: bool,
}

/// What one `SHOW CHANGES` result parsed into.
#[derive(Debug, Default)]
pub struct ParsedBatch {
    pub records: Vec<ChangeRecord>,
    /// Number of versionstamp entries (transactions) in the result.
    pub entries: usize,
    /// Number of feed keys the result spans, the unit `LIMIT` counts. See
    /// [`ParsedBatch::is_full`].
    pub keys: usize,
    /// Highest versionstamp seen; `SINCE` is inclusive so the next cursor is
    /// this plus one.
    pub max_versionstamp: Option<u64>,
    /// Changes dropped: DDL entries, version rows (folded into `rv`), rows the
    /// tail never forwards.
    pub skipped: usize,
}

impl ParsedBatch {
    pub fn next_cursor(&self, current: u64) -> u64 {
        match self.max_versionstamp {
            Some(vs) if vs >= current => vs + 1,
            _ => current,
        }
    }

    /// Whether the result stopped on `LIMIT` rather than at the end of the
    /// feed.
    ///
    /// `LIMIT` does not count transactions. SurrealDB stores one feed key per
    /// (versionstamp, table), all of a transaction's rows in one table sharing
    /// it, and `LIMIT n` stops after n keys. A full result can therefore end
    /// in the middle of its last transaction: verified on 3.1 (whitepawn,
    /// 2026-09-17), `LIMIT 1` at a transaction that wrote `_00_version` and
    /// `puzzle` returns that transaction with the version row only.
    pub fn is_full(&self, limit: usize) -> bool {
        self.keys >= limit
    }

    /// Drop the last transaction of a full result, which may be cut short, so
    /// the next poll (from [`ParsedBatch::next_cursor`], which is then that
    /// transaction's own versionstamp) reads it whole. `false`, and nothing
    /// changed, when it is the only transaction in the result.
    pub fn hold_back_last(&mut self) -> bool {
        let Some(last) = self.max_versionstamp else {
            return false;
        };
        if self.entries < 2 {
            return false;
        }
        self.records.retain(|r| r.versionstamp < last);
        self.entries -= 1;
        // Every earlier entry is at or after the poll's `SINCE` and below
        // `last`, so `last - 1` still passes `next_cursor`'s guard.
        self.max_versionstamp = Some(last - 1);
        true
    }
}

/// The table a single change is stored under, for [`ParsedBatch::keys`].
fn change_table(change: &Value) -> Option<String> {
    let row = change
        .get("delete")
        .or_else(|| change.get("current"))
        .or_else(|| change.get("update").filter(|u| u.is_object()));
    if let Some(row) = row {
        return record_id_of(row).and_then(|id| table_of(&id).map(str::to_owned));
    }
    change
        .get("define_table")
        .and_then(|d| d.get("name"))
        .and_then(|n| n.as_str())
        .map(str::to_owned)
}

/// Table name of a record id (`game:abc` -> `game`). Escaped ids keep their
/// table prefix, so the first colon is the split point either way.
pub fn table_of(id: &str) -> Option<&str> {
    let (table, _) = id.split_once(':')?;
    if table.is_empty() {
        None
    } else {
        Some(table)
    }
}

fn record_id_of(change: &Value) -> Option<String> {
    change.get("id").and_then(|v| v.as_str()).map(str::to_owned)
}

/// Turn the result array of one `SHOW CHANGES FOR DATABASE` statement into
/// change records, in commit order.
///
/// Entry shapes (SurrealDB 3.1.5, table defined with `INCLUDE ORIGINAL`):
/// - `{"update": {row}}` is a CREATE;
/// - `{"current": {row}, "update": [json-patch back to the original]}` is an
///   UPDATE, `current` is the row after it;
/// - `{"delete": {"id": ..}}` is a DELETE;
/// - `{"define_table": ..}` and any other DDL entry is skipped.
///
/// Within one entry (one transaction) the `_00_version` rows written by the
/// generated events are matched to their record by `record_id`, which stamps
/// `_00_rv` exactly as the HTTP events did, without a lookup and without the
/// race a lookup after the fact would have. `_00_query` rows are forwarded
/// only for their DELETE (view teardown); their UPDATE churn (heartbeats,
/// metrics) is dropped here.
pub fn parse_show_changes(result: &Value) -> ParsedBatch {
    let mut out = ParsedBatch::default();
    let Some(entries) = result.as_array() else {
        return out;
    };
    for entry in entries {
        let Some(vs) = entry.get("versionstamp").and_then(|v| v.as_u64()) else {
            continue;
        };
        out.entries += 1;
        out.max_versionstamp = Some(out.max_versionstamp.map_or(vs, |m| m.max(vs)));
        let Some(changes) = entry.get("changes").and_then(|c| c.as_array()) else {
            out.keys += 1;
            continue;
        };
        // A change whose table cannot be read counts as a key of its own:
        // overcounting only makes a result look full, which costs a re-read,
        // while undercounting would let a cut transaction through.
        let mut tables: HashSet<String> = HashSet::new();
        let mut unknown = 0;
        for change in changes {
            match change_table(change) {
                Some(table) => {
                    tables.insert(table);
                }
                None => unknown += 1,
            }
        }
        out.keys += (tables.len() + unknown).max(1);

        // First pass: the transaction's version stamps.
        let mut versions: HashMap<String, i64> = HashMap::new();
        for change in changes {
            let Some(row) = change.get("current").or_else(|| change.get("update")) else {
                continue;
            };
            if !row.is_object() {
                continue;
            }
            let Some(id) = record_id_of(row) else {
                continue;
            };
            if table_of(&id) != Some("_00_version") {
                continue;
            }
            if let (Some(record_id), Some(version)) = (
                row.get("record_id").and_then(|v| v.as_str()),
                row.get("version").and_then(|v| v.as_i64()),
            ) {
                versions.insert(record_id.to_string(), version);
            }
        }

        // Second pass: the record changes themselves.
        let first_of_entry = out.records.len();
        for change in changes {
            let Some(obj) = change.as_object() else {
                out.skipped += 1;
                continue;
            };
            if let Some(deleted) = obj.get("delete") {
                let Some(id) = record_id_of(deleted) else {
                    out.skipped += 1;
                    continue;
                };
                let Some(table) = table_of(&id).map(str::to_owned) else {
                    out.skipped += 1;
                    continue;
                };
                if table == "_00_version" || without_own_feed(&table) {
                    out.skipped += 1;
                    continue;
                }
                out.records.push(ChangeRecord {
                    versionstamp: vs,
                    table,
                    id,
                    op: ChangeOp::Delete,
                    record: None,
                    rv: None,
                    reread: false,
                });
                continue;
            }
            let (op, row) = if let Some(current) = obj.get("current") {
                (ChangeOp::Update, current)
            } else if let Some(update) = obj.get("update") {
                (ChangeOp::Create, update)
            } else {
                // define_table and friends.
                out.skipped += 1;
                continue;
            };
            if !row.is_object() {
                out.skipped += 1;
                continue;
            }
            let Some(id) = record_id_of(row) else {
                out.skipped += 1;
                continue;
            };
            let Some(table) = table_of(&id).map(str::to_owned) else {
                out.skipped += 1;
                continue;
            };
            if table == "_00_version" || table == "_00_query" || without_own_feed(&table) {
                out.skipped += 1;
                continue;
            }
            let rv = versions.get(&id).copied();
            let mut record = row.clone();
            if let (Some(v), Some(map)) = (rv, record.as_object_mut()) {
                map.insert("_00_rv".to_string(), Value::from(v));
            }
            out.records.push(ChangeRecord {
                versionstamp: vs,
                table,
                id,
                op,
                record: Some(record),
                rv,
                reread: false,
            });
        }
        out.skipped += fold_repeats(&mut out.records, first_of_entry);
    }
    out
}

/// Leave one record per row of the transaction that starts at `from`, marked
/// `reread` where there were several. A row the transaction created is a
/// create, whatever it did to it next. A row it also deleted is left as it is:
/// its delete has to reach the views. Answers how many records were dropped.
fn fold_repeats(records: &mut Vec<ChangeRecord>, from: usize) -> usize {
    let mut writes: HashMap<&str, (usize, bool)> = HashMap::new();
    let mut deleted: HashSet<&str> = HashSet::new();
    for r in &records[from..] {
        if r.op == ChangeOp::Delete {
            deleted.insert(&r.id);
            continue;
        }
        let (count, created) = writes.entry(&r.id).or_default();
        *count += 1;
        *created |= r.op == ChangeOp::Create;
    }
    let repeated: HashMap<String, bool> = writes
        .into_iter()
        .filter(|(id, (count, _))| *count > 1 && !deleted.contains(id))
        .map(|(id, (_, created))| (id.to_string(), created))
        .collect();
    if repeated.is_empty() {
        return 0;
    }
    let before = records.len();
    let mut kept: HashSet<String> = HashSet::new();
    // From the back: the last change is the guess, as it was before.
    let mut tail: Vec<ChangeRecord> = records.drain(from..).rev().collect();
    tail.retain_mut(|r| match repeated.get(&r.id) {
        None => true,
        Some(created) => {
            r.reread = true;
            if *created {
                r.op = ChangeOp::Create;
            }
            kept.insert(r.id.clone())
        }
    });
    records.extend(tail.into_iter().rev());
    before - records.len()
}

/// Ids per read back of [`ReadBack::settle`].
const REREAD_CHUNK: usize = 200;

/// Read backs that failed in a row before the tail goes on without them. The
/// cursor stands still for every table until then.
const REREAD_ATTEMPTS: u32 = 3;

/// How far a clock of the database may be ahead of this one, in
/// [`ReadBack::ahead`].
const REREAD_SKEW_MS: u64 = 60_000;

/// The rows the tail reads back, across its polls.
#[derive(Default)]
struct ReadBack {
    /// The cursor generation `ahead` belongs to, as in [`Seen`].
    generation: u64,
    /// Rows that were read back, with their version and when that was (unix
    /// ms). The database had them then as later transactions left them, which
    /// the tail has yet to come to: their changes of such a row, up to that
    /// version, are older than what was delivered.
    ahead: HashMap<String, (i64, u64)>,
    /// Read backs that failed since the last one that did not.
    failures: u32,
}

impl ReadBack {
    /// Put the database's row into every record marked `reread`, and drop the
    /// changes of rows that are ahead of the feed for that. A row that is gone
    /// by now is dropped too, its delete follows in the feed.
    ///
    /// `false` when the rows could not be read: the records are not to be
    /// delivered, the caller comes back with them. With `give_up`, or after
    /// [`REREAD_ATTEMPTS`], the feed's last change of each stands instead, a
    /// state the row may never have had, which nothing corrects before the row
    /// is written again: better than a tail that stands still.
    async fn settle(
        &mut self,
        source: &dyn ChangeSource,
        records: &mut Vec<ChangeRecord>,
        generation: u64,
        cfg: &TailerConfig,
        stats: &TailerStats,
        give_up: bool,
    ) -> bool {
        if self.generation != generation {
            self.generation = generation;
            self.ahead.clear();
        }
        // Past what was committed when the row was read, nothing is older.
        if let Some(first) = records.first() {
            let at = stamp_ms(first.versionstamp);
            self.ahead.retain(|_, (_, read)| read.saturating_add(REREAD_SKEW_MS) >= at);
        }
        let ids: Vec<String> = {
            let mut once = HashSet::new();
            records
                .iter()
                .filter(|r| r.reread && once.insert(&r.id))
                .map(|r| r.id.clone())
                .collect()
        };
        if ids.is_empty() && self.ahead.is_empty() {
            return true;
        }
        let mut rows: HashMap<&str, Option<Value>> = HashMap::new();
        for chunk in ids.chunks(REREAD_CHUNK) {
            let error = match tokio::time::timeout(cfg.poll_timeout, source.current_rows(chunk)).await {
                Ok(Ok(answer)) => {
                    self.failures = 0;
                    rows.extend(chunk.iter().map(String::as_str).zip(answer));
                    continue;
                }
                Ok(Err(e)) => e.to_string(),
                Err(_) => {
                    stats.poll_timeouts.fetch_add(1, Ordering::Relaxed);
                    source.note_stalled();
                    "timed out".to_string()
                }
            };
            self.failures = self.failures.saturating_add(1);
            stats.set_error(Some(format!("read back: {error}")));
            if !give_up && self.failures <= REREAD_ATTEMPTS {
                warn!(error, rows = chunk.len(), "Rows written several times in one transaction not read back; trying again");
                return false;
            }
            warn!(error, rows = chunk.len(), "Rows written several times in one transaction not read back; delivering the feed's last change of each");
            break;
        }
        let read = now_ms();
        let ahead = &mut self.ahead;
        records.retain_mut(|r| {
            if r.op == ChangeOp::Delete {
                ahead.remove(&r.id);
                return true;
            }
            if let Some(answer) = rows.get(r.id.as_str()).filter(|_| r.reread) {
                let Some(row) = answer else {
                    ahead.remove(&r.id);
                    return false;
                };
                let mut row = row.clone();
                // Without a keyed ledger row the version the transaction wrote stands.
                match (row.get("_00_rv").and_then(Value::as_i64), r.rv, row.as_object_mut()) {
                    (Some(version), _, _) => r.rv = Some(version),
                    (None, Some(version), Some(map)) => {
                        map.insert("_00_rv".to_string(), Value::from(version));
                    }
                    (None, _, _) => {}
                }
                r.record = Some(row);
                r.reread = false;
                let Some(version) = r.rv else { return true };
                // Two transactions of one batch can name the row.
                let again = ahead.get(&r.id).is_some_and(|(at, _)| *at >= version);
                ahead.insert(r.id.clone(), (version, read));
                return !again;
            }
            match (r.rv, ahead.get(&r.id)) {
                (Some(version), Some((at, _))) if version <= *at => false,
                (Some(_), Some(_)) => {
                    ahead.remove(&r.id);
                    true
                }
                _ => true,
            }
        });
        true
    }
}

/// An internal table that has no changefeed of its own, so its changes reach
/// the feed only while a database-wide one is armed: a SurrealDB upgrade arms
/// `DEFINE DATABASE ... CHANGEFEED` for its replay, which feeds every table.
/// Forwarding those would hand the ingest what it never takes, such as the
/// SSPs' own `_00_list_ref_user_*` writes coming back to every SSP. User tables
/// without a feed of their own are left to the ingest's `@nosync` guard: a
/// synced one (a relation) is welcome on the path it was missing from.
fn without_own_feed(table: &str) -> bool {
    table.starts_with("_00_") && !CHANGEFEED_META_TABLES.contains(&table)
}

/// Whether a cursor has fallen behind the feed's retention. SurrealDB answers
/// a `SINCE` older than the retained window with an EMPTY result, not an
/// error, so this arithmetic is the only gap detector there is. `margin`
/// absorbs clock skew between the database and the tailer.
pub fn cursor_gapped(cursor: u64, now_ms: u64, retention_ms: u64, margin_ms: u64) -> bool {
    if cursor == 0 || retention_ms == 0 {
        return false;
    }
    let age = now_ms.saturating_sub(stamp_ms(cursor));
    age > retention_ms.saturating_sub(margin_ms)
}

/// Where a tail starts when nothing persisted says otherwise: a second
/// before now, so a change that commits while the caller is still cloning
/// or bootstrapping is replayed rather than missed. Replays are idempotent
/// downstream (the replica skips a row whose `_00_rv` did not advance).
pub fn fresh_cursor(now_ms: u64) -> u64 {
    stamp_from_ms(now_ms.saturating_sub(1_000))
}

/// Tunables for one tail loop.
#[derive(Debug, Clone)]
pub struct TailerConfig {
    /// Wait after a doorbell wake before polling, so a bulk transaction that
    /// rings once per row costs one poll.
    pub debounce: Duration,
    /// Safety-net poll interval while the doorbell is connected.
    pub fallback: Duration,
    /// Poll interval while the doorbell is down.
    pub fallback_down: Duration,
    /// `LIMIT` per `SHOW CHANGES`. SurrealDB counts feed keys, one per
    /// (transaction, table), not transactions; see [`ParsedBatch::is_full`].
    pub poll_limit: usize,
    /// Deadline for one `SHOW CHANGES`.
    pub poll_timeout: Duration,
    /// The schema's `CHANGEFEED <retention>`.
    pub retention_ms: u64,
    /// Clock-skew allowance subtracted from the retention in the gap check.
    pub gap_margin_ms: u64,
    /// No successful poll for this long is reported as a stall.
    pub stall_after: Duration,
    /// How far below the cursor the look-back sweep re-reads, in ms of
    /// versionstamp time. A transaction that becomes visible later than this
    /// after its stamp is left to drift repair. 0 turns the sweep off.
    pub lookback_ms: u64,
    /// Least time between two look-back sweeps. A sweep only runs while the
    /// tail delivered something inside the window (nothing delivered, nothing
    /// jumped over), so an idle feed costs no reads.
    pub lookback_every: Duration,
}

impl Default for TailerConfig {
    fn default() -> Self {
        Self {
            debounce: Duration::from_millis(5),
            fallback: Duration::from_secs(2),
            fallback_down: Duration::from_millis(250),
            poll_limit: 500,
            poll_timeout: Duration::from_secs(5),
            retention_ms: 24 * 3_600_000,
            gap_margin_ms: 5 * 60_000,
            stall_after: Duration::from_secs(60),
            lookback_ms: 10_000,
            lookback_every: Duration::from_millis(2_500),
        }
    }
}

/// Lock-free counters every reader (health, metrics, dashboard) serves from.
#[derive(Debug, Default)]
pub struct TailerStats {
    pub enabled: AtomicBool,
    pub cursor: AtomicU64,
    pub polls: AtomicU64,
    pub last_poll_ms: AtomicU64,
    pub last_success_ms: AtomicU64,
    pub last_entries: AtomicU64,
    /// Duration of the last completed poll and the longest one since start:
    /// a `SHOW CHANGES` that takes seconds is the symptom to watch for.
    pub last_poll_duration_ms: AtomicU64,
    pub max_poll_duration_ms: AtomicU64,
    pub poll_timeouts: AtomicU64,
    pub records_total: AtomicU64,
    pub wakes: AtomicU64,
    pub gap: AtomicBool,
    pub gaps_total: AtomicU64,
    pub stalled: AtomicBool,
    pub doorbell_connected: AtomicBool,
    pub doorbell_reconnects: AtomicU64,
    /// Transactions the look-back sweep found below the cursor, their
    /// records, and how late the last one was (ms between its stamp and the
    /// sweep that found it).
    pub late_entries_total: AtomicU64,
    pub late_records_total: AtomicU64,
    pub last_late_ms: AtomicU64,
    pub lookback_polls: AtomicU64,
    /// Local time at which the last poll that drained the feed dry STARTED:
    /// every change committed before it has been delivered. See
    /// [`TailerStats::caught_up_ms`].
    caught_up_ms: AtomicU64,
    pub last_error: std::sync::Mutex<Option<String>>,
    /// Bumped by [`TailerStats::reset_cursor`]; a poll that started under an
    /// older generation must not raise the cursor past a reset.
    generation: AtomicU64,
    /// `(minute bucket, count)` for the rolling per-minute figure.
    window: std::sync::Mutex<(u64, u64, u64)>,
}

impl TailerStats {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn cursor(&self) -> u64 {
        self.cursor.load(Ordering::Relaxed)
    }

    pub fn set_cursor(&self, cursor: u64) {
        self.cursor.store(cursor, Ordering::Relaxed);
    }

    /// Advance the cursor only forward.
    pub fn raise_cursor(&self, cursor: u64) {
        self.cursor.fetch_max(cursor, Ordering::Relaxed);
    }

    /// Move the cursor (backwards included) and invalidate polls in flight,
    /// so a re-clone that restarts the tail from before its cut cannot be
    /// undone by a poll that was already computing a later cursor.
    pub fn reset_cursor(&self, cursor: u64) {
        self.generation.fetch_add(1, Ordering::Relaxed);
        self.cursor.store(cursor, Ordering::Relaxed);
    }

    /// Every change committed before this local time (unix ms) has been
    /// delivered to the sink. 0 until the first drained poll.
    pub fn caught_up_ms(&self) -> u64 {
        self.caught_up_ms.load(Ordering::Relaxed)
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Relaxed)
    }

    /// `raise_cursor`, unless the cursor was reset since `generation`.
    pub fn raise_cursor_in(&self, generation: u64, cursor: u64) -> bool {
        if self.generation() != generation {
            return false;
        }
        self.raise_cursor(cursor);
        true
    }

    fn note_records(&self, n: u64, now_ms: u64) {
        self.records_total.fetch_add(n, Ordering::Relaxed);
        if let Ok(mut w) = self.window.lock() {
            let minute = now_ms / 60_000;
            if w.0 != minute {
                *w = (minute, w.1, 0);
                w.1 = 0;
            }
            w.2 += n;
        }
    }

    fn records_last_minute(&self, now_ms: u64) -> u64 {
        self.window
            .lock()
            .map(|w| if w.0 == now_ms / 60_000 { w.2 } else { 0 })
            .unwrap_or(0)
    }

    pub fn set_error(&self, err: Option<String>) {
        if let Ok(mut e) = self.last_error.lock() {
            *e = err;
        }
    }

    /// How far behind the newest commit the tail can be at most: the age of
    /// the cursor, capped by the age of the last successful poll (an empty
    /// poll proves nothing newer than the cursor had committed at that
    /// moment, so an idle feed does not read as a growing lag). `None`
    /// until the first poll.
    pub fn lag_ms(&self, now_ms: u64) -> Option<u64> {
        let cursor = self.cursor();
        if cursor == 0 {
            return None;
        }
        let cursor_age = now_ms.saturating_sub(stamp_ms(cursor));
        let last_ok = self.last_success_ms.load(Ordering::Relaxed);
        if last_ok == 0 {
            return Some(cursor_age);
        }
        Some(cursor_age.min(now_ms.saturating_sub(last_ok)))
    }

    pub fn json(&self, now_ms: u64) -> Value {
        let cursor = self.cursor();
        serde_json::json!({
            "enabled": self.enabled.load(Ordering::Relaxed),
            "cursor": cursor,
            "cursor_ms": if cursor == 0 { Value::Null } else { Value::from(stamp_ms(cursor)) },
            "lag_ms": self.lag_ms(now_ms),
            "polls": self.polls.load(Ordering::Relaxed),
            "last_poll_ms": self.last_poll_ms.load(Ordering::Relaxed),
            "last_poll_duration_ms": self.last_poll_duration_ms.load(Ordering::Relaxed),
            "max_poll_duration_ms": self.max_poll_duration_ms.load(Ordering::Relaxed),
            "poll_timeouts": self.poll_timeouts.load(Ordering::Relaxed),
            "last_success_ms": self.last_success_ms.load(Ordering::Relaxed),
            "records_1m": self.records_last_minute(now_ms),
            "records_total": self.records_total.load(Ordering::Relaxed),
            "wakes": self.wakes.load(Ordering::Relaxed),
            "gap": self.gap.load(Ordering::Relaxed),
            "gaps_total": self.gaps_total.load(Ordering::Relaxed),
            "stalled": self.stalled.load(Ordering::Relaxed),
            "doorbell": if self.doorbell_connected.load(Ordering::Relaxed) { "connected" } else { "reconnecting" },
            "doorbell_reconnects": self.doorbell_reconnects.load(Ordering::Relaxed),
            "late_entries_total": self.late_entries_total.load(Ordering::Relaxed),
            "late_records_total": self.late_records_total.load(Ordering::Relaxed),
            "last_late_ms": self.last_late_ms.load(Ordering::Relaxed),
            "lookback_polls": self.lookback_polls.load(Ordering::Relaxed),
            "last_error": self.last_error.lock().ok().and_then(|e| e.clone()),
        })
    }
}

/// The database side of a tail.
#[async_trait]
pub trait ChangeSource: Send + Sync {
    /// Run `SHOW CHANGES FOR DATABASE SINCE <since> LIMIT <limit>` and return
    /// the statement's result value (an array of entries).
    async fn show_changes(&self, since: u64, limit: usize) -> anyhow::Result<Value>;
    /// These rows as the database has them now, each with its ledger version as
    /// `_00_rv`: one answer per id, in their order, `None` for a row that is
    /// gone. By place, not by the `id` in the answer, which may spell an
    /// escaped key another way than the caller did.
    async fn current_rows(&self, ids: &[String]) -> anyhow::Result<Vec<Option<Value>>>;
    /// A poll that never returned: the connection is presumed dead.
    fn note_stalled(&self);
}

/// Why a batch could not be delivered.
#[derive(Debug)]
pub enum SinkError {
    /// Keep the cursor where it is and try again later (a full backlog, a
    /// WAL write that failed).
    Retry(String),
}

/// The consumer side of a tail: the scheduler's ingest path or the SSP's.
#[async_trait]
pub trait ChangeSink: Send + Sync {
    /// Whether the sink can take records right now (a scheduler still cloning
    /// or restoring says no; the loop waits without moving the cursor).
    fn ready(&self) -> bool;
    /// The row as it was before a DELETE, when the sink keeps one. The feed
    /// carries only the id of a deleted row.
    async fn before_image(&self, table: &str, id: &str) -> Option<Value>;
    /// Deliver one record. On `Retry` the loop stops the batch and keeps the
    /// cursor at this record's transaction.
    async fn deliver(&self, record: ChangeRecord) -> Result<(), SinkError>;
    /// The cursor fell out of the retained window (or a poll answered with a
    /// cursor it cannot serve): rebuild from the source of truth. The loop
    /// resets the cursor to `fresh_cursor(now)` before calling this, so the
    /// rebuild and the tail overlap rather than leave a hole.
    async fn on_gap(&self) -> anyhow::Result<()>;
    /// Persist the cursor after a batch landed. Optional.
    async fn persist_cursor(&self, _cursor: u64) {}
}

/// Run the tail until the task is dropped. Wakes on `notify` (the doorbell,
/// or a host that just wrote something itself), on the fallback timer, and
/// drains until a poll comes back empty.
pub async fn run_tailer(
    source: Arc<dyn ChangeSource>,
    sink: Arc<dyn ChangeSink>,
    cfg: TailerConfig,
    stats: Arc<TailerStats>,
    notify: Arc<tokio::sync::Notify>,
) {
    stats.enabled.store(true, Ordering::Relaxed);
    if stats.cursor() == 0 {
        stats.set_cursor(fresh_cursor(now_ms()));
    }
    info!(
        cursor_ms = stamp_ms(stats.cursor()),
        retention_ms = cfg.retention_ms,
        fallback_ms = cfg.fallback.as_millis() as u64,
        "Changefeed tail started"
    );
    let mut stall_reported = false;
    // Versionstamps delivered inside the look-back window, and the cursor
    // generation they belong to.
    let mut seen = Seen::default();
    let mut read_back = ReadBack::default();
    let mut last_sweep = std::time::Instant::now();
    loop {
        let wait = if stats.doorbell_connected.load(Ordering::Relaxed) {
            cfg.fallback
        } else {
            cfg.fallback_down
        };
        tokio::select! {
            _ = notify.notified() => {
                stats.wakes.fetch_add(1, Ordering::Relaxed);
                // Coalesce a burst: a 200-row transaction rings 200 times
                // within a couple of milliseconds.
                tokio::time::sleep(cfg.debounce).await;
            }
            _ = tokio::time::sleep(wait) => {}
        }

        if !sink.ready() {
            continue;
        }

        let now = now_ms();
        if cursor_gapped(stats.cursor(), now, cfg.retention_ms, cfg.gap_margin_ms) {
            handle_gap(&*sink, &stats, "cursor older than the feed's retention").await;
            continue;
        }

        // Drain: keep polling while a poll comes back full.
        let mut limit = cfg.poll_limit.min(MAX_SHOW_CHANGES_LIMIT);
        loop {
            let generation = stats.generation();
            let since = stats.cursor();
            let started = std::time::Instant::now();
            let started_ms = now_ms();
            stats.polls.fetch_add(1, Ordering::Relaxed);
            let polled =
                tokio::time::timeout(cfg.poll_timeout, source.show_changes(since, limit)).await;
            let now = now_ms();
            stats.last_poll_ms.store(now, Ordering::Relaxed);
            let result = match polled {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => {
                    warn!(error = %e, "Changefeed poll failed");
                    stats.set_error(Some(e.to_string()));
                    break;
                }
                Err(_) => {
                    warn!(
                        timeout_secs = cfg.poll_timeout.as_secs(),
                        "Changefeed poll timed out; reconnecting"
                    );
                    stats.set_error(Some("poll timed out".into()));
                    stats.poll_timeouts.fetch_add(1, Ordering::Relaxed);
                    stats
                        .max_poll_duration_ms
                        .fetch_max(cfg.poll_timeout.as_millis() as u64, Ordering::Relaxed);
                    source.note_stalled();
                    break;
                }
            };
            let mut batch = parse_show_changes(&result);
            // A full result may end inside its last transaction, and the
            // cursor moves past every versionstamp it delivers: hold that
            // transaction back for the next poll to read whole. When it is the
            // only one, it alone filled the limit, so read it again with room.
            let full = batch.is_full(limit);
            if full && !batch.hold_back_last() {
                if limit < widest_limit(cfg.poll_limit) {
                    limit = limit.saturating_mul(2).min(widest_limit(cfg.poll_limit));
                    debug!(
                        limit,
                        "One transaction filled the poll; re-reading it with a larger limit"
                    );
                    continue;
                }
                warn!(
                    limit,
                    "One transaction spans more feed keys than the largest poll; delivering what was read, the rest of it is lost"
                );
            }
            stats
                .last_entries
                .store(batch.entries as u64, Ordering::Relaxed);
            let poll_ms = started.elapsed().as_millis() as u64;
            stats
                .last_poll_duration_ms
                .store(poll_ms, Ordering::Relaxed);
            stats
                .max_poll_duration_ms
                .fetch_max(poll_ms, Ordering::Relaxed);
            if poll_ms >= 1_000 {
                warn!(
                    poll_ms,
                    entries = batch.entries,
                    "Changefeed poll took over a second"
                );
            }
            if batch.entries > 0 {
                debug!(
                    entries = batch.entries,
                    records = batch.records.len(),
                    skipped = batch.skipped,
                    poll_ms,
                    "Changefeed poll returned changes"
                );
            }

            let next = batch.next_cursor(since);
            let stamps: Vec<u64> = batch.records.iter().map(|r| r.versionstamp).collect();
            if !read_back
                .settle(&*source, &mut batch.records, generation, &cfg, &stats, false)
                .await
            {
                break; // the cursor stays, the next poll reads all of it again
            }
            let mut delivered: u64 = 0;
            let mut retry = false;
            let mut last_vs = since;
            // The cursor advances per transaction: a `Retry` in the middle of a
            // transaction re-polls from that transaction, and the sink's
            // idempotency (rv-monotonic apply, repeat-tolerant SSP) absorbs the
            // records that already landed.
            for record in batch.records {
                if record.versionstamp > last_vs {
                    stats.raise_cursor_in(generation, last_vs + 1);
                    last_vs = record.versionstamp;
                }
                seen.insert(generation, record.versionstamp);
                let mut record = record;
                if record.op == ChangeOp::Delete && record.record.is_none() {
                    record.record = sink.before_image(&record.table, &record.id).await;
                }
                match sink.deliver(record).await {
                    Ok(()) => delivered += 1,
                    Err(SinkError::Retry(reason)) => {
                        debug!(reason, "Changefeed delivery deferred; cursor held");
                        stats.set_error(Some(reason));
                        retry = true;
                        break;
                    }
                }
            }
            // Dropped above, or delivered: either way not for the sweep.
            for stamp in stamps {
                if !retry || stamp < last_vs {
                    seen.insert(generation, stamp);
                }
            }
            if retry {
                // Everything before `last_vs` landed; keep `last_vs` itself.
                stats.raise_cursor_in(generation, last_vs);
                break;
            }
            if !stats.raise_cursor_in(generation, next) {
                debug!("Cursor was reset during the poll; discarding its advance");
                break;
            }
            stats.last_success_ms.store(now, Ordering::Relaxed);
            stats.set_error(None);
            if stall_reported {
                stall_reported = false;
                stats.stalled.store(false, Ordering::Relaxed);
                info!("Changefeed tail recovered");
            }
            if delivered > 0 {
                stats.note_records(delivered, now);
                sink.persist_cursor(stats.cursor()).await;
            }
            if !full {
                // Nothing left that was visible when this poll started.
                stats.caught_up_ms.fetch_max(started_ms, Ordering::Relaxed);
                break;
            }
            limit = cfg.poll_limit.min(MAX_SHOW_CHANGES_LIMIT);
        }

        if cfg.lookback_ms > 0 && last_sweep.elapsed() >= cfg.lookback_every {
            last_sweep = std::time::Instant::now();
            sweep_late(&*source, &*sink, &cfg, &stats, &mut seen, &mut read_back).await;
        }

        // Stall detection: no successful poll for a while, with the loop alive.
        let last_ok = stats.last_success_ms.load(Ordering::Relaxed);
        if last_ok > 0
            && now_ms().saturating_sub(last_ok) > cfg.stall_after.as_millis() as u64
            && !stall_reported
        {
            stall_reported = true;
            stats.stalled.store(true, Ordering::Relaxed);
            warn!(
                since_ms = now_ms().saturating_sub(last_ok),
                "Changefeed tail has not completed a poll in a while"
            );
        }
    }
}

/// Versionstamps the tail delivered recently, for the look-back sweep to skip.
/// Tied to a cursor generation: after a reset (a re-clone) nothing delivered
/// before it counts, and the sweep starts over from what comes next.
#[derive(Default)]
struct Seen {
    generation: u64,
    stamps: std::collections::BTreeSet<u64>,
}

impl Seen {
    fn insert(&mut self, generation: u64, versionstamp: u64) {
        if generation != self.generation {
            self.generation = generation;
            self.stamps.clear();
        }
        self.stamps.insert(versionstamp);
    }

    /// Forget everything below `floor`, and everything from an older generation.
    fn prune(&mut self, generation: u64, floor: u64) {
        if generation != self.generation {
            self.generation = generation;
            self.stamps.clear();
        }
        self.stamps = self.stamps.split_off(&floor);
    }
}

/// Deliver what became visible below the cursor after the tail passed it.
///
/// Re-reads `[now - lookback, cursor)` and hands the sink every transaction
/// in it the tail has not delivered: one that took longer to commit than a
/// later-stamped one the tail already read (see the module docs). Only runs
/// while something was delivered inside the window, since a transaction can
/// only have been jumped over by a later one the tail took. Delivery order
/// is safe: two transactions that wrote the same row cannot both commit, so
/// a late one never carries an older state of a row the tail already has (and
/// where the tail has read the row back meanwhile, [`ReadBack`] drops it).
async fn sweep_late(
    source: &dyn ChangeSource,
    sink: &dyn ChangeSink,
    cfg: &TailerConfig,
    stats: &TailerStats,
    seen: &mut Seen,
    read_back: &mut ReadBack,
) {
    let now = now_ms();
    let generation = stats.generation();
    let floor = stamp_from_ms(now.saturating_sub(cfg.lookback_ms));
    seen.prune(generation, floor);
    if seen.stamps.is_empty() || !sink.ready() {
        return;
    }
    // At and above the cursor is the drain's; it has not jumped over any of it.
    let ceiling = stats.cursor();
    let mut since = floor;
    let mut limit = cfg.poll_limit.min(MAX_SHOW_CHANGES_LIMIT);
    let (mut entries, mut records, mut latest_late) = (0u64, 0u64, 0u64);
    while since < ceiling {
        stats.lookback_polls.fetch_add(1, Ordering::Relaxed);
        let result =
            match tokio::time::timeout(cfg.poll_timeout, source.show_changes(since, limit)).await {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => {
                    debug!(error = %e, "Changefeed look-back poll failed; next sweep retries");
                    break;
                }
                Err(_) => {
                    warn!("Changefeed look-back poll timed out; reconnecting");
                    stats.poll_timeouts.fetch_add(1, Ordering::Relaxed);
                    source.note_stalled();
                    break;
                }
            };
        let mut batch = parse_show_changes(&result);
        let full = batch.is_full(limit);
        if full && !batch.hold_back_last() && limit < widest_limit(cfg.poll_limit) {
            limit = limit.saturating_mul(2).min(widest_limit(cfg.poll_limit));
            continue;
        }
        let next = batch.next_cursor(since);
        batch
            .records
            .retain(|r| r.versionstamp < ceiling && !seen.stamps.contains(&r.versionstamp));
        let stamps: Vec<u64> = batch.records.iter().map(|r| r.versionstamp).collect();
        // The window moves on: what is not delivered now may never be.
        read_back
            .settle(source, &mut batch.records, generation, cfg, stats, true)
            .await;
        let mut current: Option<u64> = None;
        let mut deferred = false;
        for record in batch.records {
            let vs = record.versionstamp;
            if stats.generation() != generation {
                return; // a reset: the rebuild behind it covers this window
            }
            if current != Some(vs) {
                // The previous late transaction landed whole.
                if let Some(done) = current.replace(vs) {
                    seen.insert(generation, done);
                }
                entries += 1;
                latest_late = latest_late.max(now.saturating_sub(stamp_ms(vs)));
            }
            let mut record = record;
            if record.op == ChangeOp::Delete && record.record.is_none() {
                record.record = sink.before_image(&record.table, &record.id).await;
            }
            match sink.deliver(record).await {
                Ok(()) => records += 1,
                Err(SinkError::Retry(reason)) => {
                    // Not marked seen: the next sweep delivers it again, whole.
                    debug!(reason, "Late changefeed delivery deferred");
                    deferred = true;
                    break;
                }
            }
        }
        if deferred {
            break;
        }
        for stamp in stamps {
            seen.insert(generation, stamp);
        }
        if !full || next <= since {
            break;
        }
        since = next;
        limit = cfg.poll_limit.min(MAX_SHOW_CHANGES_LIMIT);
    }
    if entries > 0 {
        stats
            .late_entries_total
            .fetch_add(entries, Ordering::Relaxed);
        stats
            .late_records_total
            .fetch_add(records, Ordering::Relaxed);
        stats.last_late_ms.store(latest_late, Ordering::Relaxed);
        stats.note_records(records, now);
        warn!(
            entries,
            records,
            late_ms = latest_late,
            "Changefeed transactions became visible after the tail had passed their versionstamp; delivered now"
        );
    }
}

async fn handle_gap(sink: &dyn ChangeSink, stats: &TailerStats, why: &str) {
    stats.gap.store(true, Ordering::Relaxed);
    stats.gaps_total.fetch_add(1, Ordering::Relaxed);
    warn!(
        cursor_ms = stamp_ms(stats.cursor()),
        why, "Changefeed gap: the tail cannot resume from its cursor; rebuilding from upstream"
    );
    // Reset BEFORE the rebuild so changes committed during it are replayed.
    stats.reset_cursor(fresh_cursor(now_ms()));
    match sink.on_gap().await {
        Ok(()) => {
            stats.gap.store(false, Ordering::Relaxed);
            stats.set_error(None);
            info!("Changefeed gap closed; tail resumed from a fresh cursor");
        }
        Err(e) => {
            warn!(error = %e, "Changefeed gap rebuild failed; will retry");
            stats.set_error(Some(format!("gap rebuild: {e}")));
            // Keep `gap` set so health shows it; the next wake tries again.
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }
}

/// How row changes reach the sync stack: `http` = the generated DB events
/// post to `/ingest` inside the user's transaction; `changefeed` = the host
/// tails SurrealDB's `CHANGEFEED` (this module).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum IngestTransport {
    Http,
    Changefeed,
}

impl IngestTransport {
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "http" => Some(Self::Http),
            "changefeed" | "cdc" => Some(Self::Changefeed),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Changefeed => "changefeed",
        }
    }

    /// `SPKY_INGEST_TRANSPORT`, defaulting to `http`.
    pub fn from_env() -> Self {
        match std::env::var("SPKY_INGEST_TRANSPORT") {
            Ok(v) => match Self::parse(&v) {
                Some(t) => t,
                None => {
                    warn!(value = %v, "SPKY_INGEST_TRANSPORT not recognised (http|changefeed); using http");
                    Self::Http
                }
            },
            Err(_) => Self::Http,
        }
    }
}

/// Tunables for the changefeed tail. Every one has an env override so a
/// deployment can be adjusted without a schema change; only `retention`
/// has to agree with the schema's `CHANGEFEED` clause.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct ChangefeedSettings {
    /// `LIVE SELECT` on `_00_version` over WebSocket as the wake-up signal.
    /// `false` = fallback timer only. Env `SPKY_CHANGEFEED_DOORBELL`.
    pub doorbell: bool,
    /// Wait after a wake before polling, to coalesce a burst.
    /// Env `SPKY_CHANGEFEED_DEBOUNCE_MS`.
    pub debounce_ms: u64,
    /// Safety-net poll interval while the doorbell is connected.
    /// Env `SPKY_CHANGEFEED_FALLBACK_MS`.
    pub fallback_ms: u64,
    /// Poll interval while the doorbell is down.
    /// Env `SPKY_CHANGEFEED_FALLBACK_DOWN_MS`.
    pub fallback_down_ms: u64,
    /// The schema's `CHANGEFEED` retention as a SurrealDB duration (`1d`).
    /// A cursor older than this minus the margin is a gap: the replica is
    /// re-cloned. Env `SPKY_CHANGEFEED_RETENTION`.
    pub retention: String,
    /// Clock-skew allowance for the gap check. Env
    /// `SPKY_CHANGEFEED_GAP_MARGIN_SECS`.
    pub gap_margin_secs: u64,
    /// Feed keys (one per transaction and table) per `SHOW CHANGES`. Env
    /// `SPKY_CHANGEFEED_POLL_LIMIT`.
    pub poll_limit: usize,
    /// Deadline for one `SHOW CHANGES`; past it the request is abandoned and
    /// the upstream handle replaced. Short on purpose: on SurrealDB 3.1.5 a
    /// `SHOW CHANGES` request has been seen to wedge the whole server (every
    /// session hangs, CPU idle) for exactly as long as the request lives, so
    /// the deadline is also the ceiling of that outage. A healthy poll is
    /// milliseconds; a 20k-row transaction entry is ~70 ms.
    /// Env `SPKY_CHANGEFEED_POLL_TIMEOUT_SECS`.
    pub poll_timeout_secs: u64,
    /// How far below the cursor the look-back sweep re-reads (see
    /// [`TailerConfig::lookback_ms`]); 0 turns it off.
    /// Env `SPKY_CHANGEFEED_LOOKBACK_MS`.
    pub lookback_ms: u64,
    /// Least time between two look-back sweeps.
    /// Env `SPKY_CHANGEFEED_LOOKBACK_EVERY_MS`.
    pub lookback_every_ms: u64,
}

impl Default for ChangefeedSettings {
    fn default() -> Self {
        Self {
            doorbell: true,
            debounce_ms: 5,
            fallback_ms: 2_000,
            fallback_down_ms: 250,
            retention: "1d".to_string(),
            gap_margin_secs: 300,
            poll_limit: 500,
            poll_timeout_secs: 5,
            lookback_ms: 10_000,
            lookback_every_ms: 2_500,
        }
    }
}

impl ChangefeedSettings {
    /// Defaults with every `SPKY_CHANGEFEED_*` override applied.
    pub fn from_env() -> Self {
        let mut s = Self::default();
        s.apply_env();
        s
    }

    pub fn apply_env(&mut self) {
        if let Some(b) = std::env::var("SPKY_CHANGEFEED_DOORBELL")
            .ok()
            .and_then(|v| parse_env_bool(&v))
        {
            self.doorbell = b;
        }
        if let Some(n) = env_u64("SPKY_CHANGEFEED_DEBOUNCE_MS") {
            self.debounce_ms = n;
        }
        if let Some(n) = env_u64("SPKY_CHANGEFEED_FALLBACK_MS").filter(|n| *n > 0) {
            self.fallback_ms = n;
        }
        if let Some(n) = env_u64("SPKY_CHANGEFEED_FALLBACK_DOWN_MS").filter(|n| *n > 0) {
            self.fallback_down_ms = n;
        }
        if let Ok(v) = std::env::var("SPKY_CHANGEFEED_RETENTION") {
            if parse_duration_ms(&v).is_some() {
                self.retention = v.trim().to_string();
            } else {
                warn!(value = %v, "SPKY_CHANGEFEED_RETENTION is not a SurrealDB duration (1d, 12h); keeping the default");
            }
        }
        if let Some(n) = env_u64("SPKY_CHANGEFEED_GAP_MARGIN_SECS") {
            self.gap_margin_secs = n;
        }
        if let Some(n) = env_u64("SPKY_CHANGEFEED_POLL_LIMIT").filter(|n| *n > 0) {
            self.poll_limit = n as usize;
        }
        if let Some(n) = env_u64("SPKY_CHANGEFEED_POLL_TIMEOUT_SECS").filter(|n| *n > 0) {
            self.poll_timeout_secs = n;
        }
        if let Some(n) = env_u64("SPKY_CHANGEFEED_LOOKBACK_MS") {
            self.lookback_ms = n;
        }
        if let Some(n) = env_u64("SPKY_CHANGEFEED_LOOKBACK_EVERY_MS").filter(|n| *n > 0) {
            self.lookback_every_ms = n;
        }
    }

    pub fn retention_ms(&self) -> u64 {
        parse_duration_ms(&self.retention).unwrap_or(24 * 3_600_000)
    }

    /// The tail loop's view of these settings.
    pub fn tailer_config(&self) -> TailerConfig {
        TailerConfig {
            debounce: Duration::from_millis(self.debounce_ms),
            fallback: Duration::from_millis(self.fallback_ms),
            fallback_down: Duration::from_millis(self.fallback_down_ms),
            poll_limit: self.poll_limit,
            poll_timeout: Duration::from_secs(self.poll_timeout_secs),
            retention_ms: self.retention_ms(),
            gap_margin_ms: self.gap_margin_secs * 1_000,
            stall_after: Duration::from_millis(
                self.fallback_ms.max(self.fallback_down_ms) * 10 + 30_000,
            ),
            lookback_ms: self.lookback_ms,
            lookback_every: Duration::from_millis(self.lookback_every_ms),
        }
    }
}

fn env_u64(key: &str) -> Option<u64> {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
}

fn parse_env_bool(v: &str) -> Option<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

/// `SHOW CHANGES` through a [`ReconnectingDb`]: the source both hosts use.
pub struct ReconnectingSource {
    pub db: Arc<ReconnectingDb>,
}

/// Rows by id with the version of their ledger row, which every write of the
/// transaction being delivered went through, so the keyed row is there.
const CURRENT_ROWS: &str = "RETURN $ids.map(|$i| (SELECT *, type::record('_00_version', [id]).version AS _00_rv FROM ONLY <record> $i));";

#[async_trait]
impl ChangeSource for ReconnectingSource {
    async fn show_changes(&self, since: u64, limit: usize) -> anyhow::Result<Value> {
        let handle = self.db.handle();
        // `since` is a u64 the tail owns, never user input; SurrealDB does not
        // accept a bound parameter in a SINCE clause.
        let sql = format!("SHOW CHANGES FOR DATABASE SINCE {since} LIMIT {limit};");
        let mut response = handle
            .query(sql)
            .await
            .inspect_err(|e| self.db.note_error(&e.to_string()))?;
        let value: surrealdb::types::Value = response.take(0)?;
        Ok(value.into_json_value())
    }

    async fn current_rows(&self, ids: &[String]) -> anyhow::Result<Vec<Option<Value>>> {
        let handle = self.db.handle();
        let mut response = handle
            .query(CURRENT_ROWS)
            .bind(("ids", ids.to_vec()))
            .await
            .inspect_err(|e| self.db.note_error(&e.to_string()))?;
        let value: surrealdb::types::Value = response.take(0)?;
        match value.into_json_value() {
            Value::Array(rows) if rows.len() == ids.len() => {
                Ok(rows.into_iter().map(|row| row.is_object().then_some(row)).collect())
            }
            _ => anyhow::bail!("the read back of {} rows did not answer one row each", ids.len()),
        }
    }

    fn note_stalled(&self) {
        self.db.force_reconnect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Shapes captured from surrealdb/surrealdb:v3.1.5 on 2026-09-14.
    fn fixture() -> Value {
        json!([
            {"changes":[{"define_table":{"changefeed":{"expiry":"1h","original":true},"name":"game"}}],"versionstamp":117271319528996864u64},
            {"changes":[{"update":{"id":"_00_version:v1","record_id":"game:a","version":1}},{"update":{"id":"game:a","x":1}}],"versionstamp":117271319530831872u64},
            {"changes":[{"update":{"id":"_00_version:v1","record_id":"game:a","version":2}},{"current":{"id":"game:a","x":2},"update":[{"op":"replace","path":"/x","value":1}]}],"versionstamp":117271319530897408u64},
            {"changes":[{"delete":{"id":"_00_version:v1"}},{"delete":{"id":"game:a"}}],"versionstamp":117271319530962944u64},
            {"changes":[{"update":{"id":"_00_query:abc","surql":"SELECT 1"}},{"delete":{"id":"_00_query:def"}}],"versionstamp":117271319530962945u64},
            {"changes":[{"update":{"id":"plain:m1","x":0}},{"update":{"id":"plain:m2","x":0}}],"versionstamp":117271319530962946u64}
        ])
    }

    /// Captured from surrealdb/surrealdb:v4.0.1 on 2026-12-22: an `UPDATE tpl:a
    /// MERGE { n_next: "3" }` whose event moves `n_next` to `n` in two steps.
    /// The client's own write comes last, the row ends as `n: "3"`.
    fn moved_by_an_event() -> Value {
        json!([{"changes":[
            {"update":{"id":"_00_version:[tpl:a]","record_id":"tpl:a","version":3}},
            {"update":{"id":"_00_version:[tpl:a]","record_id":"tpl:a","version":4}},
            {"update":{"id":"_00_version:[tpl:a]","record_id":"tpl:a","version":5}},
            {"current":{"id":"tpl:a","n_next":""},"update":[{"op":"add","path":"/n","value":"2"},{"op":"change","path":"/n_next","value":"@@ -0,0 +1,1 @@\n+3\n"}]},
            {"current":{"id":"tpl:a","n":"3","n_next":""},"update":[{"op":"remove","path":"/n"}]},
            {"current":{"id":"tpl:a","n":"2","n_next":"3"},"update":[{"op":"change","path":"/n_next","value":"@@ -1,1 +0,0 @@\n-3\n"}]},
            {"current":{"id":"tpl:b","n":"1"},"update":[]}
        ],"versionstamp":117831671943528448u64}])
    }

    #[test]
    fn a_row_written_several_times_in_a_transaction_is_one_record_to_read_back() {
        let batch = parse_show_changes(&moved_by_an_event());
        let got: Vec<_> = batch
            .records
            .iter()
            .map(|r| (r.id.as_str(), r.op, r.rv, r.reread))
            .collect();
        assert_eq!(
            got,
            vec![
                ("tpl:a", ChangeOp::Update, Some(5), true),
                ("tpl:b", ChangeOp::Update, None, false),
            ]
        );
        assert_eq!(batch.skipped, 5, "three version rows, two repeats");
    }

    #[test]
    fn a_row_created_and_written_again_stays_a_create_and_one_deleted_too_is_left_alone() {
        let batch = parse_show_changes(&json!([{"changes":[
            {"current":{"id":"a:1","x":2},"update":[]},
            {"update":{"id":"a:1","x":1}},
            {"delete":{"id":"b:1"}},
            {"update":{"id":"b:1","x":1}},
            {"current":{"id":"b:1","x":2},"update":[]}
        ],"versionstamp":7u64}]));
        let got: Vec<_> = batch.records.iter().map(|r| (r.id.as_str(), r.op, r.reread)).collect();
        assert_eq!(
            got,
            vec![
                ("a:1", ChangeOp::Create, true),
                ("b:1", ChangeOp::Delete, false),
                ("b:1", ChangeOp::Create, false),
                ("b:1", ChangeOp::Update, false),
            ]
        );
    }

    #[tokio::test]
    async fn a_row_to_read_back_is_delivered_as_the_database_has_it() {
        let read = |rows: Option<HashMap<String, Value>>| async move {
            let feed = KeyLimitedFeed::new(&[]);
            *feed.rows.lock().unwrap() = rows;
            let mut batch = parse_show_changes(&moved_by_an_event());
            let stats = TailerStats::new();
            let mut read_back = ReadBack::default();
            let settled = read_back
                .settle(&feed, &mut batch.records, 0, &TailerConfig::default(), &stats, false)
                .await;
            settled.then_some(batch.records)
        };
        let row = json!({"id":"tpl:a","n":"3","n_next":"","_00_rv":5});
        let got = read(Some(HashMap::from([("tpl:a".to_string(), row.clone())]))).await.unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!((got[0].record.as_ref(), got[0].rv, got[0].reread), (Some(&row), Some(5), false));
        assert_eq!(got[1].id, "tpl:b");

        // No keyed ledger row: the version the transaction carried.
        let bare = json!({"id":"tpl:a","n":"3","n_next":"","_00_rv":null});
        let got = read(Some(HashMap::from([("tpl:a".to_string(), bare)]))).await.unwrap();
        assert_eq!(got[0].record.as_ref().unwrap()["_00_rv"], json!(5));

        // Deleted since: the delete follows in the feed.
        let got = read(Some(HashMap::new())).await.unwrap();
        assert_eq!(got.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(), vec!["tpl:b"]);

        // The read fails: nothing is delivered.
        assert!(read(None).await.is_none());
    }

    /// A write as the feed has it: the row's ledger version, then the row.
    fn write(vs: u64, id: &str, x: &str, version: i64, times: usize) -> Value {
        let mut changes = vec![json!({"update": {"id": format!("_00_version:[{id}]"), "record_id": id, "version": version}})];
        changes.extend((0..times).map(|_| json!({"update": {"id": id, "x": x}})));
        json!({"versionstamp": vs, "changes": changes})
    }

    #[tokio::test]
    async fn a_row_read_back_never_goes_back_to_an_older_write() {
        let feed = KeyLimitedFeed::new(&[]);
        *feed.rows.lock().unwrap() =
            Some(HashMap::from([("a:1".to_string(), json!({"id":"a:1","x":"final","_00_rv":4}))]));
        let stats = TailerStats::new();
        let cfg = TailerConfig::default();
        let mut read_back = ReadBack::default();
        let base = now_ms();
        let mut settle = async |generation: u64, txns: Vec<Value>| -> Vec<(String, Option<i64>)> {
            let mut records = parse_show_changes(&Value::Array(txns)).records;
            assert!(read_back.settle(&feed, &mut records, generation, &cfg, &stats, false).await);
            records
                .iter()
                .map(|r| (r.record.as_ref().and_then(|v| v["x"].as_str()).unwrap_or("-").to_string(), r.rv))
                .collect()
        };
        let at = |ms: u64, n: u64| stamp_from_ms(base + ms) + n;
        // Written twice in one transaction (2), then by two more (3, 4) the
        // database had already when it was asked for the row.
        assert_eq!(
            settle(0, vec![write(at(0, 1), "a:1", "guess", 2, 2), write(at(0, 2), "a:1", "mid", 3, 1), write(at(0, 3), "b:1", "other", 3, 1)]).await,
            vec![("final".to_string(), Some(4)), ("other".to_string(), Some(3))]
        );
        // The rest of them comes with a later poll, and then a newer write.
        assert_eq!(settle(0, vec![write(at(1, 1), "a:1", "final", 4, 1)]).await, vec![]);
        assert_eq!(settle(0, vec![write(at(1, 2), "a:1", "new", 5, 1)]).await, vec![("new".to_string(), Some(5))]);
        assert_eq!(settle(0, vec![write(at(1, 3), "a:1", "newer", 4, 1)]).await, vec![("newer".to_string(), Some(4))]);

        // Deleted and made again: a new count.
        let gone = json!({"versionstamp": at(2, 2), "changes": [{"delete": {"id": "a:1"}}]});
        assert_eq!(
            settle(0, vec![write(at(2, 1), "a:1", "guess", 2, 2), gone, write(at(2, 3), "a:1", "again", 1, 1)]).await,
            vec![("final".to_string(), Some(4)), ("-".to_string(), None), ("again".to_string(), Some(1))]
        );

        // Not after the cursor was reset, nor for what was written long after.
        settle(0, vec![write(at(3, 1), "a:1", "guess", 2, 2)]).await;
        assert_eq!(settle(1, vec![write(at(3, 2), "a:1", "old", 3, 1)]).await, vec![("old".to_string(), Some(3))]);
        settle(1, vec![write(at(4, 1), "a:1", "guess", 2, 2)]).await;
        assert_eq!(settle(1, vec![write(at(120_000, 1), "a:1", "later", 3, 1)]).await, vec![("later".to_string(), Some(3))]);
    }

    /// Run the tail over one row written twice in a transaction and one other,
    /// while the read back answers as `set` says. What is delivered, and how
    /// often the tail polled.
    async fn tail_with_read_back(set: impl FnOnce(&KeyLimitedFeed), expected: usize) -> (Vec<(String, Value)>, Arc<TailerStats>) {
        let base = stamp_from_ms(now_ms());
        let feed = Arc::new(KeyLimitedFeed::new(&[(base + 1, vec!["a:1", "a:1"]), (base + 2, vec!["b:1"])]));
        *feed.rows.lock().unwrap() = Some(HashMap::from([("a:1".to_string(), json!({"id":"a:1","x":"final","_00_rv":2}))]));
        set(&feed);
        let sink = Arc::new(RecordingSink::default());
        let stats = TailerStats::new();
        stats.set_cursor(base);
        let task = tokio::spawn(run_tailer(
            Arc::clone(&feed) as Arc<dyn ChangeSource>,
            Arc::clone(&sink) as Arc<dyn ChangeSink>,
            TailerConfig {
                fallback: Duration::from_millis(5),
                fallback_down: Duration::from_millis(5),
                poll_timeout: Duration::from_millis(50),
                retention_ms: 0,
                ..TailerConfig::default()
            },
            Arc::clone(&stats),
            Arc::new(tokio::sync::Notify::new()),
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline && sink.ids.lock().unwrap().len() < expected {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        task.abort();
        let records = sink.records.lock().unwrap();
        (records.iter().map(|r| (r.id.clone(), r.record.as_ref().unwrap()["x"].clone())).collect(), stats)
    }

    #[tokio::test]
    async fn a_read_back_that_fails_is_tried_again_before_anything_is_delivered() {
        let (got, stats) = tail_with_read_back(|feed| *feed.failing_reads.lock().unwrap() = 2, 2).await;
        assert_eq!(got, vec![("a:1".to_string(), json!("final")), ("b:1".to_string(), Value::Null)]);
        assert!(stats.last_error.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn a_read_back_that_never_answers_does_not_hold_the_tail_up() {
        let (got, stats) = tail_with_read_back(|feed| *feed.hanging.lock().unwrap() = true, 2).await;
        // The guess, and what is behind it.
        assert_eq!(got, vec![("a:1".to_string(), Value::Null), ("b:1".to_string(), Value::Null)]);
        assert_eq!(stats.poll_timeouts.load(Ordering::Relaxed), u64::from(REREAD_ATTEMPTS) + 1);
    }

    #[tokio::test]
    async fn the_tail_and_the_look_back_read_repeated_rows_back() {
        let base = stamp_from_ms(now_ms());
        let feed = Arc::new(KeyLimitedFeed::new(&[]));
        *feed.rows.lock().unwrap() = Some(HashMap::from([
            ("a:1".to_string(), json!({"id":"a:1","x":"final","_00_rv":2})),
            ("a:2".to_string(), json!({"id":"a:2","x":"final","_00_rv":2})),
        ]));
        feed.commit(base + 2, &["a:1", "a:1"]);
        let sink = Arc::new(RecordingSink::default());
        let stats = TailerStats::new();
        stats.set_cursor(base);
        let task = tokio::spawn(run_tailer(
            Arc::clone(&feed) as Arc<dyn ChangeSource>,
            Arc::clone(&sink) as Arc<dyn ChangeSink>,
            TailerConfig {
                fallback: Duration::from_millis(5),
                fallback_down: Duration::from_millis(5),
                retention_ms: 0,
                lookback_every: Duration::from_millis(10),
                ..TailerConfig::default()
            },
            stats,
            Arc::new(tokio::sync::Notify::new()),
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut late = false;
        while tokio::time::Instant::now() < deadline && sink.ids.lock().unwrap().len() < 2 {
            if !late && !sink.ids.lock().unwrap().is_empty() {
                feed.commit(base + 1, &["a:2", "a:2"]);
                late = true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        task.abort();
        let records = sink.records.lock().unwrap();
        let got: Vec<_> = records
            .iter()
            .map(|r| (r.id.as_str(), r.record.as_ref().unwrap()["x"].as_str().unwrap(), r.rv))
            .collect();
        assert_eq!(got, vec![("a:1", "final", Some(2)), ("a:2", "final", Some(2))]);
    }

    #[test]
    fn versionstamp_encodes_commit_time() {
        // Captured on 2026-09-14 from a 3.1.5 container: the stamp's upper
        // bits are the commit's unix milliseconds.
        assert_eq!(stamp_ms(117271319528996864), 1789418327774);
        assert_eq!(stamp_from_ms(1789418327774) >> 16, 1789418327774);
        assert!(stamp_from_ms(1789418327774) <= 117271319528996864);
    }

    #[test]
    fn a_database_wide_feed_leaves_internal_tables_without_their_own_out() {
        // What SHOW CHANGES FOR DATABASE answers while an upgrade's
        // `DEFINE DATABASE ... CHANGEFEED 3d INCLUDE ORIGINAL` is armed: every
        // table, internal ones included.
        let result = json!([{
            "versionstamp": 7u64 << 16,
            "changes": [
                {"update": {"id": "thread:a", "title": "t"}},
                {"update": {"id": "_00_list_ref_user_alice:x", "in": "thread:a"}},
                {"delete": {"id": "_00_sync_evidence:slow_operations"}},
                {"update": {"id": "_00_heartbeat:probe", "at": 1}},
                {"current": {"id": "_00_user_feature:f", "variant": "on"}, "update": []},
                {"update": {"id": "commented_on:r", "in": "user:a", "out": "thread:a"}}
            ]
        }]);
        let batch = parse_show_changes(&result);
        let tables: Vec<&str> = batch.records.iter().map(|r| r.table.as_str()).collect();
        assert_eq!(tables, ["thread", "_00_heartbeat", "_00_user_feature", "commented_on"]);
        assert_eq!(batch.skipped, 2);
        assert_eq!(batch.records[2].op, ChangeOp::Update, "INCLUDE ORIGINAL keeps an update an update");
    }

    /// Keyed ledger rows (`_00_version:[game:a]`, see
    /// `ssp_protocol::version_ledger`) stamp `_00_rv` like the random-id ones,
    /// and a migration step (a legacy row deleted, its keyed row written, no
    /// record change) forwards nothing. Shapes captured from 3.3.5 and 4.0.1
    /// on 2026-11-16 (identical).
    #[test]
    fn keyed_ledger_rows_stamp_versions_and_a_migration_step_forwards_nothing() {
        let result = json!([
            {"changes":[{"update":{"id":"_00_version:[game:a]","record_id":"game:a","version":1}},{"update":{"id":"game:a","x":1}}],"versionstamp":117628150302965760u64},
            {"changes":[{"current":{"id":"_00_version:[game:a]","record_id":"game:a","version":2},"update":[{"op":"replace","path":"/version","value":1}]},{"current":{"id":"game:a","x":2},"update":[{"op":"replace","path":"/x","value":1}]}],"versionstamp":117628150303096832u64},
            {"changes":[{"delete":{"id":"_00_version:legacy1","original":{"id":"_00_version:legacy1","record_id":"game:b","version":4}}},{"update":{"id":"_00_version:[game:b]","record_id":"game:b","version":4}}],"versionstamp":117628150303096833u64},
            {"changes":[{"delete":{"id":"_00_version:[game:a]"}},{"delete":{"id":"game:a"}}],"versionstamp":117628150303096834u64}
        ]);
        let batch = parse_show_changes(&result);
        let got: Vec<(&str, ChangeOp, Option<i64>)> =
            batch.records.iter().map(|r| (r.id.as_str(), r.op, r.rv)).collect();
        assert_eq!(
            got,
            [
                ("game:a", ChangeOp::Create, Some(1)),
                ("game:a", ChangeOp::Update, Some(2)),
                ("game:a", ChangeOp::Delete, None),
            ]
        );
        assert_eq!(batch.records[1].record.as_ref().unwrap()["_00_rv"], 2);
    }

    #[test]
    fn parses_create_update_delete_with_version_join() {
        let batch = parse_show_changes(&fixture());
        assert_eq!(batch.entries, 6);
        let ops: Vec<(String, ChangeOp, Option<i64>)> = batch
            .records
            .iter()
            .map(|r| (r.id.clone(), r.op, r.rv))
            .collect();
        assert_eq!(
            ops,
            vec![
                ("game:a".into(), ChangeOp::Create, Some(1)),
                ("game:a".into(), ChangeOp::Update, Some(2)),
                ("game:a".into(), ChangeOp::Delete, None),
                ("_00_query:def".into(), ChangeOp::Delete, None),
                ("plain:m1".into(), ChangeOp::Create, None),
                ("plain:m2".into(), ChangeOp::Create, None),
            ]
        );
        // The update carries the row AFTER the change plus the stamped rv.
        let update = &batch.records[1];
        assert_eq!(update.record.as_ref().unwrap()["x"], 2);
        assert_eq!(update.record.as_ref().unwrap()["_00_rv"], 2);
        assert_eq!(update.table, "game");
        // DDL, version rows and _00_query updates are dropped.
        assert_eq!(batch.skipped, 5);
        assert_eq!(batch.max_versionstamp, Some(117271319530962946));
        assert_eq!(batch.next_cursor(0), 117271319530962947);
    }

    #[test]
    fn counts_one_key_per_transaction_and_table() {
        // define_table(game) | version+game | version+game | version+game
        // | _00_query | plain (two rows, one key).
        let batch = parse_show_changes(&fixture());
        assert_eq!(batch.keys, 9);
        assert!(batch.is_full(9));
        assert!(!batch.is_full(10));
    }

    #[test]
    fn holding_back_the_last_transaction_rereads_it() {
        let mut batch = parse_show_changes(&fixture());
        assert!(batch.hold_back_last());
        assert_eq!(batch.entries, 5);
        assert!(batch.records.iter().all(|r| !r.id.starts_with("plain:")));
        // SINCE is inclusive: the next poll starts AT the held-back entry.
        assert_eq!(batch.next_cursor(0), 117271319530962946);

        let mut single = parse_show_changes(&json!([
            {"changes":[{"update":{"id":"game:a"}}],"versionstamp":7u64}
        ]));
        assert!(!single.hold_back_last());
        assert_eq!(single.records.len(), 1);
        assert_eq!(single.next_cursor(0), 8);
    }

    /// A feed that cuts results the way SurrealDB 3.1 does: `LIMIT` counts
    /// (versionstamp, table) keys, so a transaction can be split across polls.
    struct KeyLimitedFeed {
        /// (versionstamp, table, change), in key order.
        keys: std::sync::Mutex<Vec<(u64, String, Vec<Value>)>>,
        /// What `current_rows` answers from; `None` = it fails.
        rows: std::sync::Mutex<Option<HashMap<String, Value>>>,
        /// How many `current_rows` still fail before one answers.
        failing_reads: std::sync::Mutex<u32>,
        /// `current_rows` never answers.
        hanging: std::sync::Mutex<bool>,
    }

    impl KeyLimitedFeed {
        fn new(txns: &[(u64, Vec<&str>)]) -> Self {
            let feed = Self {
                keys: Default::default(),
                rows: Default::default(),
                failing_reads: Default::default(),
                hanging: Default::default(),
            };
            for (vs, ids) in txns {
                feed.commit(*vs, ids);
            }
            feed
        }

        /// A transaction becoming visible, whatever its versionstamp.
        fn commit(&self, vs: u64, ids: &[&str]) {
            let mut by_table: std::collections::BTreeMap<String, Vec<Value>> = Default::default();
            for id in ids.iter() {
                let row = if id.starts_with("_00_version:") {
                    json!({"update": {"id": id, "record_id": "x:y", "version": 1}})
                } else {
                    json!({"update": {"id": id}})
                };
                by_table
                    .entry(table_of(id).unwrap().to_string())
                    .or_default()
                    .push(row);
            }
            let mut keys = self.keys.lock().unwrap();
            for (table, changes) in by_table {
                keys.push((vs, table, changes));
            }
            keys.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        }
    }

    #[async_trait]
    impl ChangeSource for KeyLimitedFeed {
        async fn show_changes(&self, since: u64, limit: usize) -> anyhow::Result<Value> {
            let mut entries: Vec<Value> = Vec::new();
            let keys = self.keys.lock().unwrap();
            for (vs, _, changes) in keys.iter().filter(|k| k.0 >= since).take(limit) {
                match entries.last_mut() {
                    Some(e) if e["versionstamp"] == json!(vs) => e["changes"]
                        .as_array_mut()
                        .unwrap()
                        .extend(changes.iter().cloned()),
                    _ => entries.push(json!({"versionstamp": vs, "changes": changes})),
                }
            }
            Ok(Value::Array(entries))
        }
        async fn current_rows(&self, ids: &[String]) -> anyhow::Result<Vec<Option<Value>>> {
            if *self.hanging.lock().unwrap() {
                std::future::pending::<()>().await;
            }
            {
                let mut failing = self.failing_reads.lock().unwrap();
                if *failing > 0 {
                    *failing -= 1;
                    anyhow::bail!("connection reset");
                }
            }
            let rows = self.rows.lock().unwrap();
            let Some(rows) = rows.as_ref() else {
                anyhow::bail!("connection reset")
            };
            Ok(ids.iter().map(|id| rows.get(id).cloned()).collect())
        }
        fn note_stalled(&self) {}
    }

    #[derive(Default)]
    struct RecordingSink {
        ids: std::sync::Mutex<Vec<String>>,
        records: std::sync::Mutex<Vec<ChangeRecord>>,
    }

    #[async_trait]
    impl ChangeSink for RecordingSink {
        fn ready(&self) -> bool {
            true
        }
        async fn before_image(&self, _table: &str, _id: &str) -> Option<Value> {
            None
        }
        async fn deliver(&self, record: ChangeRecord) -> Result<(), SinkError> {
            self.ids.lock().unwrap().push(record.id.clone());
            self.records.lock().unwrap().push(record);
            Ok(())
        }
        async fn on_gap(&self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    /// Run the tail over `feed` until it has delivered `expected` records.
    async fn tail_until(feed: KeyLimitedFeed, poll_limit: usize, expected: usize) -> Vec<String> {
        let sink = Arc::new(RecordingSink::default());
        let stats = TailerStats::new();
        stats.set_cursor(1);
        let cfg = TailerConfig {
            poll_limit,
            fallback: Duration::from_millis(5),
            fallback_down: Duration::from_millis(5),
            retention_ms: 0,
            ..TailerConfig::default()
        };
        let started_ms = now_ms();
        let task = tokio::spawn(run_tailer(
            Arc::new(feed),
            Arc::clone(&sink) as Arc<dyn ChangeSink>,
            cfg,
            Arc::clone(&stats),
            Arc::new(tokio::sync::Notify::new()),
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while sink.ids.lock().unwrap().len() < expected && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Give a runaway tail the chance to deliver something extra.
        tokio::time::sleep(Duration::from_millis(50)).await;
        task.abort();
        // Drained dry at least once since the tail started.
        assert!(stats.caught_up_ms() >= started_ms);
        let ids = sink.ids.lock().unwrap().clone();
        ids
    }

    /// whitepawn 2026-09-17: a full poll ended after a transaction's
    /// `_00_version` key, the cursor moved past it, and `puzzle:PZ_n58d2ng`
    /// never reached the scheduler.
    #[tokio::test]
    async fn a_transaction_cut_by_the_limit_is_delivered_whole() {
        let ids: Vec<[String; 2]> = (1..=7)
            .map(|n| [format!("_00_version:v{n}"), format!("game:g{n}")])
            .collect();
        let txns: Vec<(u64, Vec<&str>)> = ids
            .iter()
            .zip(11u64..)
            .map(|(pair, vs)| (vs, pair.iter().map(String::as_str).collect()))
            .collect();
        // Odd limit: every full poll ends between a version key and its row.
        let ids = tail_until(KeyLimitedFeed::new(&txns), 3, 7).await;
        let expected: Vec<String> = (1..=7).map(|n| format!("game:g{n}")).collect();
        assert_eq!(ids, expected);
    }

    /// whitepawn 2026-09-27: SurrealDB stamps a transaction before its storage
    /// commit, so a 200-game import became visible after a small write with a
    /// later stamp that the tail had already read. The cursor was past the
    /// import and its games reached the replica only through drift repair.
    #[tokio::test]
    async fn a_transaction_visible_after_a_later_one_is_delivered_once() {
        let base = stamp_from_ms(now_ms());
        let feed = Arc::new(KeyLimitedFeed::new(&[(base + 2, vec!["game:small"])]));
        let sink = Arc::new(RecordingSink::default());
        let stats = TailerStats::new();
        stats.set_cursor(base);
        let cfg = TailerConfig {
            fallback: Duration::from_millis(5),
            fallback_down: Duration::from_millis(5),
            retention_ms: 0,
            lookback_every: Duration::from_millis(10),
            ..TailerConfig::default()
        };
        let task = tokio::spawn(run_tailer(
            Arc::clone(&feed) as Arc<dyn ChangeSource>,
            Arc::clone(&sink) as Arc<dyn ChangeSink>,
            cfg,
            Arc::clone(&stats),
            Arc::new(tokio::sync::Notify::new()),
        ));
        let wait_for = |n: usize| {
            let sink = Arc::clone(&sink);
            async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                while sink.ids.lock().unwrap().len() < n && tokio::time::Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        };
        wait_for(1).await;
        assert!(
            stats.cursor() > base + 2,
            "the tail moved past the small write"
        );

        feed.commit(base + 1, &["_00_version:v1", "game:big1", "game:big2"]);
        wait_for(3).await;
        // Several more sweeps run over the same window: nothing twice.
        tokio::time::sleep(Duration::from_millis(100)).await;
        task.abort();
        assert_eq!(
            *sink.ids.lock().unwrap(),
            vec!["game:small", "game:big1", "game:big2"]
        );
        assert_eq!(stats.late_entries_total.load(Ordering::Relaxed), 1);
        assert_eq!(stats.late_records_total.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn no_poll_asks_surrealdb_for_more_than_it_returns() {
        assert_eq!(widest_limit(500), MAX_SHOW_CHANGES_LIMIT);
        assert_eq!(widest_limit(2), 128);
    }

    #[tokio::test]
    async fn a_transaction_wider_than_the_limit_is_read_with_a_larger_one() {
        let feed = KeyLimitedFeed::new(&[
            (11, vec!["_00_version:v1", "a:1", "b:1", "c:1", "d:1"]),
            (12, vec!["_00_version:v2", "e:1"]),
        ]);
        let ids = tail_until(feed, 2, 5).await;
        assert_eq!(ids, vec!["a:1", "b:1", "c:1", "d:1", "e:1"]);
    }

    #[test]
    fn empty_result_keeps_the_cursor() {
        let batch = parse_show_changes(&json!([]));
        assert_eq!(batch.entries, 0);
        assert_eq!(batch.next_cursor(42), 42);
        assert_eq!(parse_show_changes(&Value::Null).entries, 0);
    }

    #[test]
    fn gap_is_time_based_with_margin() {
        let retention = 24 * 3_600_000;
        let margin = 5 * 60_000;
        let now = 1_789_416_000_000u64;
        assert!(
            !cursor_gapped(0, now, retention, margin),
            "unset cursor is never a gap"
        );
        assert!(!cursor_gapped(
            stamp_from_ms(now - 3_600_000),
            now,
            retention,
            margin
        ));
        assert!(cursor_gapped(
            stamp_from_ms(now - retention + margin - 1),
            now,
            retention,
            margin
        ));
        assert!(cursor_gapped(
            stamp_from_ms(now - 2 * retention),
            now,
            retention,
            margin
        ));
        assert!(
            !cursor_gapped(stamp_from_ms(now), now, 0, margin),
            "no retention = no gap check"
        );
    }

    #[test]
    fn durations_match_surrealdb_rendering() {
        assert_eq!(parse_duration_ms("1d"), Some(86_400_000));
        assert_eq!(parse_duration_ms("12h"), Some(43_200_000));
        assert_eq!(parse_duration_ms("1d12h"), Some(129_600_000));
        assert_eq!(parse_duration_ms("90m"), Some(5_400_000));
        assert_eq!(parse_duration_ms("30s"), Some(30_000));
        assert_eq!(parse_duration_ms("1w"), Some(604_800_000));
        assert_eq!(parse_duration_ms("1x"), None);
        assert_eq!(parse_duration_ms("d"), None);
        assert_eq!(parse_duration_ms(""), None);
    }

    #[test]
    fn table_of_handles_escaped_ids() {
        assert_eq!(table_of("game:abc"), Some("game"));
        assert_eq!(table_of("game:⟨a:b⟩"), Some("game"));
        assert_eq!(table_of("nocolon"), None);
        assert_eq!(table_of(":x"), None);
    }

    #[test]
    fn stats_json_reports_lag_from_cursor() {
        let stats = TailerStats::new();
        let now = 1_789_416_000_000u64;
        assert_eq!(stats.lag_ms(now), None);
        stats.set_cursor(stamp_from_ms(now - 250));
        assert_eq!(stats.lag_ms(now), Some(250));
        stats.raise_cursor(stamp_from_ms(now - 1_000));
        assert_eq!(
            stats.lag_ms(now),
            Some(250),
            "raise never moves the cursor backwards"
        );
        let gen = stats.generation();
        stats.reset_cursor(stamp_from_ms(now - 5_000));
        assert!(
            !stats.raise_cursor_in(gen, stamp_from_ms(now)),
            "a stale generation cannot raise"
        );
        assert_eq!(stats.lag_ms(now), Some(5_000));
        assert!(stats.raise_cursor_in(stats.generation(), stamp_from_ms(now - 100)));
        assert_eq!(stats.lag_ms(now), Some(100));
        // An idle feed: the last poll (empty) was 20 ms ago, so at most 20 ms
        // of commits can be unseen, however old the cursor is.
        stats.last_success_ms.store(now - 20, Ordering::Relaxed);
        assert_eq!(stats.lag_ms(now), Some(20));
        assert_eq!(stats.json(now)["lag_ms"], 20);
        let j = stats.json(now);
        assert_eq!(j["doorbell"], "reconnecting");
        assert_eq!(j["lag_ms"], 20);
    }
}
