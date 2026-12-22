use crate::algebra::{RowKey, ZSet};
use crate::circuit::graph::Graph;
use crate::circuit::index::IndexChoice;
use crate::circuit::store::{Change, ChangeSet, Collection, IndexBuildStats, Operation, Record, Store};
use crate::circuit::view::{OutputFormat, View};
use crate::operator::{OperatorPlan, QueryPlan};
use crate::types::{make_key, raw_id, Sp00kyValue};
use std::collections::{BTreeMap, HashMap, HashSet};
// Portable monotonic clock: std::time on native, performance.now() on wasm32
// (std::time::Instant panics there).
use web_time::Instant;

/// Per-phase processing-time breakdown for a single [`Circuit::step_timed`],
/// surfaced to the binding layer / DevTools. Pure instrumentation — it never
/// affects the delta result.
#[derive(Debug, Clone, Copy, Default)]
pub struct StepTimings {
    /// Milliseconds spent applying changes to the store + building table deltas.
    pub store_apply_ms: f64,
    /// Milliseconds spent stepping the affected queries' operator DAGs.
    pub circuit_step_ms: f64,
}

/// Per-phase timing for one query registration (`add_query_with_auth_timed`).
#[derive(Debug, Clone, Copy, Default)]
pub struct RegTimings {
    /// Milliseconds spent building the operator DAG + view + dependency map.
    pub plan_ms: f64,
    /// Milliseconds spent running the initial snapshot evaluation.
    pub snapshot_ms: f64,
    /// Cold index construction, separate from plan construction and evaluation.
    pub index_build_ms: f64,
    pub indexes_built: usize,
    pub rows_indexed: usize,
}

/// Elapsed milliseconds since `start`.
fn ms_since(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

/// Operation type for a subquery record delta.
#[derive(Debug, Clone, PartialEq)]
pub enum SubqueryOp {
    Add,
    Update,
    Remove,
}

/// A single subquery record change to be reflected in `_00_list_ref`.
#[derive(Debug, Clone)]
pub struct SubqueryDeltaItem {
    /// The subquery record key (e.g., "comment:abc123").
    pub id: String,
    /// The parent data record key (e.g., "thread:xyz789").
    pub parent_key: String,
    /// The relationship alias (e.g., "comments").
    pub alias: String,
    /// The operation: add, update, or remove.
    pub op: SubqueryOp,
}

/// Output from a materialized view after a step.
#[derive(Debug, Clone)]
pub struct ViewDelta {
    pub query_id: String,
    /// Keys added to the view.
    pub additions: Vec<String>,
    /// Keys removed from the view.
    pub removals: Vec<String>,
    /// Keys whose content changed but remain in the view.
    pub updates: Vec<String>,
    /// Rows in the view after this delta. A count, deliberately: carrying every
    /// key per delta cost O(view) memory and publication budget for each
    /// ingest event (231 KB per event on a 5k-row view), and nothing read the
    /// keys — the SSP only ever wanted the number.
    pub row_count: usize,
    /// Hash of the current view state.
    pub result_hash: String,
    /// Subquery record changes (additions/updates/removals for child records).
    pub subquery_items: Vec<SubqueryDeltaItem>,
    /// Authenticated user that owns the originating registration, in
    /// record-id form (e.g. `"user:abc"`). Carried so the SSP server can
    /// route per-user `_00_list_ref_user_<id>` writes without an extra
    /// DB round-trip per delta. Empty when no `$auth.id` was present at
    /// registration time.
    pub auth_id: String,
    /// `true` when this delta is a FULL publish of the view's current
    /// membership (registration snapshot, `snapshot_delta`, subscriber
    /// attach) rather than an increment. The edge writer treats a full
    /// publish as authoritative: it replaces the row's existing edges and
    /// flips `_00_query.state` to `ready` in the same transaction.
    pub initial: bool,
}

/// The DBSP incremental computation circuit.
///
/// Maintains a set of base collections (tables) and registered queries.
/// When input changes arrive via `step()`, the circuit incrementally
/// updates all affected materialized views and returns their deltas.
/// A registration sharing another registration's operator graph.
///
/// Carries exactly the two things a `ViewDelta` needs to be re-pointed at a
/// different client: which `_00_query` row the edges hang off (`query_id`) and
/// which `_00_list_ref*` table they are written to (`auth_id`). Everything else
/// a delta holds is a property of the computation, which is shared by
/// definition, so nothing else needs to be per-subscriber.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Subscriber {
    pub query_id: String,
    pub auth_id: String,
}

pub struct Circuit {
    pub store: Store,
    /// One operator DAG per registered query.
    graphs: HashMap<String, Graph>,
    /// View output state per query.
    views: HashMap<String, View>,
    /// Routing: table_name → [query_id].
    dependency_map: HashMap<String, Vec<String>>,
    /// `merge_key` → the query id that OWNS the graph for that computation.
    ///
    /// Registrations whose `merge_key` matches an existing entry attach as
    /// subscribers instead of building a second identical DAG. See
    /// `crate::merge_key` for why the key is the plan plus the params it
    /// dereferences, and never the plan alone.
    merge_index: HashMap<String, String>,
    /// Owner query id → the OTHER query ids sharing its graph. The owner is not
    /// listed in its own vector; an absent or empty entry means "not shared",
    /// which is what keeps every path below a no-op while merging is disabled.
    subscribers: HashMap<String, Vec<Subscriber>>,
    /// Owners whose own `_00_query` row is gone but whose graph is still
    /// serving subscribers. They stop receiving deltas of their own; edges
    /// pointed at a deleted row would dangle.
    detached_owners: std::collections::HashSet<String>,
    /// Whether registrations computing the same thing may share one graph.
    ///
    /// Deliberately NOT part of the snapshot: it is configuration
    /// (`SPKY_SSP_MERGE_VIEWS`), not state, so a restore must not resurrect the
    /// setting a snapshot happened to be written under. The shell re-applies it
    /// after every circuit construction.
    merge_views: bool,
    /// Server-side row-version floor (`set_monotonic_row_versions`). When on,
    /// a Create/Update of a row already in the store whose body carries no
    /// `_00_rv`, or one not above the stored version, is stamped
    /// `max(stored, floor) + 1` before it lands — see `floor_row_version`.
    /// Configuration like `merge_views`: not snapshotted, re-applied by the
    /// shell after every construction. Off in the browser circuit, whose rows
    /// take their versions from the durable store and must round-trip as-is.
    monotonic_row_versions: bool,
    /// Highest `_00_rv` this circuit has seen or issued while the floor was
    /// on. `0` means not seeded yet; the first synthesis seeds it from
    /// `max_row_versions`, so rows restored from a snapshot count.
    rv_floor: i64,
    /// Versions the floor had to make up. Non-zero means the DB-side stamp
    /// (`_00_version`) is not keeping up; the shell surfaces it as telemetry.
    synthesized_row_versions: u64,
    /// Of those, the ones whose incoming body carried NO `_00_rv` at all
    /// (as opposed to one that simply did not advance). Only the first kind
    /// implicates the DB-side stamp — and therefore the `_00_version` index —
    /// so the two are counted apart rather than pooled into one number that
    /// can only be reported as a guess.
    synthesized_row_versions_missing: u64,
    /// The versions the floor made up since the shell last asked, by record
    /// (`take_made_up_row_versions`).
    made_up_row_versions: Vec<(String, i64)>,
    /// Per-table raw `PERMISSIONS FOR select WHERE <expr>` text, loaded from
    /// SurrealDB at boot. The registration pipeline routes each scan's
    /// permission through the same converter that handles user queries and
    /// AND-folds the result into the scan's filter.
    permissions: HashMap<String, String>,
    /// Per-table record-link field map: `table -> (field -> target_table)`,
    /// loaded from `INFO FOR TABLE` at boot (`DEFINE FIELD ... TYPE record<X>`).
    /// Lets the converter lower a link-traversal permission
    /// (`assigned_to.owner.id = $auth.id`) into a `SemiJoin` — the target table
    /// isn't derivable from the field name. See `converter::LinkMap`.
    link_targets: HashMap<String, HashMap<String, String>>,
    /// Per-table fields whose value this circuit deliberately does NOT hold:
    /// `table -> {field}`, from the `sp00ky:opaque` marker on `DEFINE FIELD`
    /// (`-- @nosync` / `-- @crdt` / `-- @opaque`). Loaded at boot from the same
    /// `INFO FOR TABLE` pass that fills `link_targets`.
    ///
    /// Used to REJECT a registration that tries to filter, order, or join on one
    /// of these fields. Without the check the query registers happily and then
    /// matches nothing, because `resolve_field` returns `None` for the absent key
    /// and the comparison silently evaluates false.
    opaque_fields: HashMap<String, std::collections::BTreeSet<String>>,
    /// Per-table root column names from `INFO FOR TABLE` (query allowlist).
    columns: HashMap<String, std::collections::BTreeSet<String>>,
    /// Whether base collections keep only the fields registered plans
    /// evaluate (see `Collection::retained`). Off on the server, where the
    /// whole body is the product; on for a browser circuit, which renders from
    /// its own durable store and only needs what predicates, join keys and
    /// sort keys read. Configuration, not state: not part of the snapshot.
    projection: bool,
    /// Fields the most recent registration evaluates that rows ALREADY in the
    /// store were projected without. The caller widens those rows (an
    /// `Operation::Merge` per row with just these fields) or the new view
    /// silently matches nothing on them. Drained by
    /// [`Self::take_missing_fields`].
    missing_fields: BTreeMap<String, std::collections::BTreeSet<String>>,
    /// Per-table secondary index definitions (`TableMeta::indexes`), what
    /// `build_graph` plans index-backed sources from.
    index_defs: HashMap<String, Vec<crate::circuit::index::IndexDef>>,
    /// How long a built index outlives its last reader; see
    /// [`Collection::release_indexes`].
    index_idle_release: std::time::Duration,
    /// Indexes kept past their idle grace because demand says they are
    /// wanted now (see [`Self::set_warm_indexes`]). Not part of a snapshot.
    warm_indexes: std::collections::BTreeSet<(String, String)>,
}

/// How long a built index outlives its last reader before
/// [`Circuit::release_unused_indexes`] frees it.
pub const INDEX_IDLE_RELEASE: std::time::Duration = std::time::Duration::from_secs(3600);

/// Made-up versions kept for the shell to fetch. Past it they are only
/// counted: a row left out gets its ledger raised at its next made-up one.
const MAX_MADE_UP_ROW_VERSIONS: usize = 4096;

/// The idle grace every new or restored circuit starts with:
/// [`INDEX_IDLE_RELEASE`], unless `SPKY_SSP_INDEX_IDLE_RELEASE_SECS` names
/// another number of seconds (read once per process; unset, unparsable or a
/// host without an environment, such as wasm, keeps the default).
///
/// A released index is rebuilt by the next registration that plans over it,
/// under the circuit's write lock, so every other registration and ingest
/// waits for the build: WhitePawn's 750k-row `game_broadcast` took 3.6-6.8 s
/// each time a view came back to it after more than an hour (prod,
/// 2026-11-17). A longer grace trades that for the index's memory
/// (~80 B per row plus its key) while nothing reads it.
pub fn index_idle_release_default() -> std::time::Duration {
    static GRACE: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
    *GRACE.get_or_init(|| {
        parse_index_idle_release(std::env::var("SPKY_SSP_INDEX_IDLE_RELEASE_SECS").ok().as_deref())
    })
}

fn parse_index_idle_release(raw: Option<&str>) -> std::time::Duration {
    raw.and_then(|v| v.trim().parse::<u64>().ok())
        .map(std::time::Duration::from_secs)
        .unwrap_or(INDEX_IDLE_RELEASE)
}

/// One index a circuit holds, as [`Circuit::held_indexes`] reports it and an
/// SSP records it for the process that replaces it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeldIndex {
    pub table: String,
    pub name: String,
    /// The definition's fields, in index order: a rebuild elsewhere skips an
    /// index the schema has since redefined under the same name.
    pub fields: Vec<String>,
    /// Milliseconds since a view last read it; 0 while one does.
    #[serde(default)]
    pub idle_ms: u64,
    /// Entries it held.
    #[serde(default)]
    pub rows: usize,
    /// Approximate heap bytes (an upper bound, see `OrderedIndex::bytes`).
    #[serde(default)]
    pub bytes: usize,
    /// Kept past its idle grace because demand wants it now
    /// ([`Circuit::set_warm_indexes`]).
    #[serde(default)]
    pub pinned: bool,
}

/// What [`Circuit::prebuild_held_index`] did with one index.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PrebuildOutcome {
    Built(IndexBuildStats),
    /// It was built already, by a re-registered view or an earlier pass.
    AlreadyBuilt,
    /// The mirrored schema has no such index (or no such table) any more.
    NotDefined,
    /// The schema defines an index of that name over other fields now.
    Redefined,
    /// A step of [`Circuit::prebuild_held_index_step`] that left the index
    /// part built: the work it did.
    InProgress(IndexBuildStats),
}

/// One table's schema as the circuit uses it, read from upstream DDL: the
/// select permission from `DEFINE TABLE`, the rest from `INFO FOR TABLE`.
/// Applied with [`Circuit::set_table_meta`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableMeta {
    /// Raw `PERMISSIONS FOR select WHERE` text (`"true"` / `"false"` for
    /// FULL / NONE), see `permissions`.
    pub permission: String,
    /// Record-link fields: `field -> target table`, see `link_targets`.
    pub link_targets: BTreeMap<String, String>,
    /// Fields this circuit never holds, see `opaque_fields`.
    pub opaque: std::collections::BTreeSet<String>,
    /// Root column names, see `columns`.
    pub columns: std::collections::BTreeSet<String>,
    /// Secondary indexes, mirrored from upstream's `DEFINE INDEX`; see
    /// [`crate::circuit::index`].
    pub indexes: Vec<crate::circuit::index::IndexDef>,
}

/// What [`Circuit::reconcile`] found when a table's rows were compared against
/// the caller's authoritative `(id, _00_rv)` list.
#[derive(Debug, Default)]
pub struct Reconciled {
    /// Ids (as the caller spelled them) whose row is absent from the store or
    /// stored at a lower `_00_rv`; the caller ingests their bodies.
    pub fetch: Vec<String>,
    /// Rows the store held that the caller's list did not: already stepped
    /// out as deletes.
    pub deleted: usize,
    /// View deltas produced by those deletes.
    pub deltas: Vec<ViewDelta>,
}

/// Compute the full set of subquery records visible through the current view.
///
/// Returns: child_key → (parent_key, alias)
/// This operates as a side-channel alongside the main Z-set pipeline.
fn compute_current_subquery_set(
    store: &Store,
    view: &View,
) -> HashMap<RowKey, (RowKey, String)> {
    let mut result = HashMap::new();

    let subquery_infos = view.plan.root.subquery_projection_info();

    // Pass 1: Root-level subqueries (parent_table = None) — parent is in view.cache
    for (alias, subquery_table, parent_key_opt, parent_table) in &subquery_infos {
        if parent_table.is_some() {
            continue;
        }
        let parent_key = match parent_key_opt {
            Some(pk) => pk,
            None => continue,
        };

        let collection = match store.get_collection(subquery_table) {
            Some(c) => c,
            None => continue,
        };

        // Reverse one-to-one: predicate is `child.id = $parent.<fk>`, so the
        // parent stores the child's id. Iterate parents in the view and follow
        // the FK to the child — the forward iteration below would never match
        // because user.id ("user:xxx") isn't a key in a parent (e.g. thread) cache.
        if parent_key.child_field == "id" {
            for parent_full_key in view.cache.keys() {
                let parent_row = store.get_row_by_key(parent_full_key);
                let child_full_key = match parent_row.get(&parent_key.parent_field).as_str() {
                    Some(v) => v,
                    None => continue,
                };
                let child_raw = raw_id(child_full_key);
                if collection.rows.contains_key(child_raw) {
                    let child_key = make_key(subquery_table, child_raw);
                    result.insert(child_key, (parent_full_key.clone(), alias.clone()));
                }
            }
            continue;
        }

        for (child_raw_id, row_data) in collection.rows.iter() {
            let fk_value = match row_data.get(&parent_key.child_field).as_str() {
                Some(v) => v,
                None => continue,
            };

            if view.cache.contains_key(fk_value) {
                let child_key = make_key(subquery_table, child_raw_id);
                result.insert(child_key, (fk_value.into(), alias.clone()));
            }
        }
    }

    // Pass 2: Nested subqueries (parent_table = Some) — parent is a subquery item
    for (alias, subquery_table, parent_key_opt, parent_table_opt) in &subquery_infos {
        let pt = match parent_table_opt {
            Some(pt) => pt,
            None => continue,
        };
        let parent_key = match parent_key_opt {
            Some(pk) => pk,
            None => continue,
        };

        let collection = match store.get_collection(subquery_table) {
            Some(c) => c,
            None => continue,
        };
        let parent_coll = match store.get_collection(pt) {
            Some(c) => c,
            None => continue,
        };

        // Build index: parent's parent_field value → parent full key
        // Only for parent rows already in the result set (level-1 items)
        let mut parent_field_index: HashMap<String, RowKey> = HashMap::new();
        for (parent_raw_id, parent_row_data) in parent_coll.rows.iter() {
            let parent_full_key = make_key(pt, parent_raw_id);
            if result.contains_key(&parent_full_key) {
                if let Some(val) = parent_row_data.get(&parent_key.parent_field).as_str() {
                    parent_field_index.insert(val.to_string(), parent_full_key);
                }
            }
        }

        // For each child row, check if child.child_field matches a parent's field value
        for (child_raw_id, row_data) in collection.rows.iter() {
            let child_value = match row_data.get(&parent_key.child_field).as_str() {
                Some(v) => v,
                None => continue,
            };
            if let Some(parent_full_key) = parent_field_index.get(child_value) {
                let child_key = make_key(subquery_table, child_raw_id);
                result.insert(child_key, (parent_full_key.clone(), alias.clone()));
            }
        }
    }

    result
}

/// Recognize direct correlated children whose affected parents can be bounded.
/// Nested projections and joins retain conservative invalidation.
fn has_precise_subqueries(plan: &OperatorPlan) -> bool {
    use crate::operator::plan::Projection;
    fn child(plan: &OperatorPlan, key: &crate::operator::plan::SubqueryParentKey) -> Option<bool> {
        use crate::operator::predicate::Predicate;
        fn correlated(p: &Predicate, key: &crate::operator::plan::SubqueryParentKey) -> bool {
            match p {
                Predicate::Eq { field, value } => {
                    field.segments() == [key.child_field.as_str()]
                        && value.get("$param").and_then(|v| v.as_str())
                            == Some(format!("parent.{}", key.parent_field).as_str())
                }
                Predicate::And { predicates } => predicates.iter().any(|p| correlated(p, key)),
                _ => false,
            }
        }
        match plan {
            OperatorPlan::Scan { .. } => Some(false),
            OperatorPlan::Filter { input, predicate } => Some(child(input, key)? || correlated(predicate, key)),
            // A global limit below the correlation can evict another parent's
            // child. Only a limit applied after correlation is parent-local.
            OperatorPlan::Limit { input, .. } => child(input, key).filter(|correlated| *correlated),
            OperatorPlan::Distinct { input } => child(input, key),
            OperatorPlan::Project { input, projections }
                if projections.iter().all(|p| !matches!(p, Projection::Subquery { .. })) => child(input, key),
            _ => None,
        }
    }
    match plan {
        OperatorPlan::Scan { .. } => true,
        OperatorPlan::Filter { input, .. } | OperatorPlan::Limit { input, .. }
        | OperatorPlan::Distinct { input } => has_precise_subqueries(input),
        OperatorPlan::Project { input, projections } => {
            has_precise_subqueries(input) && projections.iter().all(|p| match p {
                Projection::Subquery { plan, parent_key: Some(key), .. } => {
                    (key.child_field == "id" || key.parent_field == "id") && child(plan, key) == Some(true)
                }
                Projection::Subquery { .. } => false,
                _ => true,
            })
        }
        _ => false,
    }
}

/// Diff memberships, including moves, and only publish retained children that changed.
/// `None` preserves conservative updates for unsupported dependency shapes.
fn diff_subquery_sets(
    old: &HashMap<RowKey, (RowKey, String)>,
    new: &HashMap<RowKey, (RowKey, String)>,
    changed: Option<&HashSet<RowKey>>,
) -> Vec<SubqueryDeltaItem> {
    let mut items = Vec::new();
    // Remove old ownership before adding new ownership for a reparented child.
    for (key, (parent_key, alias)) in old {
        if new.get(key) != old.get(key) {
            items.push(SubqueryDeltaItem {
                id: key.to_string(), parent_key: parent_key.to_string(),
                alias: alias.clone(), op: SubqueryOp::Remove,
            });
        }
    }
    for (key, (parent_key, alias)) in new {
        let same_membership = old.get(key) == new.get(key);
        if !same_membership || changed.map_or(true, |keys| keys.contains(key)) {
            items.push(SubqueryDeltaItem {
                id: key.to_string(), parent_key: parent_key.to_string(), alias: alias.clone(),
                op: if same_membership { SubqueryOp::Update } else { SubqueryOp::Add },
            });
        }
    }
    items
}

impl Circuit {
    /// Create an empty circuit.
    pub fn new() -> Self {
        Self {
            store: Store::new(),
            graphs: HashMap::new(),
            views: HashMap::new(),
            dependency_map: HashMap::new(),
            merge_index: HashMap::new(),
            subscribers: HashMap::new(),
            detached_owners: std::collections::HashSet::new(),
            merge_views: false,
            monotonic_row_versions: false,
            rv_floor: 0,
            synthesized_row_versions: 0,
            synthesized_row_versions_missing: 0,
            made_up_row_versions: Vec::new(),
            permissions: HashMap::new(),
            link_targets: HashMap::new(),
            opaque_fields: HashMap::new(),
            columns: HashMap::new(),
            projection: false,
            missing_fields: BTreeMap::new(),
            index_defs: HashMap::new(),
            index_idle_release: index_idle_release_default(),
            warm_indexes: Default::default(),
        }
    }

    /// Read-only access to the per-table permission text (for query rewriting).
    pub fn permissions(&self) -> &HashMap<String, String> {
        &self.permissions
    }

    /// Register a table's raw `PERMISSIONS FOR select WHERE <expr>` text.
    /// Called once per table at boot time after `INFO FOR DB` is parsed.
    pub fn set_permission(&mut self, table: impl Into<String>, where_text: impl Into<String>) {
        self.permissions.insert(table.into(), where_text.into());
    }

    /// Read-only access to the per-table record-link field map (for lowering
    /// link-traversal permission predicates to semi-joins).
    pub fn link_targets(&self) -> &HashMap<String, HashMap<String, String>> {
        &self.link_targets
    }

    /// Register that `table.field` is a record link to `target` table. Called
    /// once per record-typed field at boot time after `INFO FOR TABLE` is parsed.
    pub fn set_link_target(
        &mut self,
        table: impl Into<String>,
        field: impl Into<String>,
        target: impl Into<String>,
    ) {
        self.link_targets
            .entry(table.into())
            .or_default()
            .insert(field.into(), target.into());
    }

    /// Read-only access to the per-table opaque-field map (for rejecting a
    /// registration that would evaluate a field this circuit does not hold).
    pub fn opaque_fields(&self) -> &HashMap<String, std::collections::BTreeSet<String>> {
        &self.opaque_fields
    }

    /// Register the set of opaque fields on `table`, from the `sp00ky:opaque`
    /// markers in its `INFO FOR TABLE` output. Replaces any previous set so a
    /// rediscover after a schema change cannot leave a stale entry behind.
    pub fn set_opaque_fields(
        &mut self,
        table: impl Into<String>,
        fields: std::collections::BTreeSet<String>,
    ) {
        self.opaque_fields.insert(table.into(), fields);
    }

    /// Read-only access to the per-table root column set (for admitting a
    /// caller-supplied WHERE under the query allowlist).
    pub fn columns(&self) -> &HashMap<String, std::collections::BTreeSet<String>> {
        &self.columns
    }

    /// Register the root column names of `table` from `INFO FOR TABLE`.
    /// Replaces any previous set.
    pub fn set_columns(
        &mut self,
        table: impl Into<String>,
        columns: std::collections::BTreeSet<String>,
    ) {
        self.columns.insert(table.into(), columns);
    }

    /// Replace everything this circuit knows about `table`'s schema at once.
    /// Unlike [`Self::set_link_target`], which adds one field at a time, a
    /// link field the new schema no longer has is gone afterwards, so a
    /// schema read at runtime leaves nothing stale behind.
    pub fn set_table_meta(&mut self, table: &str, meta: TableMeta) {
        self.set_table_meta_timed(table, meta);
    }

    /// Apply schema metadata, reporting indexes built for existing views before
    /// their replacement graphs are installed. Unused DDL indexes stay cold.
    pub fn set_table_meta_timed(&mut self, table: &str, meta: TableMeta) -> IndexBuildStats {
        self.permissions.insert(table.to_string(), meta.permission);
        if meta.link_targets.is_empty() {
            self.link_targets.remove(table);
        } else {
            self.link_targets
                .insert(table.to_string(), meta.link_targets.into_iter().collect());
        }
        if meta.opaque.is_empty() {
            self.opaque_fields.remove(table);
        } else {
            self.opaque_fields.insert(table.to_string(), meta.opaque);
        }
        self.columns.insert(table.to_string(), meta.columns);
        let old_indexes = self.index_defs.get(table).cloned().unwrap_or_default();
        let indexes_changed = old_indexes != meta.indexes;
        if meta.indexes.is_empty() {
            self.index_defs.remove(table);
        } else {
            self.index_defs.insert(table.to_string(), meta.indexes);
        }
        if indexes_changed {
            return self.replan_table(table, &old_indexes);
        }
        IndexBuildStats::default()
    }

    /// What [`Self::set_table_meta`] last stored for `table`, or `None` for a
    /// table without a registered permission (one the circuit does not sync).
    pub fn table_meta(&self, table: &str) -> Option<TableMeta> {
        Some(TableMeta {
            permission: self.permissions.get(table)?.clone(),
            link_targets: self
                .link_targets
                .get(table)
                .map(|m| m.iter().map(|(f, t)| (f.clone(), t.clone())).collect())
                .unwrap_or_default(),
            opaque: self.opaque_fields.get(table).cloned().unwrap_or_default(),
            columns: self.columns.get(table).cloned().unwrap_or_default(),
            indexes: self.index_defs.get(table).cloned().unwrap_or_default(),
        })
    }

    /// Build a view's operator DAG, with index-backed sources wherever an
    /// index mirrored from upstream answers the shape (see [`IndexChoice`]):
    /// the same result as the plan as written, from far less work on a large
    /// table.
    pub(crate) fn build_graph(&self, root: &OperatorPlan, params: Option<&Sp00kyValue>) -> Graph {
        Graph::from_plan_with(root, &IndexChoice { defs: &self.index_defs, params, unbound_params: false })
    }

    /// Find the mirrored indexes an allowlisted query may use, without a
    /// caller or a registered view. Give permission lowering an auth shape
    /// and leave every predicate operand unbound during index discovery.
    pub fn indexes_for_query_shape(&self, mut root: OperatorPlan) -> anyhow::Result<Vec<HeldIndex>> {
        let auth_shape = serde_json::json!({ "auth": { "id": "user:__prewarm__" } });
        crate::permission_inject::inject_permissions_with_links(
            &mut root,
            &self.permissions,
            Some(&auth_shape),
            &self.link_targets,
        )?;
        crate::service::view::reject_opaque_field_evaluation(&root, &self.opaque_fields)?;
        let graph = Graph::from_plan_with(&root, &IndexChoice {
            defs: &self.index_defs,
            params: None,
            unbound_params: true,
        });
        Ok(graph.index_uses().into_iter()
            .filter_map(|(table, name)| self.estimate_index_build(&table, &name))
            .collect())
    }

    /// A budget estimate for an index whose size has never been recorded.
    pub fn estimate_index_build(&self, table: &str, name: &str) -> Option<HeldIndex> {
        let fields = self.index_def(table, name)?.fields.clone();
        let rows = self.store.get_collection(table)?.rows.len();
        let bytes = super::index::OrderedIndex::estimated_build_bytes(rows, fields.len());
        Some(HeldIndex { table: table.into(), name: name.into(), fields, idle_ms: 0, rows, bytes, pinned: false })
    }

    /// Build only the mirrored indexes this plan will actually use. Hosts may
    /// run this before taking the circuit writer; they must still keep the
    /// store stable (e.g. hold a circuit read lock) for the duration of a build.
    /// No view or dependency is registered here, and no result is published.
    pub fn prewarm_query_indexes(&self, plan: &QueryPlan, params: Option<&serde_json::Value>) -> IndexBuildStats {
        let params = params.cloned().map(Sp00kyValue::from);
        let graph = self.build_graph(&plan.root, params.as_ref());
        self.prewarm_index_uses(graph.index_uses())
    }

    /// [`Self::prewarm_query_indexes`] for about `budget` at a time: returns
    /// whether every index the plan uses is complete, and the work this step
    /// did. A host loops on it, holding its circuit read lock for one step
    /// and releasing it in between, so the first build of an index over a
    /// large table no longer holds back every write and registration for the
    /// whole pass (see [`Collection::build_index_step`]).
    pub fn prewarm_query_indexes_step(
        &self,
        plan: &QueryPlan,
        params: Option<&serde_json::Value>,
        budget: std::time::Duration,
    ) -> (bool, IndexBuildStats) {
        let params = params.cloned().map(Sp00kyValue::from);
        let graph = self.build_graph(&plan.root, params.as_ref());
        let uses: std::collections::BTreeSet<_> = graph.index_uses().into_iter().collect();
        let started = Instant::now();
        let mut stats = IndexBuildStats::default();
        for (table, name) in uses {
            let Some(def) = self.index_defs.get(&table).and_then(|defs| defs.iter().find(|def| def.name == name)) else { continue };
            let Some(collection) = self.store.get_collection(&table) else { continue };
            let (done, step) = collection.build_index_step(def, budget.saturating_sub(started.elapsed()));
            stats += step;
            if !done {
                return (false, stats);
            }
        }
        (true, stats)
    }

    /// Ensure indexes selected by all installed graphs exist, for the final
    /// bootstrap pass before Ready. Several graphs sharing one index build it
    /// only once; an empty selected range still warms its backing index.
    pub fn prewarm_active_indexes(&self) -> IndexBuildStats {
        self.prewarm_index_uses(self.graphs.values().flat_map(Graph::index_uses))
    }

    fn prewarm_index_uses(&self, uses: impl IntoIterator<Item = (String, String)>) -> IndexBuildStats {
        let uses: std::collections::BTreeSet<_> = uses.into_iter().collect();
        let mut stats = IndexBuildStats::default();
        for (table, name) in uses {
            let Some(def) = self.index_defs.get(&table).and_then(|defs| defs.iter().find(|def| def.name == name)) else { continue };
            if let Some(collection) = self.store.get_collection(&table) {
                stats += collection.prewarm_index(def);
            }
        }
        stats
    }

    /// A table's index definitions changed: rebuild the graphs whose index
    /// choice changes with them. An index-backed graph has the same output as
    /// the plan built as written, so the new graph is primed against the
    /// store and swapped in without touching the view's membership.
    fn replan_table(&mut self, table: &str, old_indexes: &[crate::circuit::index::IndexDef]) -> IndexBuildStats {
        let mut stats = IndexBuildStats::default();
        let ids: Vec<String> = self.dependency_map.get(table).cloned().unwrap_or_default();
        for id in ids {
            let Some(view) = self.views.get(&id) else { continue };
            let params = view.params.clone();
            let mut graph = self.build_graph(&view.plan.root, params.as_ref());
            let index_uses = graph.index_uses();
            // The same index name can acquire different fields. Its source
            // binding must change too, even when index_uses has the same names.
            let definitions_unchanged = index_uses.iter().filter(|(t, _)| t == table).all(|(_, name)| {
                old_indexes.iter().find(|def| def.name == *name)
                    == self.index_defs.get(table).and_then(|defs| defs.iter().find(|def| def.name == *name))
            });
            if definitions_unchanged && self.graphs.get(&id).is_some_and(|old| old.index_uses() == index_uses) {
                continue;
            }
            stats += self.prewarm_index_uses(index_uses);
            Self::prime_graph(&mut graph, &self.store, params.as_ref());
            self.graphs.insert(id, graph);
        }
        self.release_unused_indexes();
        stats
    }

    /// Drop the built indexes no registered graph reads any more (see
    /// [`Collection::release_indexes`] for when). Runs whenever a view goes
    /// or the schema changes; a host may also call it on its own.
    pub fn release_unused_indexes(&mut self) {
        let mut used: HashMap<String, std::collections::BTreeSet<String>> = HashMap::new();
        for graph in self.graphs.values() {
            for (table, index) in graph.index_uses() {
                used.entry(table).or_default().insert(index);
            }
        }
        let empty = std::collections::BTreeSet::new();
        let now = Instant::now();
        for (name, coll) in self.store.collections.iter_mut() {
            let defined: std::collections::BTreeSet<String> = self
                .index_defs
                .get(name)
                .map(|defs| defs.iter().map(|d| d.name.clone()).collect())
                .unwrap_or_default();
            let pinned: std::collections::BTreeSet<String> = self
                .warm_indexes
                .iter()
                .filter(|(table, _)| table == name)
                .map(|(_, index)| index.clone())
                .collect();
            coll.release_indexes(used.get(name).unwrap_or(&empty), &pinned, &defined, now, self.index_idle_release);
        }
    }

    /// Keep these indexes (table, name) built past their idle grace, until
    /// the next call leaves one out: then the grace applies again from its
    /// last reader. Its idle clock keeps running meanwhile, so what the SSP
    /// records stays honest. Building them is the caller's job.
    pub fn set_warm_indexes(&mut self, warm: std::collections::BTreeSet<(String, String)>) {
        let unpinned = self.warm_indexes.iter().any(|index| !warm.contains(index));
        self.warm_indexes = warm;
        if unpinned {
            self.release_unused_indexes();
        }
    }

    /// See [`Self::set_warm_indexes`].
    pub fn warm_indexes(&self) -> &std::collections::BTreeSet<(String, String)> {
        &self.warm_indexes
    }

    /// See [`INDEX_IDLE_RELEASE`].
    pub fn set_index_idle_release(&mut self, grace: std::time::Duration) {
        self.index_idle_release = grace;
    }

    /// Every built index, by table: what a restart rebuilds before it serves
    /// (see [`Self::prebuild_indexes`]).
    pub fn built_indexes(&self) -> BTreeMap<String, Vec<String>> {
        self.store
            .collections
            .iter()
            .map(|(table, coll)| (table.clone(), coll.built_indexes()))
            .filter(|(_, names)| !names.is_empty())
            .collect()
    }

    /// The idle grace this circuit releases indexes after (see
    /// [`Self::set_index_idle_release`]).
    pub fn index_idle_release(&self) -> std::time::Duration {
        self.index_idle_release
    }

    /// Whether `table`'s index `name` is built to its current definition and
    /// complete. Unlike a build step, it leaves the index's idle clock alone.
    pub fn index_complete(&self, table: &str, name: &str) -> bool {
        match (self.index_def(table, name), self.store.get_collection(table)) {
            (Some(def), Some(collection)) => collection.index_complete(def),
            _ => false,
        }
    }

    /// The mirrored definition of `table`'s index `name`, if the schema has one.
    pub fn index_def(&self, table: &str, name: &str) -> Option<&crate::circuit::index::IndexDef> {
        self.index_defs.get(table)?.iter().find(|def| def.name == name)
    }

    /// Every index this circuit holds, with how long it has gone unread
    /// (zero while a graph reads it) and its size: what the SSP records in
    /// the database so the SSP that replaces it can rebuild the same ones
    /// before it serves ([`Self::prebuild_held_index`]).
    pub fn held_indexes(&self) -> Vec<HeldIndex> {
        let in_use: std::collections::BTreeSet<(String, String)> =
            self.graphs.values().flat_map(Graph::index_uses).collect();
        let now = Instant::now();
        let mut held = Vec::new();
        for (table, coll) in &self.store.collections {
            for state in coll.index_states(now) {
                let used = in_use.contains(&(table.clone(), state.def.name.clone()));
                let name = state.def.name;
                held.push(HeldIndex {
                    table: table.clone(),
                    name: name.clone(),
                    fields: state.def.fields,
                    idle_ms: if used {
                        0
                    } else {
                        state.idle.map_or(0, |idle| u64::try_from(idle.as_millis()).unwrap_or(u64::MAX))
                    },
                    rows: state.rows,
                    bytes: state.bytes,
                    pinned: self.warm_indexes.contains(&(table.clone(), name.clone())),
                });
            }
        }
        held.sort_by(|a, b| (&a.table, &a.name).cmp(&(&b.table, &b.name)));
        held
    }

    /// Build one index another process held, if the schema this circuit
    /// mirrors still defines it with the same fields. `idle` is how long it
    /// had gone unread there: when no graph here reads it either, its idle
    /// clock starts that far back, so it is released when its grace runs
    /// out rather than a whole grace after every restart.
    ///
    /// One pass over the table, like a lookup's first build: the caller holds
    /// the circuit (a read lock) for the build and frees it between indexes.
    pub fn prebuild_held_index(
        &self,
        table: &str,
        name: &str,
        fields: &[String],
        idle: std::time::Duration,
    ) -> PrebuildOutcome {
        let Some(def) = self.index_defs.get(table).and_then(|defs| defs.iter().find(|def| def.name == name)) else {
            return PrebuildOutcome::NotDefined;
        };
        if def.fields != fields {
            self.drop_stale_index(table, def);
            return PrebuildOutcome::Redefined;
        }
        let Some(collection) = self.store.get_collection(table) else {
            return PrebuildOutcome::NotDefined;
        };
        let stats = collection.prewarm_index(def);
        self.carry_index_idle(table, name, idle);
        if stats.indexes_built == 0 {
            PrebuildOutcome::AlreadyBuilt
        } else {
            PrebuildOutcome::Built(stats)
        }
    }

    /// [`Self::prebuild_held_index`] for about `budget` at a time, through
    /// the same stepped build a registration runs
    /// ([`Collection::build_index_step`]): a host that serves already calls
    /// it in a loop, holding its read lock for one step, so writes and
    /// registrations get in between. Both advance the one part-built index
    /// in the collection, so a registration that needs the index meanwhile
    /// finishes it rather than building it again, and whichever step reads
    /// the last row reports the build. `InProgress` until the index is
    /// complete; the idle age is carried over once it is.
    pub fn prebuild_held_index_step(
        &self,
        table: &str,
        name: &str,
        fields: &[String],
        idle: std::time::Duration,
        budget: std::time::Duration,
    ) -> PrebuildOutcome {
        let Some(def) = self.index_defs.get(table).and_then(|defs| defs.iter().find(|def| def.name == name)) else {
            return PrebuildOutcome::NotDefined;
        };
        if def.fields != fields {
            self.drop_stale_index(table, def);
            return PrebuildOutcome::Redefined;
        }
        let Some(collection) = self.store.get_collection(table) else {
            return PrebuildOutcome::NotDefined;
        };
        let (done, stats) = collection.build_index_step(def, budget);
        if !done {
            return PrebuildOutcome::InProgress(stats);
        }
        self.carry_index_idle(table, name, idle);
        if stats.indexes_built == 0 && stats.rows_indexed == 0 {
            PrebuildOutcome::AlreadyBuilt
        } else {
            PrebuildOutcome::Built(stats)
        }
    }

    /// The schema redefined an index this circuit may have started building
    /// to the old definition (a stepped prebuild, say): drop that.
    fn drop_stale_index(&self, table: &str, current: &crate::circuit::index::IndexDef) {
        if let Some(collection) = self.store.get_collection(table) {
            collection.drop_stale_index(current);
        }
    }

    /// Start the idle clock of an index this circuit rebuilt for another
    /// process (or left part built) `idle` back, unless a graph here reads
    /// it. A zero `idle` (age unknown, as the warm restart's `indexes.json`
    /// has it) starts it now: an index no view reads must be idle, or every
    /// record would list it as in use and it would never be released.
    pub fn carry_index_idle(&self, table: &str, name: &str, idle: std::time::Duration) {
        let read_here = self.graphs.values().any(|graph| {
            graph.index_uses().iter().any(|(t, n)| t == table && n == name)
        });
        if !read_here {
            if let Some(collection) = self.store.get_collection(table) {
                collection.set_index_idle_for(name, idle, Instant::now());
            }
        }
    }

    /// Build the named indexes the schema still defines and return how many
    /// were built. A restart calls this with what the previous process held
    /// ([`Self::built_indexes`]) before it serves, so a list someone opened
    /// before a deploy does not pay the build, under the circuit lock, on
    /// its first window after.
    pub fn prebuild_indexes(&self, wanted: &BTreeMap<String, Vec<String>>) -> IndexBuildStats {
        self.prewarm_index_uses(
            wanted
                .iter()
                .flat_map(|(table, names)| names.iter().map(move |name| (table.clone(), name.clone()))),
        )
    }

    /// Drop a table this circuit no longer syncs: its rows and its schema.
    /// Rows are removed as they are, without retracting them from views, so
    /// step them out first ([`Self::reconcile`] with an empty list) when views
    /// may hold them. A registration on the table is default-denied afterwards,
    /// exactly as on a circuit that never loaded it.
    pub fn forget_table(&mut self, table: &str) {
        self.store.collections.remove(table);
        self.permissions.remove(table);
        self.link_targets.remove(table);
        self.opaque_fields.remove(table);
        self.columns.remove(table);
        self.missing_fields.remove(table);
        self.index_defs.remove(table);
    }

    /// Bulk-load initial data into base collections.
    ///
    /// Each record goes through the one row-mutation chokepoint,
    /// [`Collection::apply`], so the catch-up accumulator, the row store and
    /// a built membership are maintained exactly as for a live write, and a
    /// page that overlaps a row already held replaces it instead of folding
    /// it twice.
    pub fn load(&mut self, records: impl IntoIterator<Item = Record>) {
        for record in records {
            self.store
                .ensure_collection(&record.table)
                .apply(Operation::Create, &record.id, record.data);
        }
    }

    /// Register a query. Builds the operator DAG, runs initial evaluation,
    /// and returns the first ViewDelta (if data exists). The owning user
    /// id is left empty; callers that need per-user table routing in
    /// `RefMode::Dedicated` should use [`add_query_with_auth`] instead.
    pub fn add_query(
        &mut self,
        plan: QueryPlan,
        params: Option<serde_json::Value>,
        format: Option<OutputFormat>,
    ) -> Option<ViewDelta> {
        self.add_query_with_auth(plan, params, format, String::new())
    }

    /// Like [`add_query`] but stashes `auth_id` on the resulting `View`
    /// so subsequent `step()` deltas know their owning user, which the
    /// SSP server uses to route `_00_list_ref_user_<id>` writes without
    /// an extra DB lookup per delta.
    pub fn add_query_with_auth(
        &mut self,
        plan: QueryPlan,
        params: Option<serde_json::Value>,
        format: Option<OutputFormat>,
        auth_id: String,
    ) -> Option<ViewDelta> {
        self.add_query_with_auth_timed(plan, params, format, auth_id)
            .0
    }

    /// Like [`add_query_with_auth`] but returns a per-phase timing breakdown
    /// (plan build vs initial snapshot) for the binding layer / DevTools. The
    /// delta result is identical to `add_query_with_auth`.
    pub fn add_query_with_auth_timed(
        &mut self,
        plan: QueryPlan,
        params: Option<serde_json::Value>,
        format: Option<OutputFormat>,
        auth_id: String,
    ) -> (Option<ViewDelta>, RegTimings) {
        let mut timings = RegTimings::default();

        let t_plan = Instant::now();
        // Normalise here rather than trusting callers: registrations arrive
        // spelled `_00_query:<hash>` from a live client and `<hash>` from every
        // DB-derived path, and one query under two keys means two graphs. See
        // [`crate::canonical_query_id`]. The plan carries the canonical id
        // onward so `ViewDelta.query_id` and the snapshot agree with the map.
        let mut plan = plan;
        plan.id = crate::canonical_query_id(&plan.id);
        let query_id = plan.id.clone();
        let referenced_tables = plan.root.referenced_tables();
        let format = format.unwrap_or_default();
        let params_sv = params.map(Sp00kyValue::from);

        // Build the operator DAG
        let graph = self.build_graph(&plan.root, params_sv.as_ref());
        let index_uses = graph.index_uses();

        // Create view state
        let view = View::new(
            query_id.clone(),
            plan.clone(),
            format,
            params_sv,
            referenced_tables.clone(),
            auth_id,
        );

        // Projection bookkeeping BEFORE the graph exists: the fields this plan
        // evaluates that stored rows were projected without are exactly what
        // the initial snapshot below cannot see.
        self.note_missing_fields(&plan.root);

        self.graphs.insert(query_id.clone(), graph);
        self.views.insert(query_id.clone(), view);

        // Update dependency map
        for table in &referenced_tables {
            self.dependency_map
                .entry(table.clone())
                .or_default()
                .push(query_id.clone());
        }
        self.refresh_retained_fields();
        timings.plan_ms = ms_since(t_plan);

        // Bootstrap and binding callers get the same explicit prewarm as the
        // server path. Empty/gated windows must not defer their selected index
        // build until the node is already serving live changes.
        let index_stats = self.prewarm_index_uses(index_uses);
        timings.index_build_ms = index_stats.index_build_ms;
        timings.indexes_built = index_stats.indexes_built;
        timings.rows_indexed = index_stats.rows_indexed;

        // Run initial snapshot evaluation
        let t_snapshot = Instant::now();
        let delta = self.run_initial_snapshot(&query_id);
        timings.snapshot_ms = ms_since(t_snapshot);

        (delta, timings)
    }

    /// Remove a registered query.
    pub fn remove_query(&mut self, query_id: &str) {
        // Callers reach this from both spellings — `/view/unregister` carries
        // whatever the client sent, the TTL sweep carries the bare key.
        let query_id = &crate::canonical_query_id(query_id);
        self.graphs.remove(query_id);
        self.views.remove(query_id);

        // Clean up dependency map; a table no view scans any more drops its
        // membership z-set (rebuilt from the rows if a view comes back).
        let mut orphaned: Vec<String> = Vec::new();
        for (table, query_ids) in self.dependency_map.iter_mut() {
            query_ids.retain(|id| id != query_id);
            if query_ids.is_empty() {
                orphaned.push(table.clone());
            }
        }
        self.dependency_map.retain(|_, ids| !ids.is_empty());
        for table in orphaned {
            if let Some(coll) = self.store.collections.get_mut(&table) {
                coll.release_membership();
            }
        }
        self.release_unused_indexes();
    }

    /// Advance the circuit by one time step.
    pub fn step(&mut self, changes: ChangeSet) -> Vec<ViewDelta> {
        self.step_timed(changes).0
    }

    /// Like [`step`] but also returns a per-phase processing-time breakdown
    /// (store-apply vs circuit-step) so the binding layer can surface it to
    /// DevTools. The delta result is identical to `step`.
    pub fn step_timed(&mut self, changes: ChangeSet) -> (Vec<ViewDelta>, StepTimings) {
        let mut timings = StepTimings::default();
        if changes.changes.is_empty() {
            return (vec![], timings);
        }

        // Phase 1: Apply changes to store and build per-table deltas
        let t_store = Instant::now();
        let mut table_deltas: HashMap<String, ZSet> = HashMap::new();
        let mut changed_tables: Vec<String> = Vec::new();
        // Track content-only updates (Operation::Update has weight 0)
        let mut content_updates: HashMap<String, Vec<RowKey>> = HashMap::new();

        // Consumed by value so the row body moves into the store instead of
        // being deep-copied on the way in. `changes` is not read after this
        // loop.
        for change in changes.changes {
            let Change { table, op, id, data } = change;
            // Capture a row about to be deleted so Filter/Scan predicate
            // evaluation can still read it this step — otherwise the `-1`
            // retraction is tested against a missing row, the predicate fails,
            // and a deleted row lingers in every filtered view. The overlay is
            // cleared after stepping (below); `apply_change` still removes the
            // row from the collection so the subquery/join path sees it gone.
            if op == Operation::Delete {
                self.store.stage_deleted_row(&table, &id);
            }
            // An opaque field never enters the circuit. Most producers already
            // omit it (the ingest events, the bootstrap `OMIT`), but not every
            // transport does (a standalone node tailing the changefeed gets
            // whole rows), so the circuit enforces it for all of them.
            let mut data = data;
            if let Some(fields) = self.opaque_fields.get(&table).filter(|f| !f.is_empty()) {
                strip_opaque(&mut data, fields);
            }
            let data = if self.monotonic_row_versions
                && matches!(op, Operation::Create | Operation::Update)
            {
                self.floor_row_version(&table, &id, data)
            } else {
                data
            };
            let applied = self.store.apply_owned(&table, op, &id, data);
            // A write whose digest matched what was stored did nothing: no
            // delta, no content update, and the table is not even "changed".
            if !applied.content_changed {
                continue;
            }
            if applied.weight != 0 {
                let delta = table_deltas.entry(table.clone()).or_default();
                *delta.entry(applied.key).or_insert(0) += applied.weight;
            } else {
                // Content changed, membership did not: the store decided that
                // from presence, not from the verb, so a Create that lands on
                // an existing row is tracked here exactly like an Update.
                content_updates
                    .entry(table.clone())
                    .or_default()
                    .push(applied.key);
            }
            if !changed_tables.contains(&table) {
                changed_tables.push(table);
            }
        }

        // Clean up zero weights in deltas. A key that nets to zero and is
        // held now was deleted and written again within this one step: its
        // membership is unchanged and its content is new, so it is a content
        // update like any other. Dropping it left every view on the old row
        // (a delete + re-create moving a row between filters went unseen).
        for (table, delta) in table_deltas.iter_mut() {
            let coll = self.store.get_collection(table);
            delta.retain(|key, w| {
                if *w == 0 && coll.is_some_and(|c| c.has_key(key)) {
                    content_updates.entry(table.clone()).or_default().push(key.clone());
                }
                *w != 0
            });
        }
        timings.store_apply_ms = ms_since(t_store);

        // Phase 2: Determine affected queries
        let mut affected_queries: Vec<String> = Vec::new();
        for table in &changed_tables {
            if let Some(query_ids) = self.dependency_map.get(table) {
                for qid in query_ids {
                    if !affected_queries.contains(qid) {
                        affected_queries.push(qid.clone());
                    }
                }
            }
        }

        // Phase 3: Step each affected query's DAG
        let t_step = Instant::now();
        let mut results = Vec::new();
        for query_id in affected_queries {
            let delta = self.step_query(&query_id, &table_deltas, &content_updates);
            // A bounded operator lost the rows its window needs: this step's
            // delta is incomplete, so the view is primed again from the store
            // and published whole instead.
            if self.graphs.get(&query_id).is_some_and(Graph::needs_rebuild) {
                results.extend(self.reprime_view(&query_id));
                continue;
            }
            if let Some(delta) = delta {
                // One computation, one step, then one delta per subscriber.
                // With no subscribers this is `vec![delta]`, so the unmerged
                // path is byte-identical to before.
                results.extend(self.fan_out(delta));
            }
        }
        timings.circuit_step_ms = ms_since(t_step);

        // Drop the per-step deleted-row overlay now that every affected query
        // has stepped (and could read the staged rows for retraction predicates).
        self.store.clear_pending_deleted_rows();

        (results, timings)
    }

    /// Get a reference to a view's state.
    /// Every key currently in a view. Membership on demand for the shells that
    /// ship it to a client (`ssp-wasm`, `ssp-ffi`); a delta itself carries only
    /// `row_count`. Empty for an unknown view.
    /// `(table, index)` for every mirrored index the view's graph reads.
    pub fn view_index_uses(&self, query_id: &str) -> Vec<(String, String)> {
        self.graphs
            .get(&crate::canonical_query_id(query_id))
            .map(Graph::index_uses)
            .unwrap_or_default()
    }

    pub fn view_keys(&self, query_id: &str) -> Vec<String> {
        self.get_view(query_id)
            .map(|view| view.cache.keys().map(|k| k.to_string()).collect())
            .unwrap_or_default()
    }

    pub fn get_view(&self, query_id: &str) -> Option<&View> {
        self.views
            .get(query_id)
            .or_else(|| self.views.get(&crate::canonical_query_id(query_id)))
    }

    /// Evaluate a fresh graph from the store: every source starts from what
    /// it reads (the whole collection, or an index range), stateful operators
    /// prime their state on the way, and the output is the graph's full
    /// result. `None` for a graph without an output.
    fn prime_graph(graph: &mut Graph, store: &Store, params: Option<&Sp00kyValue>) -> Option<ZSet> {
        let num_nodes = graph.node_count();
        let mut node_outputs: Vec<Option<ZSet>> = vec![None; num_nodes];
        let topo_order: Vec<usize> = graph.topo_order().to_vec();

        for &node_id in &topo_order {
            let input_ids = graph.nodes[node_id].inputs.clone();
            let arity = graph.nodes[node_id].operator.arity();

            let output = if arity == 0 {
                // An index-backed source starts from its index range (or, for
                // a window, from nothing at all): no full-collection pass.
                if let Some(start) = graph.nodes[node_id].operator.initial_input(store, params) {
                    graph.nodes[node_id].operator.step(&[&start], store, params)
                } else {
                    // Scan node: inject the full collection as the initial
                    // delta, borrowed rather than cloned (a big table is 200k
                    // keys).
                    let table_name = graph.nodes[node_id].operator.collections();
                    let empty = ZSet::new();
                    let full_zset = table_name
                        .first()
                        .and_then(|t| store.get_collection(t))
                        .map(Collection::membership)
                        .unwrap_or(&empty);
                    graph.nodes[node_id].operator.step(&[full_zset], store, params)
                }
            } else {
                let inputs: Vec<&ZSet> = input_ids
                    .iter()
                    .map(|&input_id| node_outputs[input_id].as_ref().unwrap())
                    .collect();
                graph.nodes[node_id].operator.step(&inputs, store, params)
            };

            node_outputs[node_id] = Some(output);
        }

        node_outputs[graph.output_node].take()
    }

    /// Run initial evaluation for a newly registered query.
    ///
    /// Uses `step()` so that stateful operators (TopK, Join, Aggregate,
    /// Distinct) prime their internal buffers. For Scan nodes, the full
    /// collection Z-set is injected as the initial "delta from empty".
    fn run_initial_snapshot(&mut self, query_id: &str) -> Option<ViewDelta> {
        let graph = self.graphs.get_mut(query_id)?;
        let view = self.views.get_mut(query_id)?;

        let view_output = Self::prime_graph(graph, &self.store, view.params.as_ref())?;

        if view_output.is_empty() {
            return None;
        }

        // Apply to view cache
        let additions: Vec<String> = view_output
            .iter()
            .filter(|(_, &w)| w > 0)
            .map(|(k, _)| k.to_string())
            .collect();

        view.apply_delta(&view_output);
        view.last_hash = view.compute_hash();

        // Compute initial subquery record set
        let new_subquery_set = compute_current_subquery_set(&self.store, view);
        let subquery_items: Vec<SubqueryDeltaItem> = new_subquery_set
            .iter()
            .map(|(key, (parent_key, alias))| SubqueryDeltaItem {
                id: key.to_string(),
                parent_key: parent_key.to_string(),
                alias: alias.clone(),
                op: SubqueryOp::Add,
            })
            .collect();
        view.subquery_cache = new_subquery_set;

        Some(ViewDelta {
            query_id: query_id.to_string(),
            additions,
            removals: vec![],
            updates: vec![],
            row_count: view.cache.len(),
            result_hash: view.last_hash.clone(),
            subquery_items,
            auth_id: view.auth_id.clone(),
            initial: true,
        })
    }

    /// Step a single query's operator DAG with table deltas.
    fn step_query(
        &mut self,
        query_id: &str,
        table_deltas: &HashMap<String, ZSet>,
        content_updates: &HashMap<String, Vec<RowKey>>,
    ) -> Option<ViewDelta> {
        let graph = self.graphs.get_mut(query_id)?;
        let view = self.views.get_mut(query_id)?;

        let num_nodes = graph.node_count();
        let mut node_outputs: Vec<Option<ZSet>> = vec![None; num_nodes];
        let empty_delta: ZSet = HashMap::new();

        // Membership-neutral writes still change join witnesses. Tell stateful
        // operators which rows changed before stepping any node, while their
        // saved join keys still describe the previous output.
        if !content_updates.is_empty() {
            let changed_keys: Vec<RowKey> = content_updates.values().flatten().cloned().collect();
            for node in &mut graph.nodes {
                node.operator.note_content_updates(&changed_keys);
            }
        }

        // Clone topo order to avoid holding an immutable borrow on graph
        // while we mutably access graph.nodes[..].operator.step()
        let topo_order: Vec<usize> = graph.topo_order().to_vec();

        // A content update can move a row across a Filter that feeds a
        // witness join (`doc.published = true` lowers to a SemiJoin against
        // `Filter(thread, published = true)`). Neither the Scan nor the Filter
        // emits anything for a weight-0 write, so without this the join never
        // learns its parent now matches and every row behind it stays out (or
        // stays in after an unpublish). Compare each join input's current
        // membership with what the join holds, before stepping, and inject the
        // difference as that input's delta.
        let mut injected: HashMap<usize, Vec<ZSet>> = HashMap::new();
        for keys in content_updates.values() {
            for key in keys {
                let mut node_evals: Vec<bool> = vec![false; num_nodes];
                for &node_id in &topo_order {
                    let input_ids = &graph.nodes[node_id].inputs;
                    let input_evals: Vec<bool> = input_ids.iter().map(|&i| node_evals[i]).collect();
                    let operator = &graph.nodes[node_id].operator;
                    for (port, &now) in input_evals.iter().enumerate() {
                        let Some(held) = operator.integrated_input_weight(port, key) else {
                            continue;
                        };
                        if now != (held > 0) {
                            let ports = injected
                                .entry(node_id)
                                .or_insert_with(|| vec![ZSet::new(); input_evals.len()]);
                            ports[port].insert(key.clone(), if now { 1 } else { -held });
                        }
                    }
                    node_evals[node_id] =
                        operator.evaluate_key(key, &input_evals, &self.store, view.params.as_ref());
                }
            }
        }

        for &node_id in &topo_order {
            let input_ids = graph.nodes[node_id].inputs.clone();
            let arity = graph.nodes[node_id].operator.arity();

            let output = if arity == 0 {
                // Scan node: inject the table delta
                let table_name = graph.nodes[node_id].operator.collections()[0].clone();
                let delta = table_deltas.get(&table_name).unwrap_or(&empty_delta);
                graph.nodes[node_id]
                    .operator
                    .step(&[delta], &self.store, view.params.as_ref())
            } else if let Some(extra) = injected.remove(&node_id) {
                let inputs: Vec<ZSet> = input_ids
                    .iter()
                    .zip(extra)
                    .map(|(&input_id, extra)| {
                        let mut delta = node_outputs[input_id].clone().unwrap_or_default();
                        for (key, weight) in extra {
                            delta.entry(key).or_insert(weight);
                        }
                        delta
                    })
                    .collect();
                let inputs: Vec<&ZSet> = inputs.iter().collect();
                graph.nodes[node_id]
                    .operator
                    .step(&inputs, &self.store, view.params.as_ref())
            } else {
                let inputs: Vec<&ZSet> = input_ids
                    .iter()
                    .map(|&input_id| node_outputs[input_id].as_ref().unwrap())
                    .collect();
                graph.nodes[node_id]
                    .operator
                    .step(&inputs, &self.store, view.params.as_ref())
            };

            node_outputs[node_id] = Some(output);
        }

        let mut view_delta = node_outputs[graph.output_node].take()?;

        // Membership re-evaluation pass for Operation::Update.
        //
        // Operation::Update has weight 0, so the Scan operator emits
        // an empty delta for the table and the Filter never sees the
        // updated row. That silently breaks cross-user realtime sync:
        // when alice publishes a thread, bob's view's permission
        // filter would NOW admit it, but the empty Scan delta means
        // no addition propagates. Symmetrically, an unpublish leaves
        // a stale row in bob's view.cache.
        //
        // Fix: for each content_update key, ask the output operator
        // "does this key satisfy the view right now?". If yes and not
        // in cache → synthesize +1 (will surface as `additions`). If
        // no and in cache → synthesize a weight that zeroes the cache
        // entry (surfaces as `removals`). The existing additions /
        // removals / updates classification below picks these up
        // naturally.
        for (_, keys) in content_updates {
            for key in keys {
                // Walk the DAG in topo order, computing evaluate_key
                // per node so the output's result reflects whether the
                // row's NEW content satisfies the view right now.
                let mut node_evals: Vec<bool> = vec![false; num_nodes];
                let mut reordered: Option<(usize, ZSet)> = None;
                for &node_id in &topo_order {
                    let input_ids = graph.nodes[node_id].inputs.clone();
                    let input_evals: Vec<bool> =
                        input_ids.iter().map(|&i| node_evals[i]).collect();
                    // An order-sensitive operator re-places the key itself:
                    // its answer is a delta, not a bool, and it supersedes the
                    // synthesized +1/-1 below for this key.
                    if reordered.is_none() {
                        let upstream_now = input_evals.first().copied().unwrap_or(true);
                        if let Some(delta) = graph.nodes[node_id].operator.reorder_key(
                            key,
                            upstream_now,
                            &self.store,
                            view.params.as_ref(),
                        ) {
                            reordered = Some((node_id, delta));
                        }
                    }
                    node_evals[node_id] = graph.nodes[node_id].operator.evaluate_key(
                        key,
                        &input_evals,
                        &self.store,
                        view.params.as_ref(),
                    );
                }
                if let Some((from, delta)) = reordered {
                    // Push the re-placement through whatever sits downstream
                    // of the reordering node (a Project, typically) so the
                    // view sees it in output terms.
                    let mut outputs: Vec<Option<ZSet>> = vec![None; num_nodes];
                    outputs[from] = Some(delta);
                    let after = topo_order.iter().position(|&n| n == from).unwrap_or(0);
                    for &node_id in &topo_order[after + 1..] {
                        let input_ids = graph.nodes[node_id].inputs.clone();
                        if !input_ids.iter().any(|&i| outputs[i].is_some()) {
                            continue;
                        }
                        let inputs: Vec<&ZSet> = input_ids
                            .iter()
                            .map(|&i| outputs[i].as_ref().unwrap_or(&empty_delta))
                            .collect();
                        let out = graph.nodes[node_id].operator.step(
                            &inputs,
                            &self.store,
                            view.params.as_ref(),
                        );
                        outputs[node_id] = Some(out);
                    }
                    if let Some(out) = outputs[graph.output_node].take() {
                        for (k, w) in out {
                            *view_delta.entry(k).or_insert(0) += w;
                        }
                        view_delta.retain(|_, w| *w != 0);
                    }
                    continue;
                }
                let now_matches = node_evals[graph.output_node];
                let prev_cached = view.cache.get(&**key).copied().unwrap_or(0);
                let in_cache = prev_cached > 0;
                if now_matches && !in_cache && !view_delta.contains_key(&**key) {
                    view_delta.insert(key.clone().into(), 1);
                } else if !now_matches && in_cache && !view_delta.contains_key(&**key) {
                    view_delta.insert(key.clone().into(), -prev_cached);
                }
            }
        }

        // Identify content-only updates: keys in the view cache whose data changed
        // but membership didn't (Operation::Update with weight 0).
        let mut updates: Vec<RowKey> = content_updates
            .iter()
            .flat_map(|(_, keys)| keys.iter())
            .filter(|key| {
                view.cache.contains_key(&**key) && !view_delta.contains_key(&**key)
            })
            .cloned()
            .collect();

        let has_membership_changes = !view_delta.is_empty();
        let has_subquery_table_changes = view.subquery_tables.iter().any(|t| {
            table_deltas.contains_key(t) || content_updates.contains_key(t)
        });
        let precise = has_precise_subqueries(&view.plan.root);
        let changed: HashSet<RowKey> = table_deltas.values().flat_map(|delta| delta.keys())
            .chain(content_updates.values().flat_map(|keys| keys.iter())).cloned().collect();

        // Categorize membership changes before applying
        let additions: Vec<String> = view_delta
            .iter()
            .filter(|(k, &w)| w > 0 && !view.cache.contains_key(*k))
            .map(|(k, _)| k.to_string())
            .collect();
        let removals: Vec<String> = view_delta
            .iter()
            .filter(|(k, &w)| {
                w < 0 && view.cache.get(*k).map(|&old| old + w <= 0).unwrap_or(false)
            })
            .map(|(k, _)| k.to_string())
            .collect();

        // Apply delta to view cache
        view.apply_delta(&view_delta);
        // Parent content changes can replace a reverse FK without changing membership.
        let subquery_items = if has_membership_changes || has_subquery_table_changes || !updates.is_empty() {
            let new_set = compute_current_subquery_set(&self.store, view);
            let items = diff_subquery_sets(&view.subquery_cache, &new_set, precise.then_some(&changed));
            if has_subquery_table_changes {
                if precise {
                    let mut affected = HashSet::new();
                    for item in &items {
                        affected.insert(RowKey::from(item.parent_key.as_str()));
                    }
                    // The legacy child cache stores one owner per child. Follow
                    // every reverse FK to invalidate all parents sharing a child.
                    for (_, table, key, _) in view.plan.root.subquery_projection_info() {
                        if let Some(key) = key.filter(|key| key.child_field == "id") {
                            for parent in view.cache.keys() {
                                let row = self.store.get_row_by_key(parent);
                                if let Some(fk) = row.get(&key.parent_field).as_str() {
                                    if changed.contains(&make_key(&table, raw_id(fk))) {
                                        affected.insert(parent.clone());
                                    }
                                }
                            }
                        }
                    }
                    updates.extend(affected.into_iter().filter(|key| view.cache.contains_key(key)));
                } else {
                    updates.extend(view.cache.keys().cloned());
                }
            }
            view.subquery_cache = new_set;
            items
        } else {
            vec![]
        };
        updates.sort();
        updates.dedup();
        updates.retain(|key| !additions.iter().any(|id| id == key.as_ref())
            && !removals.iter().any(|id| id == key.as_ref()));
        let has_content_updates = !updates.is_empty() || !subquery_items.is_empty();
        if !has_membership_changes && !has_content_updates {
            return None;
        }
        if has_subquery_table_changes && has_content_updates {
            view.bump_content_generation();
        }
        let new_hash = view.compute_hash();
        if new_hash == view.last_hash && !has_content_updates {
            return None;
        }
        view.last_hash = new_hash;

        Some(ViewDelta {
            query_id: query_id.to_string(),
            additions,
            removals,
            // `ViewDelta` is the wire shape, so shared keys become owned here
            // — at the one boundary that leaves the circuit, rather than
            // throughout it.
            updates: updates.iter().map(|k| k.to_string()).collect(),
            row_count: view.cache.len(),
            result_hash: view.last_hash.clone(),
            subquery_items,
            auth_id: view.auth_id.clone(),
            initial: false,
        })
    }
}

// --- Size reporting ---

/// Estimated heap footprint of one base table.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TableSize {
    pub table: String,
    pub rows: usize,
    /// Row bodies, their ids, and the id index.
    pub rows_bytes: usize,
    /// The id index alone, broken out of `rows_bytes`.
    ///
    /// This is the floor: it is O(rows) and it is anonymous memory, so unlike
    /// the encoded bodies it cannot become reclaimable page cache no matter
    /// where those bodies live. Reported separately so it stays visible.
    pub index_bytes: usize,
    /// Bucket array of the membership z-set: 0 until a view scans the
    /// table, since the set is built on first use and released when the
    /// last view goes.
    pub zset_bytes: usize,
    /// Row bytes referenced by a live slot.
    #[serde(default)]
    pub live_bytes: u64,
    /// Row bytes orphaned by updates and deletes, reclaimable by `compact`.
    #[serde(default)]
    pub dead_bytes: u64,
    /// Fields kept per row under projection; `None` when whole bodies are kept.
    #[serde(default)]
    pub retained_fields: Option<Vec<String>>,
    /// Mirrored secondary indexes currently built (see
    /// [`crate::circuit::index`]): built when a view first plans over one,
    /// dropped with the last such view.
    #[serde(default)]
    pub secondary_indexes: Vec<String>,
    #[serde(default)]
    pub secondary_index_bytes: usize,
}

impl TableSize {
    pub fn total_bytes(&self) -> usize {
        self.rows_bytes + self.zset_bytes + self.secondary_index_bytes
    }

    /// Estimated bytes per row. The headline ratio to watch: it should be a
    /// small multiple of the source JSON, and today it is not.
    pub fn bytes_per_row(&self) -> f64 {
        if self.rows == 0 {
            0.0
        } else {
            self.total_bytes() as f64 / self.rows as f64
        }
    }
}

/// Estimated heap footprint of one registered query.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ViewSize {
    pub query_id: String,
    pub auth_id: String,
    pub cached_records: usize,
    /// The view's own cache and params.
    pub view_bytes: usize,
    /// Z⁻¹ state across the query's operator DAG. Scales with the *table*, not
    /// the result window, so this usually dominates `view_bytes` by orders of
    /// magnitude.
    pub operator_bytes: usize,
}

impl ViewSize {
    pub fn total_bytes(&self) -> usize {
        self.view_bytes + self.operator_bytes
    }
}

/// Attributed heap estimate for the whole circuit, sorted heaviest-first.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SizeReport {
    /// Sum over `tables`: the shared base-table mirror.
    pub store_bytes: usize,
    /// Sum over `views`: per-registered-query state, which is charged once per
    /// query even when many queries read the same table.
    pub query_bytes: usize,
    pub tables: Vec<TableSize>,
    pub views: Vec<ViewSize>,
}

impl SizeReport {
    pub fn total_bytes(&self) -> usize {
        self.store_bytes + self.query_bytes
    }
}

// --- Serialization support ---

use serde::{Deserialize, Serialize};

/// Serializable snapshot of the circuit state.
#[derive(Serialize, Deserialize)]
struct CircuitState {
    store: Store,
    queries: Vec<QueryState>,
}

/// Borrowed mirror of [`CircuitState`], used only for writing.
///
/// Field names and types must stay in lockstep with `CircuitState`: that is
/// what makes a snapshot written through this readable through that. The whole
/// point is to avoid `self.store.clone()`, which duplicated every row in the
/// store just to hand it to the serializer — a full extra copy of the largest
/// structure in the process, on a timer, inside a capped container.
#[derive(Serialize)]
struct CircuitStateRef<'a> {
    store: &'a Store,
    queries: Vec<QueryStateRef<'a>>,
}

/// Borrowed mirror of [`QueryState`]. See [`CircuitStateRef`].
#[derive(Serialize)]
struct QueryStateRef<'a> {
    plan: &'a QueryPlan,
    /// Still converted rather than borrowed: `Sp00kyValue`'s derived
    /// `Serialize` is externally tagged (`{"Int":5}`), so borrowing it here
    /// would silently change the snapshot format. Bind params are per-view and
    /// small, so the conversion is not worth a hand-written serializer.
    params: Option<serde_json::Value>,
    format: OutputFormat,
    cache: &'a ZSet,
    last_hash: &'a str,
    content_generation: u64,
    subquery_cache: &'a HashMap<RowKey, (RowKey, String)>,
    auth_id: &'a str,
    /// Registrations sharing this view's graph. Empty for an unshared view,
    /// which is every view while merging is disabled.
    subscribers: &'a [Subscriber],
    /// This view's own `_00_query` row is gone but its graph still serves
    /// subscribers. Without persisting it, a restart would resume publishing
    /// deltas at a deleted row.
    detached: bool,
    /// The computation this view's graph is registered under, so a
    /// registration arriving after the restart still finds it. Empty when the
    /// view holds no claim (merging was disabled when it registered).
    merge_key: &'a str,
}

/// Serializable snapshot of a single query's state.
#[derive(Serialize, Deserialize)]
struct QueryState {
    plan: QueryPlan,
    #[serde(default)]
    params: Option<serde_json::Value>,
    format: OutputFormat,
    cache: ZSet,
    last_hash: String,
    content_generation: u64,
    #[serde(default)]
    subquery_cache: HashMap<RowKey, (RowKey, String)>,
    /// Owning user record id (e.g. `"user:abc"`). `default` so old
    /// snapshots without this field still deserialize (auth_id falls
    /// back to "" and the SSP routes those views to the global tables).
    #[serde(default)]
    auth_id: String,
    /// Merge bookkeeping. All three default, so a snapshot written before
    /// merging existed restores as an unshared view holding no claim — which
    /// is exactly what it was.
    #[serde(default)]
    subscribers: Vec<Subscriber>,
    #[serde(default)]
    detached: bool,
    #[serde(default)]
    merge_key: String,
}

impl Circuit {
    /// Serialize the circuit state to a JSON string.
    ///
    /// The operator DAG (which contains trait objects) is NOT serialized.
    /// Instead, we serialize the query plans and rebuild graphs on restore.
    pub fn save(&self) -> serde_json::Result<String> {
        // owner → merge_key, inverted once rather than scanned per view. The
        // key is persisted rather than recomputed on restore: recomputing needs
        // the params to round-trip through `Sp00kyValue` unchanged, and a
        // number that came back as a float would silently produce a different
        // key and un-merge the view.
        let claims: HashMap<&str, &str> = self
            .merge_index
            .iter()
            .map(|(key, owner)| (owner.as_str(), key.as_str()))
            .collect();
        const NO_SUBSCRIBERS: &[Subscriber] = &[];

        let queries: Vec<QueryStateRef<'_>> = self
            .views
            .values()
            .map(|view| QueryStateRef {
                subscribers: self
                    .subscribers
                    .get(&view.query_id)
                    .map(|s| s.as_slice())
                    .unwrap_or(NO_SUBSCRIBERS),
                detached: self.detached_owners.contains(&view.query_id),
                merge_key: claims.get(view.query_id.as_str()).copied().unwrap_or(""),
                plan: &view.plan,
                params: view
                    .params
                    .as_ref()
                    .map(|sv| serde_json::Value::from(sv.clone())),
                format: view.format,
                cache: &view.cache,
                last_hash: &view.last_hash,
                content_generation: view.content_generation,
                subquery_cache: &view.subquery_cache,
                auth_id: &view.auth_id,
            })
            .collect();

        let state = CircuitStateRef {
            store: &self.store,
            queries,
        };

        // Reserve up front rather than letting the buffer double its way up:
        // the growth reallocation transiently holds both the old and new
        // buffer, so on a large store that spike lands on top of the store
        // itself. The estimate only has to be the right order of magnitude —
        // a short reserve costs one realloc, not correctness.
        let mut buf = Vec::with_capacity(self.estimated_snapshot_bytes());
        serde_json::to_writer(&mut buf, &state)?;
        // Safe by construction: serde_json only emits UTF-8.
        Ok(String::from_utf8(buf).expect("serde_json emits UTF-8"))
    }

    /// Snapshot ONLY the base collections, as the binary store image
    /// (`checkpoint::write_store`): every table's records as the row table
    /// holds them, digests included, so a restore is a copy of bytes and an
    /// index walk rather than a decode, re-digest and re-encode of every row.
    ///
    /// For a circuit whose views are re-registered from scratch on every boot
    /// (the browser client mints a fresh session-salted id per query), views
    /// in a snapshot are zombies: stepped on every ingest, never read. The
    /// store is the part worth keeping.
    pub fn save_store_image(&self) -> std::io::Result<Vec<u8>> {
        crate::circuit::checkpoint::write_store(&self.store)
    }

    /// Read the base collections out of a snapshot: one written by
    /// [`Self::save_store_image`], or the JSON that a full [`Self::save`] or
    /// the previous store-only writer produced (its views are ignored). The
    /// two are told apart by their first bytes, so a client's stored snapshot
    /// keeps loading across the format change. The caller installs the
    /// result with [`Self::replace_store`].
    pub fn restore_store(bytes: &[u8]) -> Result<Store, crate::circuit::checkpoint::CheckpointError> {
        use crate::circuit::checkpoint::{read_store, CheckpointError, STORE_MAGIC};
        if bytes.starts_with(STORE_MAGIC) {
            return read_store(bytes);
        }
        let mut state: CircuitState = serde_json::from_slice(bytes)
            .map_err(|e| CheckpointError::Invalid(format!("legacy JSON snapshot: {e}")))?;
        // The accumulators are `#[serde(skip)]`: seed them from the rows.
        for coll in state.store.collections.values_mut() {
            coll.reseed_catchup_xor();
        }
        Ok(state.store)
    }

    /// Swap the base collections under the registered views and re-prime
    /// every view against the new rows.
    ///
    /// Keeps everything `restore` drops (permissions, link targets, opaque
    /// fields, projection) and keeps the views themselves: a client loads its
    /// snapshot in the background while queries are already registering, and
    /// a view registered against the empty pre-snapshot store must end up
    /// seeing the restored rows, not be silently discarded. Each view gets a
    /// fresh graph (operator state is a function of the store) and a full
    /// initial snapshot, returned as the deltas to publish. A view that ends
    /// up empty still gets a delta so its consumer drops the stale rows.
    pub fn replace_store(&mut self, store: Store) -> Vec<ViewDelta> {
        self.store = store;
        self.store.clear_pending_deleted_rows();
        self.refresh_retained_fields();

        let ids: Vec<String> = self.views.keys().cloned().collect();
        let mut out = Vec::new();
        for id in ids {
            out.extend(self.reprime_view(&id));
        }
        out
    }

    /// Give one view a fresh graph and a full initial snapshot from the
    /// store, returned as the deltas to publish (operator state is a function
    /// of the store). A view that comes back empty still gets a delta so its
    /// consumer drops the stale rows.
    fn reprime_view(&mut self, id: &str) -> Vec<ViewDelta> {
        let Some(view) = self.views.get_mut(id) else {
            return Vec::new();
        };
        let previous: Vec<String> = view.cache.keys().map(|k| k.to_string()).collect();
        view.cache.clear();
        view.subquery_cache.clear();
        view.last_hash = String::new();
        let root = view.plan.root.clone();
        let params = view.params.clone();
        let graph = self.build_graph(&root, params.as_ref());
        self.graphs.insert(id.to_string(), graph);
        match self.run_initial_snapshot(id) {
            Some(delta) => self.fan_out(delta),
            None => {
                let view = self.views.get_mut(id).expect("view checked above");
                view.last_hash = view.compute_hash();
                let delta = ViewDelta {
                    query_id: id.to_string(),
                    additions: vec![],
                    removals: previous,
                    updates: vec![],
                    row_count: 0,
                    result_hash: view.last_hash.clone(),
                    subquery_items: vec![],
                    auth_id: view.auth_id.clone(),
                    // The view was primed again and came back empty: this IS
                    // its whole membership now.
                    initial: true,
                };
                self.fan_out(delta)
            }
        }
    }

    /// Bring one table in line with the caller's authoritative `(id, rv)`
    /// list, the client-side counterpart of the server's `_00_rv` catch-up.
    ///
    /// Rows the store holds that the list lacks are deleted THROUGH `step`, so
    /// registered views retract them. Rows the list has that the store lacks,
    /// or holds at a lower `_00_rv`, are returned for the caller to ingest;
    /// nothing is fetched here because the bodies live on the caller's side.
    /// Ids may be spelled raw or `table:id`; the returned `fetch` keeps the
    /// caller's spelling.
    pub fn reconcile(&mut self, table: &str, entries: &[(String, i64)]) -> Reconciled {
        let local: HashMap<&str, i64> = entries
            .iter()
            .map(|(id, rv)| (crate::types::raw_id(id), *rv))
            .collect();
        let (fetch, stale): (Vec<String>, Vec<String>) = match self.store.get_collection(table) {
            Some(coll) => {
                let stale = coll
                    .rows
                    .keys()
                    .filter(|id| !local.contains_key(*id))
                    .map(str::to_string)
                    .collect();
                let fetch = entries
                    .iter()
                    .filter(|(id, rv)| match coll.rows.rv_of(crate::types::raw_id(id)) {
                        Some(stored) => stored < *rv,
                        None => true,
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                (fetch, stale)
            }
            None => (entries.iter().map(|(id, _)| id.clone()).collect(), Vec::new()),
        };
        let deleted = stale.len();
        let deltas = if stale.is_empty() {
            Vec::new()
        } else {
            let changes = stale
                .into_iter()
                .map(|id| Change::delete(table, &id))
                .collect();
            self.step(ChangeSet { changes })
        };
        Reconciled {
            fetch,
            deleted,
            deltas,
        }
    }

    /// Rebuild every table's row bytes without dead space (and re-projected,
    /// when projection is on). Returns the bytes that were dead beforehand.
    /// Holds each table decoded while it rebuilds, so call it from a
    /// checkpoint or idle timer, not from an ingest.
    pub fn compact(&mut self) -> u64 {
        let mut reclaimed = 0;
        for coll in self.store.collections.values_mut() {
            reclaimed += coll.rows.dead_bytes();
            coll.compact();
        }
        reclaimed
    }

    /// Bytes orphaned by updates and deletes across every table.
    pub fn dead_bytes(&self) -> u64 {
        self.store.collections.values().map(|c| c.rows.dead_bytes()).sum()
    }

    /// Bytes referenced by live rows across every table.
    pub fn live_bytes(&self) -> u64 {
        self.store.collections.values().map(|c| c.rows.live_bytes()).sum()
    }

    /// Turn projection on or off. On: every collection keeps only the fields
    /// the registered plans evaluate (recomputed on each registration). Off:
    /// whole bodies. Rows already stored are not rewritten either way until
    /// the next write of each row or a [`Self::compact`].
    pub fn set_projection(&mut self, enabled: bool) {
        self.projection = enabled;
        if enabled {
            self.refresh_retained_fields();
        } else {
            for coll in self.store.collections.values_mut() {
                coll.retained = None;
            }
        }
    }

    pub fn projection(&self) -> bool {
        self.projection
    }

    /// Root fields per table that the registered plans evaluate.
    fn evaluated_fields(&self) -> HashMap<String, std::collections::BTreeSet<String>> {
        let mut out: HashMap<String, std::collections::BTreeSet<String>> = HashMap::new();
        for view in self.views.values() {
            for (table, field) in view.plan.root.evaluated_field_refs() {
                out.entry(table).or_default().insert(field);
            }
        }
        out
    }

    /// Re-derive each collection's retained set from the registered plans.
    /// No-op unless projection is on.
    fn refresh_retained_fields(&mut self) {
        if !self.projection {
            return;
        }
        let wanted = self.evaluated_fields();
        // A table a plan reads but nothing has written yet still needs its
        // projection in place before the first row lands.
        for table in wanted.keys() {
            self.store.ensure_collection(table);
        }
        for (name, coll) in self.store.collections.iter_mut() {
            coll.retained = Some(wanted.get(name).cloned().unwrap_or_default());
        }
    }

    /// Record which fields `root` evaluates that stored rows of its tables
    /// were projected without. Only meaningful with projection on and rows
    /// present: an empty table has nothing to widen.
    fn note_missing_fields(&mut self, root: &OperatorPlan) {
        if !self.projection {
            return;
        }
        for (table, field) in root.evaluated_field_refs() {
            let Some(coll) = self.store.get_collection(&table) else {
                continue;
            };
            if coll.rows.is_empty() {
                continue;
            }
            let held = match &coll.retained {
                Some(kept) => kept.contains(&field) || crate::circuit::store::ALWAYS_RETAINED.contains(&field.as_str()),
                None => true,
            };
            if !held {
                self.missing_fields.entry(table).or_default().insert(field);
            }
        }
    }

    /// Drain the fields noted by the registrations since the last call.
    pub fn take_missing_fields(&mut self) -> BTreeMap<String, std::collections::BTreeSet<String>> {
        std::mem::take(&mut self.missing_fields)
    }

    /// Rough byte estimate for a serialized snapshot, used only to size the
    /// output buffer. Deliberately cheap: it must not walk every row, or
    /// sizing the buffer would cost more than the reallocation it avoids.
    fn estimated_snapshot_bytes(&self) -> usize {
        // ~200 bytes of JSON per row is a mid-range guess for application data;
        // being wrong just means one more realloc.
        const BYTES_PER_ROW_GUESS: usize = 200;
        let rows: usize = self.store.collections.values().map(|c| c.rows.len()).sum();
        rows.saturating_mul(BYTES_PER_ROW_GUESS).max(64 * 1024)
    }

    /// Restore a circuit from a JSON string.
    ///
    /// Rebuilds operator DAGs from the stored query plans and
    /// restores view caches to their saved state.
    pub fn restore(json: &str) -> serde_json::Result<Self> {
        let state: CircuitState = serde_json::from_str(json)?;

        let mut circuit = Self {
            store: state.store,
            graphs: HashMap::new(),
            views: HashMap::new(),
            dependency_map: HashMap::new(),
            merge_index: HashMap::new(),
            subscribers: HashMap::new(),
            detached_owners: std::collections::HashSet::new(),
            merge_views: false,
            monotonic_row_versions: false,
            rv_floor: 0,
            synthesized_row_versions: 0,
            synthesized_row_versions_missing: 0,
            made_up_row_versions: Vec::new(),
            permissions: HashMap::new(),
            // Re-seeded from INFO FOR DB / INFO FOR TABLE after restore, same as
            // `permissions` (none of the three is part of the serialized snapshot).
            link_targets: HashMap::new(),
            opaque_fields: HashMap::new(),
            columns: HashMap::new(),
            projection: false,
            missing_fields: BTreeMap::new(),
            index_defs: HashMap::new(),
            index_idle_release: index_idle_release_default(),
            warm_indexes: Default::default(),
        };

        for qs in state.queries {
            // Snapshots written before ids were canonicalised hold the
            // `_00_query:<hash>` spelling for anything a live client had
            // registered. Re-key on the way in, or a restored view stays
            // invisible to the sweep and to the client that owns it.
            let mut qs = qs;
            qs.plan.id = crate::canonical_query_id(&qs.plan.id);
            let query_id = qs.plan.id.clone();
            let referenced_tables = qs.plan.root.referenced_tables();
            let params_sv = qs.params.map(Sp00kyValue::from);

            // Rebuild the operator DAG from the plan
            let graph = Graph::from_plan(&qs.plan.root);

            // Restore view state
            let mut view = View::new(
                query_id.clone(),
                qs.plan,
                qs.format,
                params_sv,
                referenced_tables.clone(),
                qs.auth_id,
            );
            view.cache = qs.cache;
            view.last_hash = qs.last_hash;
            view.content_generation = qs.content_generation;
            view.subquery_cache = qs.subquery_cache;

            circuit.graphs.insert(query_id.clone(), graph);
            circuit.views.insert(query_id.clone(), view);

            // Rebuild dependency map
            for table in &referenced_tables {
                circuit
                    .dependency_map
                    .entry(table.clone())
                    .or_default()
                    .push(query_id.clone());
            }

            // Rebuild the merge bookkeeping. Without this a restart silently
            // un-merges: the subscribers vanish (they own no view of their own,
            // so nothing else in the snapshot mentions them) and every one of
            // them stops receiving deltas while its `_00_query` row and
            // heartbeat carry on as if it were live.
            if !qs.subscribers.is_empty() {
                circuit.subscribers.insert(
                    query_id.clone(),
                    qs.subscribers
                        .into_iter()
                        .map(|s| Subscriber {
                            query_id: crate::canonical_query_id(&s.query_id),
                            auth_id: s.auth_id,
                        })
                        .collect(),
                );
            }
            if qs.detached {
                circuit.detached_owners.insert(query_id.clone());
            }
            if !qs.merge_key.is_empty() {
                circuit.merge_index.insert(qs.merge_key, query_id.clone());
            }
        }

        // The accumulators are `#[serde(skip)]`: seed them from the restored
        // rows here, so no caller has to remember to.
        circuit.reseed_catchup_hashes();
        Ok(circuit)
    }

    // --- Accessor methods ---

    /// Number of registered views.
    /// The query id owning the graph for `merge_key`, if one is registered.
    ///
    /// `None` means this computation is not resident and the caller must take
    /// the cold path. Returns the owner even if it has no subscribers yet.
    pub fn owner_for_merge_key(&self, merge_key: &str) -> Option<&str> {
        self.merge_index.get(merge_key).map(|s| s.as_str())
    }

    /// Whether this circuit may share one graph between registrations that
    /// compute the same thing. See the field docs for why it is not snapshotted.
    pub fn merge_views(&self) -> bool {
        self.merge_views
    }

    /// Apply the shell's `SPKY_SSP_MERGE_VIEWS` setting. Must be re-applied
    /// after every `Circuit::new` / `Circuit::restore`, since neither carries
    /// configuration.
    pub fn set_merge_views(&mut self, enabled: bool) {
        self.merge_views = enabled;
    }

    /// Whether Create/Update bodies get a row-version floor (`floor_row_version`).
    pub fn monotonic_row_versions(&self) -> bool {
        self.monotonic_row_versions
    }

    /// Turn the row-version floor on or off. Configuration, like
    /// `set_merge_views`: re-apply after every `Circuit::new` / `Circuit::restore`.
    pub fn set_monotonic_row_versions(&mut self, enabled: bool) {
        self.monotonic_row_versions = enabled;
    }

    /// How many `_00_rv` values the floor has synthesized so far. Monotonic
    /// over the circuit's lifetime; the shell diffs it around a step.
    pub fn synthesized_row_versions(&self) -> u64 {
        self.synthesized_row_versions
    }

    /// Subset of [`Self::synthesized_row_versions`] where the ingested body
    /// carried no `_00_rv` at all, i.e. the DB-side stamp produced nothing.
    /// A non-zero count here is what points at `_00_version`; a zero one says
    /// the stamp is working and the versions merely failed to advance.
    pub fn synthesized_row_versions_missing(&self) -> u64 {
        self.synthesized_row_versions_missing
    }

    /// The made-up versions a stored row carries now, since the last call.
    ///
    /// The shell raises the ledger (`_00_version`) to them. Without that the
    /// two counts stay apart for good: the ledger goes on from its own number,
    /// every later write of the row arrives below the stored one and gets a
    /// made-up version again, and a client that checks what it holds against
    /// the ledger takes each of its own writes for a conflict. A circuit
    /// rebuilt from the ledger would then number the row far lower than
    /// clients hold it, and they would ignore its changes.
    ///
    /// A replayed body that changed nothing landed nowhere, so its version is
    /// left out.
    pub fn take_made_up_row_versions(&mut self) -> Vec<(String, i64)> {
        let made_up = std::mem::take(&mut self.made_up_row_versions);
        made_up
            .into_iter()
            .filter(|(id, version)| {
                id.split_once(':').is_some_and(|(table, raw)| {
                    self.store
                        .collections
                        .get(table)
                        .is_some_and(|coll| coll.rows.rv_of(raw) == Some(*version))
                })
            })
            .collect()
    }

    /// Stamp `data` with a version subscribers will act on.
    ///
    /// `_00_rv` is the one thing a subscribed client compares against its local
    /// copy (`local < remote` → refetch). The DB-side mutation event stamps it
    /// from `_00_version`; when that lookup comes back NONE the body arrives
    /// with no version, the row is published at 1, and every peer holding it at
    /// >= 1 keeps its stale copy for good. Measured on whitepawn: a partially
    /// built unique index on `_00_version.record_id` (interrupted `DEFINE INDEX
    /// OVERWRITE` rebuilds, see
    /// docs/surrealdb-bugs/unique-index-partial-after-overwrite-rebuild.md) did
    /// that to a third of all rows, and two chat clients each kept rendering
    /// their own last write. A version that does not advance past the stored
    /// one has the same effect.
    ///
    /// So for a row already in the store, a missing or non-advancing version
    /// becomes `max(stored, floor) + 1`, where the floor is the highest version
    /// this circuit has seen or issued: above anything a peer can hold that
    /// came from this server. A row not yet in the store keeps its body as-is
    /// (nobody holds it), and `Merge` is left alone by the caller: it widens a
    /// projected row with fields the store dropped, not a change anyone needs
    /// to refetch. A body whose content matches what is stored still lands
    /// nowhere (`Collection::apply` compares digests with `_00_rv` stripped),
    /// so a replayed event never publishes a bump.
    fn floor_row_version(&mut self, table: &str, id: &str, mut data: Sp00kyValue) -> Sp00kyValue {
        let incoming = match data.get("_00_rv") {
            Some(Sp00kyValue::Int(v)) if *v > 0 => Some(*v),
            _ => None,
        };
        if let Some(v) = incoming {
            self.rv_floor = self.rv_floor.max(v);
        }
        let raw = raw_id(id);
        let stored = match self.store.collections.get(table) {
            Some(coll) if coll.rows.contains_key(raw) => coll.rows.rv_of(raw),
            _ => return data,
        };
        match (incoming, stored) {
            (Some(v), Some(s)) if v > s => return data,
            (Some(_), None) => return data,
            _ => {}
        }
        if self.rv_floor == 0 {
            let seen = self.max_row_versions().into_values().max().unwrap_or(0);
            self.rv_floor = seen.max(0);
        }
        let next = self.rv_floor.max(stored.unwrap_or(0)) + 1;
        self.rv_floor = next;
        self.synthesized_row_versions += 1;
        if incoming.is_none() {
            self.synthesized_row_versions_missing += 1;
        }
        if self.made_up_row_versions.len() < MAX_MADE_UP_ROW_VERSIONS {
            self.made_up_row_versions.push((format!("{table}:{raw}"), next));
        }
        if let Sp00kyValue::Object(map) = &mut data {
            map.insert("_00_rv".to_string(), Sp00kyValue::Int(next));
        }
        data
    }

    /// Claim `merge_key` for `query_id`, so later registrations of the same
    /// computation attach to it instead of building a second graph.
    ///
    /// Call this ONLY after the graph exists (i.e. after `add_query_*`), and
    /// only when merging is enabled: an entry here with no graph behind it
    /// would send every later registration down the attach path to nowhere.
    pub fn claim_merge_key(&mut self, merge_key: String, query_id: String) {
        self.merge_index
            .insert(merge_key, crate::canonical_query_id(&query_id));
    }

    /// Attach `query_id` to `owner`'s graph and return the delta that
    /// publishes the CURRENT membership to the new subscriber.
    ///
    /// The joiner needs a full snapshot rather than the next incremental delta,
    /// because its `_00_list_ref` rows do not exist yet. Everything in the
    /// returned delta is read from the owner's already-computed view, so this
    /// costs a clone rather than a re-evaluation, which is the entire point of
    /// merging.
    ///
    /// Idempotent: re-attaching an existing subscriber refreshes nothing and
    /// returns the snapshot again, which is safe because edge writes are
    /// `RELATE`/`UPDATE` on a deterministic key.
    pub fn attach_subscriber(
        &mut self,
        owner: &str,
        query_id: String,
        auth_id: String,
    ) -> Option<ViewDelta> {
        let owner = crate::canonical_query_id(owner);
        let query_id = crate::canonical_query_id(&query_id);
        let delta = self.snapshot_delta_from(&owner, query_id.clone(), auth_id.clone())?;

        let subs = self.subscribers.entry(owner).or_default();
        if !subs.iter().any(|s| s.query_id == query_id) {
            subs.push(Subscriber { query_id, auth_id });
        }

        Some(delta)
    }

    /// Build a full-membership [`ViewDelta`] for `query_id` out of `source`'s
    /// already-computed view, without touching the graph.
    ///
    /// This is the "publish what this view currently holds" primitive, and it
    /// has two callers by design:
    ///
    /// - [`Circuit::attach_subscriber`], where `source` is another
    ///   registration's graph and the joiner needs a snapshot because its
    ///   `_00_list_ref` rows do not exist yet;
    /// - the SSP's re-registration repair path, where `source` IS `query_id`
    ///   and the rows have gone missing underneath a still-live view (a TTL
    ///   sweep that released the row while another holder kept the graph).
    ///
    /// Both read the cache rather than re-evaluating, so a republish costs a
    /// clone. Crucially it does NOT go through `add_query_with_auth`: that
    /// would `views.insert` over the live view, discard its cache and subquery
    /// state, and push the id onto the dependency map a second time so every
    /// later ingest stepped the graph twice.
    ///
    /// `None` when `source` has no view, including after canonicalization.
    pub fn snapshot_delta_from(
        &self,
        source: &str,
        query_id: String,
        auth_id: String,
    ) -> Option<ViewDelta> {
        let view = self.get_view(source)?;

        let additions: Vec<String> = view.cache.keys().map(|k| k.to_string()).collect();
        let subquery_items: Vec<SubqueryDeltaItem> = view
            .subquery_cache
            .iter()
            .map(|(child, (parent, alias))| SubqueryDeltaItem {
                id: child.to_string(),
                parent_key: parent.to_string(),
                alias: alias.clone(),
                op: SubqueryOp::Add,
            })
            .collect();

        Some(ViewDelta {
            query_id: crate::canonical_query_id(&query_id),
            row_count: additions.len(),
            additions,
            removals: vec![],
            updates: vec![],
            result_hash: view.last_hash.clone(),
            subquery_items,
            auth_id,
            initial: true,
        })
    }

    /// Full current membership of `query_id`'s own view, stamped for itself.
    /// See [`Circuit::snapshot_delta_from`].
    pub fn snapshot_delta(&self, query_id: &str, auth_id: String) -> Option<ViewDelta> {
        self.snapshot_delta_from(query_id, query_id.to_string(), auth_id)
    }

    /// Full membership for an operator graph and its active subscribers.
    pub fn snapshot_deltas_for_view(&self, query_id: &str) -> Vec<ViewDelta> {
        let Some(view) = self.get_view(query_id) else { return vec![] };
        self.snapshot_delta(query_id, view.auth_id.clone())
            .map(|delta| self.fan_out(delta)).unwrap_or_default()
    }

    /// Subscribers sharing `owner`'s graph, excluding the owner itself.
    pub fn subscribers_of(&self, owner: &str) -> &[Subscriber] {
        self.subscribers.get(owner).map(|v| v.as_slice()).unwrap_or(&[])
    }

    /// Whether `query_id` is already registered, as `(graph, auth_id)`: the
    /// graph it reads (its own for an owner, the owner's for a merged
    /// subscriber) and the identity it registered with. `None` for an unknown
    /// id.
    ///
    /// This, not [`Circuit::get_view`], answers "is this a re-registration?".
    /// `get_view` sees only graph owners, so a merged subscriber registering
    /// again (clients do this routinely) looked brand new: it re-attached,
    /// bumped its publication epoch (dropping the snapshot still queued for
    /// it), queued another full snapshot and reset its row to `materializing`.
    /// Under load the client re-registered faster than those snapshots could
    /// land, and the same views looped every second or two (whitepawn,
    /// 2026-09-16).
    ///
    /// A detached owner still counts as registered, as it did through
    /// `get_view`: the cold path would `views.insert` over its live graph.
    pub fn registration(&self, query_id: &str) -> Option<(String, String)> {
        let key = crate::canonical_query_id(query_id);
        if let Some(view) = self.views.get(&key) {
            return Some((key, view.auth_id.clone()));
        }
        self.subscribers.iter().find_map(|(owner, subs)| {
            subs.iter()
                .find(|s| s.query_id == key)
                .map(|s| (owner.clone(), s.auth_id.clone()))
        })
    }

    /// Whether this registration still receives publications, including holders
    /// of merged graphs and excluding a detached owner whose graph is retained.
    pub fn is_registered(&self, query_id: &str) -> bool {
        let key = crate::canonical_query_id(query_id);
        (self.views.contains_key(&key) && !self.detached_owners.contains(&key))
            || self.owner_of(&key).is_some()
    }

    /// Owner whose graph `query_id` is attached to, if it is a subscriber.
    fn owner_of(&self, query_id: &str) -> Option<String> {
        self.subscribers
            .iter()
            .find(|(_, subs)| subs.iter().any(|s| s.query_id == query_id))
            .map(|(owner, _)| owner.clone())
    }

    /// Release one registration's claim on a shared graph.
    ///
    /// Returns `true` when this was the LAST holder and the graph was actually
    /// removed, so callers can keep `view_count` and teardown side effects in
    /// step. Returns `false` when others still depend on it.
    ///
    /// This is what makes merging safe to enable. Without it both teardown
    /// paths (`/view/unregister` and the TTL sweep) call `remove_query`
    /// unconditionally, so the first tab to leave would destroy a graph its
    /// siblings are still reading and their lists would go blank.
    ///
    /// An OWNER that leaves does not drop the graph while subscribers remain;
    /// it is marked detached so it stops receiving deltas of its own (its
    /// `_00_query` row is gone, so edges pointed at it would dangle) while its
    /// graph keeps serving everyone else.
    pub fn detach_subscriber(&mut self, query_id: &str) -> bool {
        let query_id = &crate::canonical_query_id(query_id);
        if let Some(owner) = self.owner_of(query_id) {
            if let Some(subs) = self.subscribers.get_mut(&owner) {
                subs.retain(|s| s.query_id != *query_id);
            }
            return self.drop_graph_if_unused(&owner);
        }

        if self.views.contains_key(query_id) {
            self.detached_owners.insert(query_id.to_string());
            return self.drop_graph_if_unused(query_id);
        }

        false
    }

    /// Remove `owner`'s graph once nothing holds it: the owner itself has
    /// detached AND no subscribers remain.
    fn drop_graph_if_unused(&mut self, owner: &str) -> bool {
        let has_subscribers = self
            .subscribers
            .get(owner)
            .map(|s| !s.is_empty())
            .unwrap_or(false);
        if has_subscribers || !self.detached_owners.contains(owner) {
            return false;
        }
        self.remove_query(owner);
        self.subscribers.remove(owner);
        self.detached_owners.remove(owner);
        // Drop the merge-key claim too, or the next registration of this
        // computation attaches to a graph that no longer exists.
        self.merge_index.retain(|_, v| v != owner);
        true
    }

    /// Number of distinct operator graphs. Diverges from `view_count` only
    /// while merging is enabled, and the gap IS the memory saved.
    pub fn graph_count(&self) -> usize {
        self.graphs.len()
    }

    /// Registrations attached to someone else's graph. `graph_count +
    /// subscriber_count` is the number of live registrations, so the gap
    /// against `graph_count` is the sharing actually achieved.
    pub fn subscriber_count(&self) -> usize {
        self.subscribers.values().map(|s| s.len()).sum()
    }

    /// Re-point one computed delta at every subscriber sharing the graph.
    ///
    /// A delta's content is a property of the computation, so subscribers differ
    /// only in `query_id` and `auth_id`. Fanning out HERE rather than in the edge
    /// batcher keeps `build_edge_batch` untouched and, more importantly, covers
    /// the shells that bypass batching entirely (`ssp-cf`, `ssp-portable` drop
    /// the edge receiver and write inline).
    fn fan_out(&self, delta: ViewDelta) -> Vec<ViewDelta> {
        let detached = self.detached_owners.contains(&delta.query_id);
        let subs = match self.subscribers.get(&delta.query_id) {
            Some(s) if !s.is_empty() => s,
            // Not shared: unchanged behaviour, unless the owner itself is gone
            // and we are only keeping the graph alive for nobody (transient,
            // `drop_graph_if_unused` removes it).
            _ => return if detached { vec![] } else { vec![delta] },
        };
        let mut out = Vec::with_capacity(subs.len() + 1);
        for s in subs {
            out.push(ViewDelta {
                query_id: s.query_id.clone(),
                auth_id: s.auth_id.clone(),
                ..delta.clone()
            });
        }
        // A detached owner has no `_00_query` row left to hang edges off.
        if !detached {
            out.push(delta);
        }
        out
    }

    pub fn view_count(&self) -> usize {
        self.views.len()
    }

    /// IDs of all registered views.
    pub fn view_ids(&self) -> Vec<String> {
        self.views.keys().cloned().collect()
    }

    /// Whether any registration (a view, detached or not, or a merged
    /// subscriber) belongs to an identity `owned_by` accepts. Allocation-free,
    /// for a check made under the SSP's publication gate.
    pub fn any_registration_of(&self, owned_by: impl Fn(&str) -> bool) -> bool {
        self.views.values().any(|v| owned_by(&v.auth_id))
            || self.subscribers.values().flatten().any(|s| owned_by(&s.auth_id))
    }

    /// Every registration that receives publications, owners and merged
    /// subscribers alike, by canonical id (`<hash>`, the form `ViewDelta`
    /// carries). A detached owner is not listed: it publishes nothing.
    pub fn registration_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .views
            .keys()
            .filter(|id| !self.detached_owners.contains(*id))
            .cloned()
            .collect();
        ids.extend(self.subscribers.values().flatten().map(|s| s.query_id.clone()));
        ids
    }

    /// Registration id -> digest of what its edges hold, for every
    /// registration (see [`Self::registration_ids`]).
    ///
    /// Built for a blue/green handover: the outgoing SSP reports these once
    /// its publication queue is drained, and its successor republishes only
    /// the registrations whose digest it does not reproduce. Two processes
    /// must therefore agree on it exactly when their edges would agree, so it
    /// is NOT `View::last_hash`: that one folds in `content_generation`, a
    /// per-process counter, and hashes with `DefaultHasher`, which is not
    /// stable across toolchains, and it leaves out row versions, so a member
    /// row updated in the handover window would compare equal while the
    /// edge still carries the old version.
    ///
    /// What goes in is exactly what a full publish writes for the
    /// registration: the `_00_list_ref*` routing identity, each member row
    /// with its version, and each subquery child with its parent, alias and
    /// version. Order independent (sorted before hashing), blake3.
    pub fn membership_digests(&self) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        for (owner, view) in &self.views {
            let membership = self.membership_hash(view);
            if !self.detached_owners.contains(owner) {
                out.insert(owner.clone(), Self::registration_digest(&membership, &view.auth_id));
            }
            for sub in self.subscribers_of(owner) {
                out.insert(sub.query_id.clone(), Self::registration_digest(&membership, &sub.auth_id));
            }
        }
        out
    }

    fn membership_hash(&self, view: &View) -> [u8; 32] {
        let version = |key: &str| self.store.get_record_version_by_key(key).unwrap_or(1);
        let mut rows: Vec<(&str, i64)> = view.cache.keys().map(|k| (k.as_ref(), version(k.as_ref()))).collect();
        rows.sort_unstable();
        let mut children: Vec<(&str, &str, &str, i64)> = view
            .subquery_cache
            .iter()
            .map(|(child, (parent, alias))| (child.as_ref(), parent.as_ref(), alias.as_str(), version(child.as_ref())))
            .collect();
        children.sort_unstable();

        let mut hasher = blake3::Hasher::new();
        // Length-prefixed fields: no two different inputs share a byte stream.
        let field = |h: &mut blake3::Hasher, s: &str| {
            h.update(&(s.len() as u64).to_le_bytes());
            h.update(s.as_bytes());
        };
        hasher.update(&(rows.len() as u64).to_le_bytes());
        for (key, v) in rows {
            field(&mut hasher, key);
            hasher.update(&v.to_le_bytes());
        }
        hasher.update(&(children.len() as u64).to_le_bytes());
        for (child, parent, alias, v) in children {
            field(&mut hasher, child);
            field(&mut hasher, parent);
            field(&mut hasher, alias);
            hasher.update(&v.to_le_bytes());
        }
        *hasher.finalize().as_bytes()
    }

    fn registration_digest(membership: &[u8; 32], auth_id: &str) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(membership);
        hasher.update(&(auth_id.len() as u64).to_le_bytes());
        hasher.update(auth_id.as_bytes());
        format!("m1:{}", hasher.finalize().to_hex())
    }

    /// Names of all tables in the store.
    pub fn table_names(&self) -> Vec<String> {
        self.store.collections.keys().cloned().collect()
    }

    /// Estimated heap footprint of the circuit, attributed per table and per
    /// view.
    ///
    /// The SSP mirrors every syncable table in RAM for the whole process
    /// lifetime, so this is what decides whether a tenant fits under its
    /// cgroup cap. See [`crate::size`] for why these are estimates and how to
    /// read them (deltas are meaningful; absolutes are indicative).
    ///
    /// Cheap enough to serve from an endpoint — it walks every row once, so
    /// it is O(store), not O(1). Don't call it per-request on a hot path.
    pub fn size_report(&self) -> SizeReport {
        let mut tables: Vec<TableSize> = self
            .store
            .collections
            .iter()
            .map(|(name, coll)| TableSize {
                table: name.clone(),
                rows: coll.rows.len(),
                rows_bytes: coll.rows_bytes(),
                index_bytes: coll.index_bytes(),
                zset_bytes: coll.zset_bytes(),
                live_bytes: coll.rows.live_bytes(),
                dead_bytes: coll.rows.dead_bytes(),
                retained_fields: coll
                    .retained
                    .as_ref()
                    .map(|f| f.iter().cloned().collect()),
                secondary_indexes: coll.built_indexes(),
                secondary_index_bytes: coll.secondary_index_bytes(),
            })
            .collect();
        tables.sort_by(|a, b| b.total_bytes().cmp(&a.total_bytes()));

        let mut views: Vec<ViewSize> = self
            .views
            .iter()
            .map(|(query_id, view)| ViewSize {
                query_id: query_id.clone(),
                auth_id: view.auth_id.clone(),
                cached_records: view.cache.len(),
                view_bytes: view.state_bytes(),
                operator_bytes: self.graphs.get(query_id).map_or(0, |g| g.state_bytes()),
            })
            .collect();
        views.sort_by(|a, b| b.total_bytes().cmp(&a.total_bytes()));

        SizeReport {
            store_bytes: tables.iter().map(TableSize::total_bytes).sum(),
            query_bytes: views.iter().map(ViewSize::total_bytes).sum(),
            tables,
            views,
        }
    }

    /// Per-table row counts in the in-memory store. Used by `/info` and
    /// `spky verify` to compare circuit state against the upstream snapshot.
    pub fn table_record_counts(&self) -> Vec<(String, usize)> {
        let mut out: Vec<_> = self.store.collections
            .iter()
            .map(|(name, coll)| (name.clone(), coll.rows.len()))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// Per-table content hashes in the in-memory store. Bit-identical to
    /// `Replica::compute_table_hashes` on the scheduler side when the
    /// contents agree — used by SSP self-verify (`self_bootstrap`) and
    /// `spky verify` to detect drift.
    /// Fed row by row through [`TableHasher`] rather than collected into a
    /// `Vec<(String, Value)>` first. The old shape held the entire table as a
    /// parsed `Value` tree *plus* a vec of all of them, at roughly six times
    /// the resident cost of the rows themselves — on a million-row table that
    /// is a multi-gigabyte transient inside a 1 GB container, and `/info`
    /// reaches this code on every request. `TableHasher` reduces each record
    /// to its canonical bytes on `add` and produces byte-identical output by
    /// construction, so peak is now one row's tree plus the accumulated bytes.
    ///
    /// [`TableHasher`]: ssp_protocol::snapshot_hash::TableHasher
    pub fn compute_table_hashes(&self) -> BTreeMap<String, String> {
        self.store
            .collections
            .iter()
            .map(|(name, coll)| {
                let mut hasher = ssp_protocol::snapshot_hash::TableHasher::new();
                for (id, val) in coll.rows.iter() {
                    hasher.add(id, serde_json::Value::from(val.to_owned_value()));
                }
                (name.clone(), hasher.finish())
            })
            .collect()
    }

    /// Whether a record is currently present in the store. Used by catch-up to
    /// pick `Create` (new membership) vs `Update` (content-only) when replaying
    /// post-snapshot rows through [`Self::step`].
    pub fn contains(&self, table: &str, id: &str) -> bool {
        self.store
            .collections
            .get(table)
            .map(|c| c.has_row(id))
            .unwrap_or(false)
    }

    /// The row as the store holds it (the last body ingested for it), or
    /// `None`. A standalone SSP tailing the changefeed reads a deleted row's
    /// before-image here, because the feed carries only its id.
    pub fn record(&self, table: &str, id: &str) -> Option<serde_json::Value> {
        let coll = self.store.collections.get(table)?;
        if !coll.has_row(id) {
            return None;
        }
        Some(serde_json::Value::from(coll.get_row(id).to_owned_value()))
    }

    /// The `_00_rv` the store holds for a record, `None` when it holds the
    /// record without one or not at all. Replay compares it with the DB's
    /// current version to skip records the circuit already has.
    pub fn stored_rv(&self, table: &str, id: &str) -> Option<i64> {
        // Ids arrive as `table:key` or bare keys; the row index holds keys.
        self.store.collections.get(table)?.rows.rv_of(crate::types::raw_id(id))
    }

    /// Highest `_00_rv` currently folded into each table's rows (`-1` when a
    /// table has no versioned row). This is the resume-point a `CircuitStore`
    /// snapshot carries: on a warm restart, catch-up loads only rows whose
    /// `_00_rv` exceeds the per-table value here (see `bootstrap::catch_up_from_db`).
    /// Reads the field directly instead of converting each row to a
    /// `serde_json::Value` to pull one integer out of it — that conversion
    /// deep-copied every row body in the store, per checkpoint, to look at 8
    /// bytes.
    ///
    /// Matching `Sp00kyValue::Int` specifically is deliberate: `as_i64` also
    /// accepts a whole-valued `Float`, where the `serde_json` path this
    /// replaces returned `None` for `json!(5.0)`. Accepting more here would
    /// raise the resume point past rows that catch-up still needs to replay,
    /// and a skipped row is silent divergence, not a visible failure.
    pub fn max_row_versions(&self) -> BTreeMap<String, i64> {
        self.store
            .collections
            .iter()
            .map(|(name, coll)| {
                let max = coll.rows.max_rv().unwrap_or(-1);
                (name.clone(), max)
            })
            .collect()
    }

    /// Per-table incremental XOR set-hashes (the `catchup_xor` accumulators),
    /// formatted `x3:`. Compared against the scheduler's reconstructed hash at
    /// the catch-up cut to verify a rejoining SSP — see the scheduler's
    /// `verify_catchup_at_m`. Same table set as `compute_table_hashes`.
    pub fn compute_catchup_hashes(&self) -> BTreeMap<String, String> {
        self.store
            .collections
            .iter()
            .map(|(name, coll)| {
                (
                    name.clone(),
                    ssp_protocol::snapshot_hash::xor_acc_to_hex(&coll.catchup_xor),
                )
            })
            .collect()
    }

    /// Re-seed every collection's catch-up XOR accumulator from its rows. Call
    /// once after bootstrap (which bulk-loads via [`Circuit::load`], bypassing
    /// the per-row `apply_mutation` maintenance); steady-state ingest keeps it
    /// current thereafter.
    pub fn reseed_catchup_hashes(&mut self) {
        for coll in self.store.collections.values_mut() {
            coll.reseed_catchup_xor();
        }
    }

    /// Dependency map: table → [query_ids] for debugging.
    pub fn dependency_map_dump(&self) -> &HashMap<String, Vec<String>> {
        &self.dependency_map
    }

    /// Dump a table's circuit rows as `(raw_id, json)` pairs — the exact values
    /// that feed the catch-up XOR set-hash. The scheduler pulls this on a
    /// persistent catch-up mismatch (`/debug/catchup-rows/:table`) to diff its
    /// reconstructed projection row-by-row against the circuit, so an operator
    /// can see the specific diverging (or missing/extra) row instead of guessing
    /// from a one-sided hash. Returns an empty vec for an unknown table.
    /// Rows come back **sorted by raw id and capped at `limit`**, and the
    /// second tuple element reports whether the table had more.
    ///
    /// Both properties matter to the caller. Unbounded, this materialized the
    /// entire table as owned `Value` trees and then serialized that into a
    /// response body — roughly twice the store, at the exact moment (a
    /// persistent catch-up mismatch) when the SSP is least able to afford it.
    ///
    /// But truncating an *unordered* subset would be worse than the memory
    /// cost: the scheduler diffs this against its own projection to name
    /// missing and extra rows, so an arbitrary omission reads as "row missing
    /// on SSP" and sends an operator chasing a divergence that isn't there.
    /// Sorting makes the returned window a well-defined prefix — every id at
    /// or below the last one returned is authoritative, everything past it is
    /// unknown rather than absent — which is a claim the caller can act on.
    pub fn dump_table_rows(
        &self,
        table: &str,
        limit: usize,
    ) -> (Vec<(String, serde_json::Value)>, bool) {
        let Some(coll) = self.store.collections.get(table) else {
            return (Vec::new(), false);
        };
        let mut ids: Vec<&str> = coll.rows.keys().collect();
        ids.sort_unstable();
        let truncated = ids.len() > limit;
        let rows = ids
            .into_iter()
            .take(limit)
            .map(|id| {
                (
                    id.to_string(),
                    serde_json::Value::from(coll.rows.get(id).to_owned_value()),
                )
            })
            .collect();
        (rows, truncated)
    }
}

impl Default for Circuit {
    fn default() -> Self {
        Self::new()
    }
}

/// Remove `fields` (dotted paths, as the `sp00ky:opaque` markers name them)
/// from a row body.
fn strip_opaque(row: &mut Sp00kyValue, fields: &std::collections::BTreeSet<String>) {
    fn strip(value: &mut Sp00kyValue, path: &[&str]) {
        let Sp00kyValue::Object(map) = value else { return };
        match path {
            [] => {}
            [leaf] => {
                map.remove(*leaf);
            }
            [head, rest @ ..] => {
                if let Some(next) = map.get_mut(*head) {
                    strip(next, rest);
                }
            }
        }
    }
    for field in fields {
        let path: Vec<&str> = field.split('.').collect();
        strip(row, &path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algebra::ZSetOps;
    use crate::operator::plan::{OperatorPlan, OrderSpec, Projection};
    use crate::types::Path;
    use serde_json::json;

    #[test]
    fn index_idle_release_reads_seconds_and_falls_back_to_the_hour() {
        use std::time::Duration;
        assert_eq!(parse_index_idle_release(None), INDEX_IDLE_RELEASE);
        assert_eq!(parse_index_idle_release(Some("43200")), Duration::from_secs(43200));
        assert_eq!(parse_index_idle_release(Some(" 0 ")), Duration::ZERO);
        assert_eq!(parse_index_idle_release(Some("12h")), INDEX_IDLE_RELEASE);
        assert_eq!(parse_index_idle_release(Some("")), INDEX_IDLE_RELEASE);
    }

    fn scan_query(id: &str, table: &str) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Scan {
                table: table.to_string(),
            },
        }
    }

    #[test]
    fn a_row_of_another_table_with_the_same_id_never_enters_a_view() {
        // One row per user, keyed by the user, in two tables, written in one
        // transaction (an event mirrors a template into `library`): the
        // library row passes the template view's filter, and its id is one the
        // template table holds, but it is not a template.
        use crate::operator::predicate::Predicate;

        let row = |table: &str, n: i64| json!({ "id": format!("{table}:u1"), "owner": "user:u1", "n": n });
        let mine = |table: &str| OperatorPlan::Filter {
            input: Box::new(scan_query("", table).root),
            predicate: Predicate::Eq { field: Path::new("owner"), value: json!("user:u1") },
        };
        for indexed in [false, true] {
            let mut circuit = Circuit::new();
            if indexed {
                circuit.set_table_meta(
                    "template",
                    TableMeta {
                        indexes: vec![crate::circuit::index::IndexDef { name: "owner".into(), fields: vec!["owner".into()] }],
                        ..Default::default()
                    },
                );
            }
            circuit.load([
                Record::new("template", "u1", row("template", 1)),
                Record::new("library", "u1", row("library", 1)),
            ]);
            circuit.add_query(QueryPlan { id: "mine".into(), root: mine("template") }, None, None);
            assert_eq!(circuit.view_index_uses("mine").len(), usize::from(indexed));
            circuit.step(ChangeSet {
                changes: vec![
                    Change::update("library", "u1", row("library", 2)),
                    Change::update("template", "u1", row("template", 2)),
                ],
            });
            assert_eq!(circuit.view_keys("mine"), vec!["template:u1"], "indexed: {indexed}");
        }
    }

    #[test]
    fn content_update_moves_a_witness_across_a_filter() {
        // `doc.published = true` lowers to SemiJoin(log, Filter(thread,
        // published)). Publishing is a weight-0 UPDATE of `thread`: the Scan
        // and the Filter emit nothing, so the join used to keep its stale
        // witness set and the rows behind the parent never moved.
        use crate::operator::plan::JoinCondition;
        use crate::operator::predicate::Predicate;

        let published = |flag: bool| {
            ChangeSet { changes: vec![Change::update("thread", "t1", json!({ "id": "thread:t1", "published": flag }))] }
        };
        let pub_thread = OperatorPlan::Filter {
            input: Box::new(scan_query("", "thread").root),
            predicate: Predicate::Eq { field: Path::new("published"), value: json!(true) },
        };
        let link = JoinCondition { left_field: Path::new("doc"), right_field: Path::new("id") };
        let semi = OperatorPlan::SemiJoin {
            left: Box::new(scan_query("", "log").root),
            right: Box::new(pub_thread.clone()),
            on: link.clone(),
        };
        // The permission intersection wrapper puts the link join on the RIGHT
        // of an `id = id` join, so the witness change has to travel a level.
        let nested = OperatorPlan::SemiJoin {
            left: Box::new(scan_query("", "log").root),
            right: Box::new(semi.clone()),
            on: JoinCondition { left_field: Path::new("id"), right_field: Path::new("id") },
        };
        let anti = OperatorPlan::AntiJoin {
            left: Box::new(scan_query("", "log").root),
            right: Box::new(pub_thread),
            on: link,
        };

        // View keys come back in hash order.
        let keys = |c: &Circuit, view: &str| {
            let mut k = c.view_keys(view);
            k.sort();
            k
        };

        let mut circuit = Circuit::new();
        circuit.load([
            Record::new("thread", "t1", json!({ "id": "thread:t1", "published": false })),
            Record::new("log", "r1", json!({ "id": "log:r1", "doc": "thread:t1" })),
            Record::new("log", "r2", json!({ "id": "log:r2", "doc": "thread:t2" })),
        ]);
        for (id, root) in [("semi", semi), ("nested", nested), ("anti", anti)] {
            circuit.add_query(QueryPlan { id: id.into(), root }, None, None);
        }
        assert!(keys(&circuit, "semi").is_empty());
        assert!(keys(&circuit, "nested").is_empty());
        assert_eq!(keys(&circuit, "anti"), vec!["log:r1", "log:r2"]);

        circuit.step(published(true));
        assert_eq!(keys(&circuit, "semi"), vec!["log:r1"]);
        assert_eq!(keys(&circuit, "nested"), vec!["log:r1"]);
        assert_eq!(keys(&circuit, "anti"), vec!["log:r2"]);

        // A content update that keeps the parent admitted changes nothing.
        circuit.step(ChangeSet {
            changes: vec![Change::update("thread", "t1", json!({ "id": "thread:t1", "published": true, "title": "x" }))],
        });
        assert_eq!(keys(&circuit, "nested"), vec!["log:r1"]);

        circuit.step(published(false));
        assert!(keys(&circuit, "semi").is_empty());
        assert!(keys(&circuit, "nested").is_empty());
        assert_eq!(keys(&circuit, "anti"), vec!["log:r1", "log:r2"]);
    }

    #[test]
    fn opaque_fields_never_enter_the_store() {
        let mut circuit = Circuit::new();
        circuit.set_opaque_fields(
            "log",
            ["data".to_string(), "meta.secret".to_string()].into_iter().collect(),
        );
        circuit.step(ChangeSet {
            changes: vec![Change::create(
                "log",
                "r1",
                json!({ "id": "log:r1", "doc": "thread:t1", "data": [1, 2, 3], "meta": { "secret": 1, "kept": 2 } }),
            )],
        });
        let row = circuit.store.get_row_by_key("log:r1");
        assert!(row.get("data").is_missing(), "opaque bytes stripped");
        assert!(row.get("meta").get("secret").is_missing(), "nested opaque path stripped");
        assert!(!row.get("doc").is_missing() && !row.get("meta").get("kept").is_missing());
    }

    #[test]
    fn semi_and_anti_join_follow_witness_field_updates_and_batch_recreation() {
        use crate::operator::plan::JoinCondition;

        let mut circuit = Circuit::new();
        circuit.load([
            Record::new("game", "a", json!({ "group": "first" })),
            Record::new("game", "b", json!({ "group": "second" })),
            Record::new("grant", "w", json!({ "group": "first" })),
        ]);
        let left = Box::new(scan_query("", "game").root);
        let right = Box::new(scan_query("", "grant").root);
        let on = JoinCondition { left_field: Path::new("group"), right_field: Path::new("group") };
        circuit.add_query(QueryPlan {
            id: "semi".into(),
            root: OperatorPlan::SemiJoin { left: left.clone(), right: right.clone(), on: on.clone() },
        }, None, None);
        circuit.add_query(QueryPlan {
            id: "anti".into(),
            root: OperatorPlan::AntiJoin { left, right, on },
        }, None, None);
        assert_eq!(circuit.view_keys("semi"), vec!["game:a"]);
        assert_eq!(circuit.view_keys("anti"), vec!["game:b"]);

        // No membership weight changes, but the same witness now admits b.
        circuit.step(ChangeSet { changes: vec![Change::update("grant", "w", json!({ "group": "second" }))] });
        assert_eq!(circuit.view_keys("semi"), vec!["game:b"]);
        assert_eq!(circuit.view_keys("anti"), vec!["game:a"]);

        // The pair cancels to a zero table delta, with a different join key.
        circuit.step(ChangeSet { changes: vec![
            Change::delete("grant", "w"),
            Change::create("grant", "w", json!({ "group": "first" })),
        ] });
        assert_eq!(circuit.view_keys("semi"), vec!["game:a"]);
        assert_eq!(circuit.view_keys("anti"), vec!["game:b"]);
    }

    /// `compute_table_hashes` streams rows through `TableHasher` instead of
    /// collecting the whole table into a `Vec<(String, Value)>` for
    /// `hash_table`. The scheduler compares these hashes against its own and
    /// the SSP `exit(2)`s on mismatch, so the two must agree byte for byte.
    #[test]
    fn streamed_table_hash_matches_hash_table() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        for i in 0..64 {
            circuit.store.apply_change(&Change::create(
                "thread",
                &format!("t{i}"),
                json!({
                    "title": format!("title {i}"),
                    "score": i,
                    // Exercise the paths `hash_table` normalizes away: reserved
                    // keys and null-valued keys are both stripped before hashing.
                    "_00_rv": i,
                    "archived_at": serde_json::Value::Null,
                    "nested": { "b": 2, "a": 1 },
                }),
            ));
        }

        let coll = circuit.store.get_collection("thread").unwrap();
        let pairs: Vec<(String, serde_json::Value)> = coll
            .rows
            .iter()
            .map(|(id, val)| (id.to_string(), serde_json::Value::from(val.to_owned_value())))
            .collect();
        let expected = ssp_protocol::snapshot_hash::hash_table(pairs);

        assert_eq!(circuit.compute_table_hashes()["thread"], expected);
    }

    #[test]
    fn empty_table_hash_matches_hash_table() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        assert_eq!(
            circuit.compute_table_hashes()["thread"],
            ssp_protocol::snapshot_hash::empty_table_hash()
        );
    }

    /// `max_row_versions` reads `_00_rv` straight off the stored value now
    /// rather than converting each row to `serde_json::Value`. It must keep
    /// accepting *only* integers: `Sp00kyValue::as_i64` would also take a
    /// whole-valued `Float`, but the `serde_json` path it replaces returned
    /// `None` for `json!(5.0)`. Accepting more would raise the resume point
    /// past rows catch-up still has to replay, and a skipped row diverges
    /// silently.
    #[test]
    fn max_row_versions_counts_ints_only() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        circuit
            .store
            .apply_change(&Change::create("thread", "a", json!({ "_00_rv": 7 })));
        // A float, a string, and a missing field must all be ignored.
        circuit
            .store
            .apply_change(&Change::create("thread", "b", json!({ "_00_rv": 99.5 })));
        circuit
            .store
            .apply_change(&Change::create("thread", "c", json!({ "_00_rv": "42" })));
        circuit
            .store
            .apply_change(&Change::create("thread", "d", json!({ "title": "no rv" })));

        assert_eq!(circuit.max_row_versions()["thread"], 7);
    }

    #[test]
    fn max_row_versions_defaults_to_minus_one_without_versioned_rows() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        circuit
            .store
            .apply_change(&Change::create("thread", "a", json!({ "title": "x" })));
        assert_eq!(circuit.max_row_versions()["thread"], -1);
    }

    /// `save` now serializes through a borrowed `CircuitStateRef` rather than
    /// cloning the whole store. The snapshot format has to be unchanged, or
    /// every warm restart falls back to a full rebuild.
    #[test]
    fn save_through_borrowed_state_restores_identically() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        for i in 0..8 {
            circuit.store.apply_change(&Change::create(
                "thread",
                &format!("t{i}"),
                json!({ "title": format!("t{i}"), "score": i, "_00_rv": i }),
            ));
        }
        // Params exercise the one field `CircuitStateRef` still converts
        // rather than borrows.
        circuit.add_query(
            scan_query("q1", "thread"),
            Some(json!({ "auth": { "id": "user:abc" } })),
            None,
        );

        let blob = circuit.save().unwrap();
        let restored = Circuit::restore(&blob).unwrap();

        assert_eq!(
            restored.compute_table_hashes(),
            circuit.compute_table_hashes(),
            "restored store must hash identically"
        );
        assert_eq!(restored.max_row_versions(), circuit.max_row_versions());
        assert_eq!(restored.view_count(), circuit.view_count());

        // `catchup_xor` is `#[serde(skip)]`; `restore` re-seeds it from the
        // rows itself, so no caller has to remember to. A restore that kept
        // a zero accumulator would fail the scheduler's catch-up verification.
        assert_eq!(
            restored.compute_catchup_hashes(),
            circuit.compute_catchup_hashes(),
            "restore must re-seed the skipped accumulator"
        );

        // A second round trip must be a fixed point *in content*. Not in
        // bytes: the store is `HashMap`-backed, so JSON key order differs
        // between two circuits holding identical data. The snapshot has never
        // been byte-stable and `restore` does not need it to be — but that
        // also means a snapshot cannot be content-addressed by hashing it.
        let twice = Circuit::restore(&restored.save().unwrap()).unwrap();
        assert_eq!(twice.compute_table_hashes(), circuit.compute_table_hashes());
        assert_eq!(twice.view_count(), circuit.view_count());
    }

    /// A snapshot must carry the merge bookkeeping, not just the views.
    ///
    /// Subscribers own no view of their own — that IS the memory saving — so
    /// nothing else in the snapshot mentions them. Dropping them on restore
    /// would silently un-merge the tenant: each subscriber's `_00_query` row
    /// and heartbeat carry on looking healthy while it never receives another
    /// delta, which reads as a list frozen at whatever it held before the
    /// restart.
    #[test]
    fn a_snapshot_carries_subscribers_the_merge_claim_and_detachment() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        circuit
            .store
            .apply_change(&Change::create("thread", "t1", json!({ "title": "a" })));

        circuit.add_query(scan_query("owner", "thread"), None, None);
        circuit.claim_merge_key("mk1:deadbeef".to_string(), "owner".to_string());
        // Two joiners, one of which arrives spelled with its table prefix.
        circuit.attach_subscriber("owner", "sub1".to_string(), "user:alice".to_string());
        circuit.attach_subscriber(
            "owner",
            "_00_query:sub2".to_string(),
            "user:bob".to_string(),
        );

        let restored = Circuit::restore(&circuit.save().unwrap()).unwrap();

        assert_eq!(
            restored.subscribers_of("owner"),
            &[
                Subscriber { query_id: "sub1".into(), auth_id: "user:alice".into() },
                Subscriber { query_id: "sub2".into(), auth_id: "user:bob".into() },
            ],
            "subscribers restore, canonicalised"
        );
        assert_eq!(
            restored.owner_for_merge_key("mk1:deadbeef"),
            Some("owner"),
            "the claim restores, so a later registration of the same \
             computation still attaches instead of building a second graph"
        );
        // Merging is configuration, not state: a restore must not resurrect
        // whatever the snapshot was written under.
        assert!(!restored.merge_views(), "policy is re-applied by the shell");

        // A delta still reaches all three.
        let mut restored = restored;
        let ids: Vec<String> = restored
            .step(ChangeSet {
                changes: vec![Change::create("thread", "t2", json!({ "title": "b" }))],
            })
            .into_iter()
            .map(|d| d.query_id)
            .collect();
        assert_eq!(ids.len(), 3, "owner + 2 subscribers, got {ids:?}");
        for want in ["owner", "sub1", "sub2"] {
            assert!(ids.iter().any(|id| id == want), "{want} missing from {ids:?}");
        }
    }

    /// A merged subscriber registering again is a re-registration, not a new
    /// view: `registration` finds it under its owner's graph with its own
    /// identity, in either id spelling.
    #[test]
    fn registration_finds_owners_and_merged_subscribers() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        circuit.add_query_with_auth(scan_query("owner", "thread"), None, None, "user:alice".into());
        circuit.attach_subscriber("owner", "sub1".to_string(), "user:bob".to_string());

        assert!(circuit.get_view("sub1").is_none(), "a subscriber owns no view of its own");
        assert_eq!(
            circuit.registration("sub1"),
            Some(("owner".to_string(), "user:bob".to_string()))
        );
        assert_eq!(
            circuit.registration("_00_query:sub1"),
            Some(("owner".to_string(), "user:bob".to_string()))
        );
        assert_eq!(
            circuit.registration("owner"),
            Some(("owner".to_string(), "user:alice".to_string()))
        );
        assert_eq!(circuit.registration("stranger"), None);

        // A detached owner still holds its graph, so it still counts.
        assert!(!circuit.detach_subscriber("owner"));
        assert!(circuit.registration("owner").is_some());
        // A subscriber that left does not.
        circuit.detach_subscriber("sub1");
        assert_eq!(circuit.registration("sub1"), None);
    }

    /// A detached owner keeps its graph serving subscribers but must not
    /// resume publishing to its own deleted `_00_query` row after a restart.
    #[test]
    fn a_snapshot_keeps_a_detached_owner_detached() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        circuit.add_query(scan_query("owner", "thread"), None, None);
        circuit.attach_subscriber("owner", "sub1".to_string(), "user:alice".to_string());
        // The owner's own row went away; the graph stays for sub1.
        assert!(!circuit.detach_subscriber("owner"), "graph outlives its owner");

        let mut restored = Circuit::restore(&circuit.save().unwrap()).unwrap();

        let ids: Vec<String> = restored
            .step(ChangeSet {
                changes: vec![Change::create("thread", "t1", json!({ "title": "a" }))],
            })
            .into_iter()
            .map(|d| d.query_id)
            .collect();
        assert_eq!(ids, vec!["sub1".to_string()], "owner must stay detached");
    }

    /// A snapshot written before the flat row encoding must still restore.
    ///
    /// The rows are stored as flat bytes in memory but serialize to the shape
    /// the old `HashMap<String, Sp00kyValue>` produced, so the encoding never
    /// reaches disk and no snapshot migration is needed.
    #[test]
    fn restores_a_snapshot_written_before_the_flat_encoding() {
        // Captured from the pre-flat-encoding serializer: rows are externally
        // tagged `Sp00kyValue`, and `catchup_xor`/`scratch` were already skipped.
        let legacy = r#"{
            "store": {
                "collections": {
                    "thread": {
                        "name": "thread",
                        "zset": { "thread:t0": 1, "thread:t1": 1 },
                        "rows": {
                            "t0": {"Object":{"title":{"Str":"first"},"_00_rv":{"Int":1}}},
                            "t1": {"Object":{"title":{"Str":"second"},"_00_rv":{"Int":4}}}
                        }
                    }
                }
            },
            "queries": []
        }"#;

        let mut circuit = Circuit::restore(legacy).expect("legacy snapshot must restore");
        assert_eq!(circuit.table_record_counts(), vec![("thread".into(), 2)]);
        assert_eq!(
            circuit.store.get_row_by_key("thread:t0").get("title").as_str(),
            Some("first")
        );
        // `_00_rv` was lifted into the record header on load, not left behind.
        assert_eq!(circuit.max_row_versions()["thread"], 4);

        // The restored rows must hash the same as if they had been ingested.
        let mut fresh = Circuit::new();
        fresh.store.ensure_collection("thread");
        fresh.store.apply_change(&Change::create(
            "thread",
            "t0",
            json!({ "title": "first", "_00_rv": 1 }),
        ));
        fresh.store.apply_change(&Change::create(
            "thread",
            "t1",
            json!({ "title": "second", "_00_rv": 4 }),
        ));
        assert_eq!(circuit.compute_table_hashes(), fresh.compute_table_hashes());

        // And the catch-up accumulator agrees once re-seeded, as bootstrap does.
        circuit.reseed_catchup_hashes();
        assert_eq!(
            circuit.compute_catchup_hashes(),
            fresh.compute_catchup_hashes()
        );
    }

    /// An unreadable snapshot must surface as an error so the runtime falls
    /// back to a full rebuild, rather than silently restoring a partial store.
    #[test]
    fn unreadable_snapshots_error_rather_than_half_restore() {
        for bad in [
            "",
            "not json at all",
            r#"{"store":{"collections":{}}}"#, // missing `queries`
            r#"{"store":{"collections":{"t":{"name":"t","zset":{},"rows":{"a":"not a value"}}}},"queries":[]}"#,
        ] {
            assert!(
                Circuit::restore(bad).is_err(),
                "expected {bad:?} to be rejected so the caller rebuilds"
            );
        }
    }

    /// The dump is capped and sorted so the caller can tell "not examined"
    /// from "absent" — an unordered truncation would read as missing rows.
    #[test]
    fn dump_table_rows_returns_a_sorted_capped_prefix() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        for i in 0..10 {
            circuit
                .store
                .apply_change(&Change::create("thread", &format!("t{i}"), json!({ "n": i })));
        }

        let (rows, truncated) = circuit.dump_table_rows("thread", 4);
        assert!(truncated);
        assert_eq!(rows.len(), 4);
        let ids: Vec<&str> = rows.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, ["t0", "t1", "t2", "t3"], "must be the sorted prefix");

        let (all, truncated) = circuit.dump_table_rows("thread", 10);
        assert!(!truncated, "an exact fit is not truncated");
        assert_eq!(all.len(), 10);

        let (none, truncated) = circuit.dump_table_rows("nosuchtable", 10);
        assert!(none.is_empty());
        assert!(!truncated);
    }

    /// SELECT * FROM <table> ORDER BY <field> <dir> LIMIT <limit> START <start>
    fn limit_start_query(
        id: &str,
        table: &str,
        limit: usize,
        start: usize,
        order_field: &str,
        dir: &str,
    ) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Limit {
                input: Box::new(OperatorPlan::Scan {
                    table: table.to_string(),
                }),
                limit,
                start,
                order_by: Some(vec![OrderSpec {
                    field: Path::new(order_field),
                    direction: dir.to_string(),
                }]),
            },
        }
    }

    #[test]
    fn limit_start_window_paginates_by_offset() {
        let mut circuit = Circuit::new();
        circuit.load(vec![
            Record::new("posts", "post:1", json!({"score": 10})),
            Record::new("posts", "post:2", json!({"score": 40})),
            Record::new("posts", "post:3", json!({"score": 30})),
            Record::new("posts", "post:4", json!({"score": 20})),
        ]);

        // ORDER BY score DESC → [40, 30, 20, 10]. LIMIT 2 START 1 → [30, 20].
        circuit.add_query(limit_start_query("p1", "posts", 2, 1, "score", "DESC"), None, None);

        let view = circuit.get_view("p1").unwrap();
        assert!(view.cache.is_present("posts:3")); // score 30
        assert!(view.cache.is_present("posts:4")); // score 20
        assert!(!view.cache.is_present("posts:2")); // score 40 — skipped by START 1
        assert!(!view.cache.is_present("posts:1")); // score 10 — below the window
    }

    #[test]
    fn limit_start_window_shifts_on_insert() {
        let mut circuit = Circuit::new();
        circuit.load(vec![
            Record::new("posts", "post:1", json!({"score": 10})),
            Record::new("posts", "post:2", json!({"score": 40})),
            Record::new("posts", "post:3", json!({"score": 20})),
        ]);

        // [40, 20, 10]. LIMIT 1 START 1 → 2nd row = post:3 (score 20).
        circuit.add_query(limit_start_query("p1", "posts", 1, 1, "score", "DESC"), None, None);
        assert!(circuit.get_view("p1").unwrap().cache.is_present("posts:3"));

        // Insert score 30 → [40, 30, 20, 10]. 2nd row is now post:4 (30); post:3
        // is pushed out of the window.
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::create("posts", "post:4", json!({"score": 30}))],
        });
        assert_eq!(deltas.len(), 1);
        assert!(deltas[0].additions.contains(&"posts:4".to_string()));
        assert!(deltas[0].removals.contains(&"posts:3".to_string()));

        let view = circuit.get_view("p1").unwrap();
        assert!(view.cache.is_present("posts:4"));
        assert!(!view.cache.is_present("posts:3"));
    }

    #[test]
    fn load_and_add_query_returns_initial_delta() {
        let mut circuit = Circuit::new();
        circuit.load(vec![
            Record::new("users", "user:1", json!({"name": "alice"})),
            Record::new("users", "user:2", json!({"name": "bob"})),
        ]);

        let delta = circuit.add_query(scan_query("q1", "users"), None, None);

        assert!(delta.is_some());
        let d = delta.unwrap();
        assert_eq!(d.additions.len(), 2);
    }

    #[test]
    fn step_returns_delta_for_affected_queries() {
        let mut circuit = Circuit::new();
        circuit.load(vec![Record::new(
            "users",
            "user:1",
            json!({"name": "alice"}),
        )]);
        circuit.add_query(scan_query("q1", "users"), None, None);

        let changes = ChangeSet {
            changes: vec![Change::create("users", "user:2", json!({"name": "bob"}))],
        };
        let deltas = circuit.step(changes);

        assert_eq!(deltas.len(), 1);
        assert!(deltas[0].additions.contains(&"users:2".to_string()));
    }

    #[test]
    fn step_returns_empty_for_unaffected_queries() {
        let mut circuit = Circuit::new();
        circuit.add_query(scan_query("q1", "users"), None, None);

        let changes = ChangeSet {
            changes: vec![Change::create("posts", "post:1", json!({"title": "hi"}))],
        };
        let deltas = circuit.step(changes);

        assert!(deltas.is_empty());
    }

    #[test]
    fn remove_query_stops_producing_deltas() {
        let mut circuit = Circuit::new();
        circuit.add_query(scan_query("q1", "users"), None, None);
        circuit.remove_query("q1");

        let changes = ChangeSet {
            changes: vec![Change::create(
                "users",
                "user:1",
                json!({"name": "alice"}),
            )],
        };
        let deltas = circuit.step(changes);
        assert!(deltas.is_empty());
    }

    #[test]
    fn roundtrip_incremental_equals_snapshot() {
        let mut circuit = Circuit::new();
        circuit.add_query(scan_query("q1", "users"), None, None);

        // Step 1: add alice
        circuit.step(ChangeSet {
            changes: vec![Change::create(
                "users",
                "user:1",
                json!({"name": "alice"}),
            )],
        });

        // Step 2: add bob
        circuit.step(ChangeSet {
            changes: vec![Change::create("users", "user:2", json!({"name": "bob"}))],
        });

        // Step 3: remove alice
        circuit.step(ChangeSet {
            changes: vec![Change::delete("users", "user:1")],
        });

        // Incremental result
        let view = circuit.get_view("q1").unwrap();
        assert!(view.cache.is_present("users:2"));
        assert!(!view.cache.is_present("users:1"));

        // Fresh snapshot should agree
        let mut fresh = Circuit::new();
        fresh.load(vec![Record::new(
            "users",
            "user:2",
            json!({"name": "bob"}),
        )]);
        fresh.add_query(scan_query("q1", "users"), None, None);
        let fresh_view = fresh.get_view("q1").unwrap();

        assert_eq!(view.cache, fresh_view.cache);
    }

    // ── Subquery change detection tests ─────────────────────────────

    /// Helper: build a query with a subquery projection.
    /// SELECT * , (SELECT * FROM child_table) AS children FROM parent_table
    fn subquery_query(id: &str, parent_table: &str, child_table: &str) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Project {
                input: Box::new(OperatorPlan::Scan {
                    table: parent_table.to_string(),
                }),
                projections: vec![
                    Projection::All,
                    Projection::Subquery {
                        alias: "children".to_string(),
                        plan: Box::new(OperatorPlan::Scan {
                            table: child_table.to_string(),
                        }),
                        parent_key: None,
                    },
                ],
            },
        }
    }

    // A reverse one-to-many subquery (comments-style): child.<fk> = parent.id,
    // with a real parent_key set (unlike `subquery_query`, which leaves it None).
    fn reverse_subquery_query(
        id: &str,
        parent_table: &str,
        child_table: &str,
        child_fk: &str,
    ) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Project {
                input: Box::new(OperatorPlan::Scan {
                    table: parent_table.to_string(),
                }),
                projections: vec![
                    Projection::All,
                    Projection::Subquery {
                        alias: "children".to_string(),
                        plan: Box::new(OperatorPlan::Scan {
                            table: child_table.to_string(),
                        }),
                        parent_key: Some(crate::operator::plan::SubqueryParentKey {
                            child_field: child_fk.to_string(),
                            parent_field: "id".to_string(),
                        }),
                    },
                ],
            },
        }
    }

    // Regression for the production "comments vanish" bug. A `.related()`
    // reverse one-to-many child (e.g. a thread's comments) must be emitted in
    // the ViewDelta's `subquery_items` — that's what the edge writer turns into
    // a `_00_list_ref` edge the client syncs. The initial registration snapshot
    // (add_query) must include already-present children, or a page reload shows
    // no comments even though they exist.
    #[test]
    fn reverse_subquery_snapshot_emits_child_edges() {
        let mut circuit = Circuit::new();
        circuit.load(vec![
            Record::new("thread", "thread:1", json!({ "title": "Hello" })),
            Record::new(
                "comment",
                "comment:1",
                json!({ "text": "hi", "thread": "thread:1" }),
            ),
        ]);

        let delta = circuit
            .add_query(reverse_subquery_query("q1", "thread", "comment", "thread"), None, None)
            .expect("registration must yield an initial delta");

        assert!(
            delta.subquery_items.iter().any(|it| it.id == "comment:1"),
            "initial snapshot must emit the reverse subquery child as a subquery_item so an \
             _00_list_ref edge is written — else comments never reach the client (prod bug). \
             got subquery_items: {:?}",
            delta.subquery_items
        );
    }

    // ssp-cf (Cloudflare Durable Object) hibernates and rehydrates the circuit
    // via `save()`/`restore()`. This mimics that path: a node with data in its
    // store is saved, restored, and only THEN does a client register the
    // thread-detail query. The reverse `comments` subquery must still emit the
    // child from the restored store. If restore drops the child collection
    // (kept alive only by an active view before), comments never reach clients
    // — the production bug where authors work but comments vanish.
    #[test]
    fn reverse_subquery_emits_after_save_restore() {
        let mut a = Circuit::new();
        a.load(vec![
            Record::new("thread", "thread:1", json!({ "title": "Hello" })),
            Record::new(
                "comment",
                "comment:1",
                json!({ "text": "hi", "thread": "thread:1" }),
            ),
        ]);

        let blob = a.save().expect("save");
        let mut b = Circuit::restore(&blob).expect("restore");

        let delta = b
            .add_query(reverse_subquery_query("q1", "thread", "comment", "thread"), None, None)
            .expect("registration on the restored circuit must yield an initial delta");

        assert!(
            delta.subquery_items.iter().any(|it| it.id == "comment:1"),
            "after save/restore (ssp-cf rehydration), the reverse `comments` subquery must \
             still emit comment:1 — else the restored node writes no comment edge and comments \
             vanish. subquery_items: {:?}",
            delta.subquery_items
        );
    }

    #[test]
    fn subquery_table_create_emits_content_update() {
        let mut circuit = Circuit::new();

        // Load a parent record
        circuit.load(vec![Record::new(
            "thread",
            "thread:1",
            json!({"title": "Hello"}),
        )]);

        // Register a query with a subquery on "comment"
        let delta = circuit.add_query(subquery_query("q1", "thread", "comment"), None, None);
        assert!(delta.is_some());
        let initial_hash = delta.unwrap().result_hash;

        // Create a comment (subquery table change)
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::create(
                "comment",
                "comment:1",
                json!({"text": "hi", "thread": "thread:1"}),
            )],
        });

        // Must emit a ViewDelta with content updates
        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        assert_eq!(d.query_id, "q1");
        assert!(d.additions.is_empty(), "no membership additions");
        assert!(d.removals.is_empty(), "no membership removals");
        assert!(d.updates.contains(&"thread:1".to_string()), "parent record is content-updated");
        assert_ne!(d.result_hash, initial_hash, "hash must change");
    }

    #[test]
    fn subquery_table_delete_emits_content_update() {
        let mut circuit = Circuit::new();

        circuit.load(vec![
            Record::new("thread", "thread:1", json!({"title": "Hello"})),
            Record::new("comment", "comment:1", json!({"text": "hi"})),
        ]);

        circuit.add_query(subquery_query("q1", "thread", "comment"), None, None);

        // Delete the comment
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::delete("comment", "comment:1")],
        });

        assert_eq!(deltas.len(), 1);
        assert!(deltas[0].updates.contains(&"thread:1".to_string()));
    }

    #[test]
    fn subquery_table_update_emits_content_update() {
        let mut circuit = Circuit::new();

        circuit.load(vec![
            Record::new("thread", "thread:1", json!({"title": "Hello"})),
            Record::new("comment", "comment:1", json!({"text": "hi"})),
        ]);

        circuit.add_query(subquery_query("q1", "thread", "comment"), None, None);

        // Update the comment (Operation::Update has weight 0)
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::update(
                "comment",
                "comment:1",
                json!({"text": "updated"}),
            )],
        });

        assert_eq!(deltas.len(), 1);
        assert!(deltas[0].updates.contains(&"thread:1".to_string()));
    }

    #[test]
    fn scan_query_emits_content_update_for_in_set_row() {
        // Regression guard for the cross-session title-edit path:
        // when a row that's already in the result set has its content
        // updated (Operation::Update with weight 0), the circuit must
        // emit a ViewDelta with that row's id in `updates`. Otherwise
        // the WasmStreamUpdate.updates is empty and the client never
        // re-queries the local DB, leaving stale data in `useQuery`.
        let mut circuit = Circuit::new();

        circuit.load(vec![Record::new(
            "thread",
            "thread:1",
            json!({"title": "Hello"}),
        )]);

        let initial = circuit.add_query(scan_query("q1", "thread"), None, None);
        let initial_hash = initial.unwrap().result_hash;

        // Content-only update: title changes, row stays in result set.
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::update(
                "thread",
                "thread:1",
                json!({"title": "Renamed"}),
            )],
        });

        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        assert!(d.additions.is_empty(), "no membership additions");
        assert!(d.removals.is_empty(), "no membership removals");
        assert!(
            d.updates.contains(&"thread:1".to_string()),
            "in-set row content update must surface in `updates`, got {:?}",
            d.updates
        );
        // result_hash doesn't change for content-only updates on a plain
        // scan because the cache keys are unchanged; that's expected and
        // is exactly why we need the `updates` field as the change signal.
        assert_eq!(d.result_hash, initial_hash);
    }

    // ── Filter re-evaluation on Operation::Update ─────────────────
    //
    // Regression guards for the cross-user realtime sync fix.
    // Operation::Update has weight 0, so the Scan operator emits an
    // empty delta and the Filter never re-evaluates the predicate.
    // Without a fix, a row that newly matches (publish) or newly
    // fails (unpublish) the filter predicate via a content change is
    // invisible to the circuit's step output.

    /// Build a `Filter(Scan(table), predicate)` plan — minimal shape
    /// for testing predicate re-evaluation on Updates.
    fn filter_scan_query(
        id: &str,
        table: &str,
        predicate: crate::operator::predicate::Predicate,
    ) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Filter {
                input: Box::new(OperatorPlan::Scan {
                    table: table.to_string(),
                }),
                predicate,
            },
        }
    }

    #[test]
    fn content_update_admits_row_into_filtered_view() {
        use crate::operator::predicate::Predicate;
        use crate::types::Path;

        let mut circuit = Circuit::new();
        circuit.load(vec![Record::new(
            "thread",
            "thread:1",
            json!({"title": "Hello", "published": false}),
        )]);

        // View admits only published threads. Initial snapshot is
        // empty because the only row has published=false.
        let plan = filter_scan_query(
            "q1",
            "thread",
            Predicate::Eq {
                field: Path::new("published"),
                value: json!(true),
            },
        );
        let initial = circuit.add_query(plan, None, None);
        assert!(
            initial.is_none(),
            "filtered view is empty at registration time"
        );

        // Alice flips published to true. Operation::Update has weight 0
        // in the table delta; before the fix, the Scan emitted an empty
        // delta and the Filter never re-evaluated. With the fix,
        // evaluate_key catches the transition.
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::update(
                "thread",
                "thread:1",
                json!({"title": "Hello", "published": true}),
            )],
        });

        assert_eq!(deltas.len(), 1, "view should be affected by publish");
        let d = &deltas[0];
        assert!(
            d.additions.contains(&"thread:1".to_string()),
            "publish must surface as an addition; got additions={:?}, updates={:?}",
            d.additions,
            d.updates
        );
        assert!(d.removals.is_empty());
    }

    #[test]
    fn content_update_removes_row_from_filtered_view() {
        use crate::operator::predicate::Predicate;
        use crate::types::Path;

        let mut circuit = Circuit::new();
        circuit.load(vec![Record::new(
            "thread",
            "thread:1",
            json!({"title": "Hello", "published": true}),
        )]);

        // View admits only published threads. Initial snapshot has the
        // row.
        let plan = filter_scan_query(
            "q1",
            "thread",
            Predicate::Eq {
                field: Path::new("published"),
                value: json!(true),
            },
        );
        let initial = circuit.add_query(plan, None, None);
        assert!(initial.is_some());

        // Alice unpublishes. Without the fix, the row stays in
        // view.cache forever because Scan emits nothing for Update.
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::update(
                "thread",
                "thread:1",
                json!({"title": "Hello", "published": false}),
            )],
        });

        assert_eq!(deltas.len(), 1, "view should be affected by unpublish");
        let d = &deltas[0];
        assert!(
            d.removals.contains(&"thread:1".to_string()),
            "unpublish must surface as a removal; got removals={:?}, updates={:?}",
            d.removals,
            d.updates
        );
        assert!(d.additions.is_empty());
    }

    #[test]
    fn filtered_view_drops_row_on_delete() {
        // Reproduces the down-sync delete gap: a record matching a WHERE filter
        // is deleted; the filtered view must emit a removal and drop it from the
        // cache. If the circuit removes the row before the Filter re-evaluates
        // the retraction, the `-1` is silently dropped and the row lingers.
        use crate::operator::predicate::Predicate;
        use crate::types::Path;

        let mut circuit = Circuit::new();
        circuit.load(vec![Record::new(
            "thread",
            "thread:1",
            json!({"title": "Hello", "published": true}),
        )]);

        let plan = filter_scan_query(
            "q1",
            "thread",
            Predicate::Eq {
                field: Path::new("published"),
                value: json!(true),
            },
        );
        circuit.add_query(plan, None, None);
        assert!(
            circuit.get_view("q1").unwrap().cache.contains_key("thread:1"),
            "row should start in the view",
        );

        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::delete("thread", "thread:1")],
        });

        assert_eq!(deltas.len(), 1, "delete should affect the filtered view");
        assert!(
            deltas[0].removals.contains(&"thread:1".to_string()),
            "delete must surface as a removal; got removals={:?}",
            deltas[0].removals,
        );
        assert!(
            !circuit.get_view("q1").unwrap().cache.contains_key("thread:1"),
            "row must be dropped from the view cache after delete",
        );
    }

    /// The whitepawn `stream_presence` permission: owner OR public-broadcast OR
    /// admin-share, the last two as IN-subqueries that lower to SemiJoins.
    const STREAM_PRESENCE_PERM: &str = "( $access = \"account\" AND owner = $auth.id ) OR owner IN (SELECT VALUE owner FROM broadcast WHERE share_visibility = 'public') OR ( $access = \"account\" AND owner IN (SELECT VALUE broadcast.owner FROM broadcast_share WHERE user = $auth.id AND role = 'admin') )";

    /// `SELECT * FROM stream_presence WHERE owner = $owner` with the real
    /// permission injected: `SemiJoin(view, Distinct(Union(...)), on id=id)`.
    fn stream_presence_query(id: &str, params: &serde_json::Value) -> QueryPlan {
        use crate::operator::predicate::Predicate;
        use crate::permission_inject::inject_permissions;

        let mut root = OperatorPlan::Filter {
            input: Box::new(OperatorPlan::Scan {
                table: "stream_presence".into(),
            }),
            predicate: Predicate::Eq {
                field: Path::new("owner"),
                value: json!({"$param": "owner"}),
            },
        };
        let mut perms = HashMap::new();
        perms.insert("stream_presence".to_string(), STREAM_PRESENCE_PERM.to_string());
        inject_permissions(&mut root, &perms, Some(params)).unwrap();
        QueryPlan {
            id: id.to_string(),
            root,
        }
    }

    #[test]
    fn content_update_survives_semijoin_permission_view() {
        // Regression for the stream_presence live-query outage: the relay
        // keep-alive UPSERTs an existing row (Operation::Update, weight 0).
        // The membership re-evaluation pass walks the DAG with evaluate_key;
        // before SemiJoin implemented it, the permission-composed root
        // returned false and the pass synthesized a REMOVAL of the cached
        // row - the dashboard showed the device once, then it vanished on
        // the first keep-alive.
        let params = json!({"auth": {"id": "user:a"}, "access": "account", "owner": "user:a"});
        let mut circuit = Circuit::new();
        circuit.load(vec![Record::new(
            "stream_presence",
            "stream_presence:a",
            json!({"id": "stream_presence:a", "owner": "user:a", "online": true, "fen": "start"}),
        )]);

        let initial = circuit
            .add_query(stream_presence_query("q1", &params), Some(params), None)
            .expect("owner sees their device at registration");
        assert!(initial.additions.contains(&"stream_presence:a".to_string()));

        // Relay keep-alive: same row, new content.
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::update(
                "stream_presence",
                "stream_presence:a",
                json!({"id": "stream_presence:a", "owner": "user:a", "online": true, "fen": "e2e4"}),
            )],
        });

        assert_eq!(deltas.len(), 1, "keep-alive should reach the view");
        let d = &deltas[0];
        assert!(
            d.removals.is_empty(),
            "keep-alive must not evict the row; got removals={:?}",
            d.removals
        );
        assert!(
            d.updates.contains(&"stream_presence:a".to_string()),
            "keep-alive must surface as a content update; got updates={:?}",
            d.updates
        );
    }

    #[test]
    fn content_update_survives_semijoin_witness_branch() {
        // Same regression through the public-broadcast OR branch: the viewer
        // is NOT the owner, so admission comes from the inner SemiJoin's
        // witness check against its integrated broadcast state (a different
        // key space, where the fresh input eval is meaningless).
        let params = json!({"auth": {"id": "user:viewer"}, "access": "account", "owner": "user:b"});
        let mut circuit = Circuit::new();
        circuit.load(vec![
            Record::new(
                "stream_presence",
                "stream_presence:b",
                json!({"id": "stream_presence:b", "owner": "user:b", "online": true, "fen": "start"}),
            ),
            Record::new(
                "broadcast",
                "broadcast:b",
                json!({"id": "broadcast:b", "owner": "user:b", "share_visibility": "public"}),
            ),
        ]);

        let initial = circuit
            .add_query(stream_presence_query("q1", &params), Some(params), None)
            .expect("public broadcast admits the viewer at registration");
        assert!(initial.additions.contains(&"stream_presence:b".to_string()));

        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::update(
                "stream_presence",
                "stream_presence:b",
                json!({"id": "stream_presence:b", "owner": "user:b", "online": true, "fen": "e2e4"}),
            )],
        });

        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        assert!(
            d.removals.is_empty(),
            "public viewer must keep the row on keep-alive; got removals={:?}",
            d.removals
        );
        assert!(d.updates.contains(&"stream_presence:b".to_string()));
    }

    #[test]
    fn content_update_membership_transition_through_semijoin() {
        // evaluate_key must still detect real transitions: the row's owner
        // changes away from the querying user (and has no witness), so the
        // permission now rejects it and the pass must synthesize a removal.
        let params = json!({"auth": {"id": "user:a"}, "access": "account", "owner": "user:a"});
        let mut circuit = Circuit::new();
        circuit.load(vec![Record::new(
            "stream_presence",
            "stream_presence:a",
            json!({"id": "stream_presence:a", "owner": "user:a", "online": true}),
        )]);

        circuit
            .add_query(stream_presence_query("q1", &params), Some(params), None)
            .expect("row visible at registration");

        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::update(
                "stream_presence",
                "stream_presence:a",
                json!({"id": "stream_presence:a", "owner": "user:other", "online": true}),
            )],
        });

        assert_eq!(deltas.len(), 1);
        assert!(
            deltas[0].removals.contains(&"stream_presence:a".to_string()),
            "owner change must surface as a removal; got removals={:?}, updates={:?}",
            deltas[0].removals,
            deltas[0].updates
        );
    }

    #[test]
    fn content_update_no_match_change_still_emits_update() {
        // Companion guard: when an in-cache row's content changes but
        // the predicate result is unchanged (e.g. title rename on an
        // already-published thread), the row should appear in `updates`
        // (the pre-existing content-update path), not `additions` or
        // `removals`.
        use crate::operator::predicate::Predicate;
        use crate::types::Path;

        let mut circuit = Circuit::new();
        circuit.load(vec![Record::new(
            "thread",
            "thread:1",
            json!({"title": "Original", "published": true}),
        )]);

        let plan = filter_scan_query(
            "q1",
            "thread",
            Predicate::Eq {
                field: Path::new("published"),
                value: json!(true),
            },
        );
        circuit.add_query(plan, None, None);

        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::update(
                "thread",
                "thread:1",
                json!({"title": "Renamed", "published": true}),
            )],
        });

        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        assert!(d.additions.is_empty(), "no membership change expected");
        assert!(d.removals.is_empty(), "no membership change expected");
        assert!(
            d.updates.contains(&"thread:1".to_string()),
            "in-cache content change should surface in `updates`"
        );
    }

    #[test]
    fn no_subquery_means_no_spurious_updates() {
        let mut circuit = Circuit::new();

        circuit.load(vec![Record::new(
            "thread",
            "thread:1",
            json!({"title": "Hello"}),
        )]);

        // Simple scan query — no subqueries
        circuit.add_query(scan_query("q1", "thread"), None, None);

        // Change to an unrelated table should not affect this query
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::create("comment", "comment:1", json!({"text": "hi"}))],
        });

        assert!(deltas.is_empty());
    }

    #[test]
    fn empty_view_cache_no_update_on_subquery_change() {
        let mut circuit = Circuit::new();

        // Register query but load NO parent records
        circuit.add_query(subquery_query("q1", "thread", "comment"), None, None);

        // Create a comment — no parent records to update
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::create("comment", "comment:1", json!({"text": "hi"}))],
        });

        assert!(deltas.is_empty());
    }

    #[test]
    fn self_referencing_subquery_detects_changes() {
        let mut circuit = Circuit::new();

        circuit.load(vec![Record::new(
            "thread",
            "thread:root",
            json!({"title": "Root", "is_root": true}),
        )]);

        // Query: SELECT *, (SELECT * FROM thread WHERE ...) AS children FROM thread
        // "thread" is both primary AND subquery table
        circuit.add_query(subquery_query("q1", "thread", "thread"), None, None);

        // Create a child thread — this is both a membership change (new thread in Scan)
        // AND a subquery table change
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::create(
                "thread",
                "thread:child",
                json!({"title": "Child", "parent": "thread:root"}),
            )],
        });

        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        // Should have both: membership addition (new thread) AND content update (root's subquery changed)
        assert!(d.additions.contains(&"thread:child".to_string()));
        assert!(d.updates.contains(&"thread:root".to_string()));
    }

    // ── Subquery item tracking tests ─────────────────────────────

    use crate::operator::plan::SubqueryParentKey;
    use crate::operator::predicate::Predicate;

    /// Helper: build a query with a subquery projection that has parent_key set.
    /// SELECT *, (SELECT * FROM child_table WHERE child_fk = $parent.id) AS alias FROM parent_table
    fn subquery_query_with_parent_key(
        id: &str,
        parent_table: &str,
        child_table: &str,
        alias: &str,
        child_field: &str,
    ) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Project {
                input: Box::new(OperatorPlan::Scan {
                    table: parent_table.to_string(),
                }),
                projections: vec![
                    Projection::All,
                    Projection::Subquery {
                        alias: alias.to_string(),
                        plan: Box::new(OperatorPlan::Filter {
                            input: Box::new(OperatorPlan::Scan {
                                table: child_table.to_string(),
                            }),
                            predicate: Predicate::Eq {
                                field: crate::types::Path::new(child_field),
                                value: json!({"$param": "parent.id"}),
                            },
                        }),
                        parent_key: Some(SubqueryParentKey {
                            child_field: child_field.to_string(),
                            parent_field: "id".to_string(),
                        }),
                    },
                ],
            },
        }
    }

    /// Helper: build a reverse one-to-one query (parent stores the child's id).
    /// SELECT *, (SELECT * FROM child_table WHERE id = $parent.<parent_fk> LIMIT 1)[0] AS alias FROM parent_table
    fn reverse_one_to_one_query(
        id: &str,
        parent_table: &str,
        child_table: &str,
        alias: &str,
        parent_fk: &str,
    ) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Project {
                input: Box::new(OperatorPlan::Scan {
                    table: parent_table.to_string(),
                }),
                projections: vec![
                    Projection::All,
                    Projection::Subquery {
                        alias: alias.to_string(),
                        plan: Box::new(OperatorPlan::Filter {
                            input: Box::new(OperatorPlan::Scan {
                                table: child_table.to_string(),
                            }),
                            predicate: Predicate::Eq {
                                field: crate::types::Path::new("id"),
                                value: json!({ "$param": format!("parent.{parent_fk}") }),
                            },
                        }),
                        parent_key: Some(SubqueryParentKey {
                            child_field: "id".to_string(),
                            parent_field: parent_fk.to_string(),
                        }),
                    },
                ],
            },
        }
    }

    #[test]
    fn initial_snapshot_tracks_reverse_one_to_one_subquery() {
        // Regression: top-level reverse one-to-one (e.g. thread.author -> user)
        // wasn't being tracked because pass 1 only handled child-has-FK-to-parent.
        let mut circuit = Circuit::new();

        circuit.load(vec![
            Record::new("user", "user:khadim", json!({"username": "khadim"})),
            Record::new("user", "user:lisa", json!({"username": "lisa"})),
            Record::new(
                "thread",
                "thread:1",
                json!({"title": "Hello", "author": "user:khadim"}),
            ),
            Record::new(
                "thread",
                "thread:2",
                json!({"title": "World", "author": "user:lisa"}),
            ),
        ]);

        let delta = circuit.add_query(
            reverse_one_to_one_query("q1", "thread", "user", "author", "author"),
            None,
            None,
        );

        let d = delta.expect("expected initial delta");
        assert_eq!(d.additions.len(), 2);

        let mut author_items: Vec<_> = d
            .subquery_items
            .iter()
            .filter(|i| i.op == SubqueryOp::Add && i.alias == "author")
            .collect();
        author_items.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(author_items.len(), 2);
        assert_eq!(author_items[0].id, "user:khadim");
        assert_eq!(author_items[0].parent_key, "thread:1");
        assert_eq!(author_items[1].id, "user:lisa");
        assert_eq!(author_items[1].parent_key, "thread:2");
    }

    #[test]
    fn step_adds_reverse_one_to_one_when_parent_added() {
        let mut circuit = Circuit::new();

        circuit.load(vec![Record::new(
            "user",
            "user:khadim",
            json!({"username": "khadim"}),
        )]);

        circuit.add_query(
            reverse_one_to_one_query("q1", "thread", "user", "author", "author"),
            None,
            None,
        );

        // New thread referencing an existing user — author must show up as Add.
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::create(
                "thread",
                "thread:1",
                json!({"title": "Hi", "author": "user:khadim"}),
            )],
        });

        assert_eq!(deltas.len(), 1);
        let adds: Vec<_> = deltas[0]
            .subquery_items
            .iter()
            .filter(|i| i.op == SubqueryOp::Add)
            .collect();
        assert_eq!(adds.len(), 1);
        assert_eq!(adds[0].id, "user:khadim");
        assert_eq!(adds[0].parent_key, "thread:1");
        assert_eq!(adds[0].alias, "author");
    }

    #[test]
    fn initial_snapshot_includes_subquery_items() {
        let mut circuit = Circuit::new();

        // Load parent + child records
        circuit.load(vec![
            Record::new("thread", "thread:1", json!({"title": "Hello"})),
            Record::new("comment", "comment:1", json!({"text": "hi", "thread": "thread:1"})),
            Record::new("comment", "comment:2", json!({"text": "yo", "thread": "thread:1"})),
        ]);

        let delta = circuit.add_query(
            subquery_query_with_parent_key("q1", "thread", "comment", "comments", "thread"),
            None,
            None,
        );

        assert!(delta.is_some());
        let d = delta.unwrap();
        assert_eq!(d.additions.len(), 1); // thread:1
        assert_eq!(d.subquery_items.len(), 2); // comment:1, comment:2
        assert!(d.subquery_items.iter().all(|item| item.op == SubqueryOp::Add));
        assert!(d.subquery_items.iter().all(|item| item.parent_key == "thread:1"));
        assert!(d.subquery_items.iter().all(|item| item.alias == "comments"));
    }

    #[test]
    fn step_adds_subquery_items_for_new_child() {
        let mut circuit = Circuit::new();

        circuit.load(vec![
            Record::new("thread", "thread:1", json!({"title": "Hello"})),
        ]);

        circuit.add_query(
            subquery_query_with_parent_key("q1", "thread", "comment", "comments", "thread"),
            None,
            None,
        );

        // Create a comment linked to thread:1
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::create(
                "comment",
                "comment:1",
                json!({"text": "hi", "thread": "thread:1"}),
            )],
        });

        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        let adds: Vec<_> = d.subquery_items.iter().filter(|i| i.op == SubqueryOp::Add).collect();
        assert_eq!(adds.len(), 1);
        assert_eq!(adds[0].id, "comment:1");
        assert_eq!(adds[0].parent_key, "thread:1");
        assert_eq!(adds[0].alias, "comments");
    }

    #[test]
    fn step_removes_subquery_items_when_child_deleted() {
        let mut circuit = Circuit::new();

        circuit.load(vec![
            Record::new("thread", "thread:1", json!({"title": "Hello"})),
            Record::new("comment", "comment:1", json!({"text": "hi", "thread": "thread:1"})),
        ]);

        circuit.add_query(
            subquery_query_with_parent_key("q1", "thread", "comment", "comments", "thread"),
            None,
            None,
        );

        // Delete the comment
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::delete("comment", "comment:1")],
        });

        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        let removes: Vec<_> = d.subquery_items.iter().filter(|i| i.op == SubqueryOp::Remove).collect();
        assert_eq!(removes.len(), 1);
        assert_eq!(removes[0].id, "comment:1");
    }

    #[test]
    fn step_removes_subquery_items_when_parent_removed() {
        let mut circuit = Circuit::new();

        circuit.load(vec![
            Record::new("thread", "thread:1", json!({"title": "Hello"})),
            Record::new("comment", "comment:1", json!({"text": "hi", "thread": "thread:1"})),
        ]);

        circuit.add_query(
            subquery_query_with_parent_key("q1", "thread", "comment", "comments", "thread"),
            None,
            None,
        );

        // Delete the parent thread — all child subquery items should be removed
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::delete("thread", "thread:1")],
        });

        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        assert!(d.removals.contains(&"thread:1".to_string()));
        let removes: Vec<_> = d.subquery_items.iter().filter(|i| i.op == SubqueryOp::Remove).collect();
        assert_eq!(removes.len(), 1);
        assert_eq!(removes[0].id, "comment:1");
    }

    #[test]
    fn no_subquery_items_for_unrelated_child() {
        let mut circuit = Circuit::new();

        circuit.load(vec![
            Record::new("thread", "thread:1", json!({"title": "Hello"})),
        ]);

        circuit.add_query(
            subquery_query_with_parent_key("q1", "thread", "comment", "comments", "thread"),
            None,
            None,
        );

        // Create a comment linked to a non-existent thread
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::create(
                "comment",
                "comment:1",
                json!({"text": "hi", "thread": "thread:999"}),
            )],
        });

        assert!(deltas.is_empty(), "an unrelated child must not invalidate this view");
    }

    #[test]
    fn joined_150_insights_only_publish_changed_game() {
        let mut circuit = Circuit::new();
        let mut records = Vec::new();
        for i in 0..150 {
            records.push(Record::new("game", &format!("game:{i}"), json!({"score": 0})));
            records.push(Record::new("game_insight", &format!("game_insight:{i}"),
                json!({"game": format!("game:{i}")})));
        }
        records.push(Record::new("game", "game:unrelated", json!({"score": 0})));
        circuit.load(records);
        circuit.add_query(reverse_one_to_one_query("q1", "game_insight", "game", "game", "game"), None, None);
        assert!(circuit.step(ChangeSet { changes: vec![Change::update("game", "game:unrelated", json!({"score": 1}))] }).is_empty());
        let deltas = circuit.step(ChangeSet { changes: vec![Change::update("game", "game:42", json!({"score": 1}))] });
        assert_eq!(deltas.len(), 1);
        assert_eq!(deltas[0].updates, ["game_insight:42"]);
        assert_eq!(deltas[0].subquery_items.len(), 1);
        assert_eq!(deltas[0].subquery_items[0].id, "game:42");
        assert_eq!(deltas[0].subquery_items[0].op, SubqueryOp::Update);

        let deltas = circuit.step(ChangeSet { changes: vec![Change::delete("game", "game:42")] });
        assert_eq!(deltas[0].updates, ["game_insight:42"]);
        assert_eq!(deltas[0].subquery_items.len(), 1);
        assert_eq!(deltas[0].subquery_items[0].op, SubqueryOp::Remove);
        let deltas = circuit.step(ChangeSet { changes: vec![Change::create("game", "game:42", json!({"score": 2}))] });
        assert_eq!(deltas[0].updates, ["game_insight:42"]);
        assert_eq!(deltas[0].subquery_items.len(), 1);
        assert_eq!(deltas[0].subquery_items[0].op, SubqueryOp::Add);
    }

    #[test]
    fn shared_game_updates_every_parent() {
        let mut circuit = Circuit::new();
        circuit.load(vec![
            Record::new("game", "game:1", json!({"score": 0})),
            Record::new("game_insight", "game_insight:1", json!({"game": "game:1"})),
            Record::new("game_insight", "game_insight:2", json!({"game": "game:1"})),
        ]);
        circuit.add_query(reverse_one_to_one_query("q1", "game_insight", "game", "game", "game"), None, None);
        let deltas = circuit.step(ChangeSet { changes: vec![Change::update("game", "game:1", json!({"score": 1}))] });
        assert_eq!(deltas[0].updates, ["game_insight:1", "game_insight:2"]);
        assert_eq!(deltas[0].subquery_items.len(), 1);
    }

    #[test]
    fn joined_window_reordering_removes_evicted_child() {
        let mut circuit = Circuit::new();
        let mut records = Vec::new();
        for i in 1..=3 {
            records.push(Record::new("game", &format!("game:{i}"), json!({})));
            records.push(Record::new("game_insight", &format!("game_insight:{i}"),
                json!({"game": format!("game:{i}"), "computed_at": i})));
        }
        circuit.load(records);
        let mut query = reverse_one_to_one_query("q1", "game_insight", "game", "game", "game");
        query.root = OperatorPlan::Limit {
            input: Box::new(query.root), limit: 2, start: 0,
            order_by: Some(vec![OrderSpec { field: Path::new("computed_at"), direction: "desc".into() }]),
        };
        circuit.add_query(query, None, None);
        let deltas = circuit.step(ChangeSet { changes: vec![Change::update("game_insight", "game_insight:1",
            json!({"game": "game:1", "computed_at": 4}))] });
        assert_eq!(deltas[0].additions, ["game_insight:1"]);
        assert_eq!(deltas[0].removals, ["game_insight:2"]);
        assert!(deltas[0].updates.is_empty());
        assert_eq!(deltas[0].subquery_items.len(), 2);
        assert!(deltas[0].subquery_items.iter().any(|item| item.id == "game:2" && item.op == SubqueryOp::Remove));
        assert!(deltas[0].subquery_items.iter().any(|item| item.id == "game:1" && item.op == SubqueryOp::Add));
    }

    #[test]
    fn child_reparent_invalidates_old_and_new_parent() {
        let mut circuit = Circuit::new();
        circuit.load(vec![
            Record::new("thread", "thread:1", json!({})),
            Record::new("thread", "thread:2", json!({})),
            Record::new("comment", "comment:1", json!({"thread": "thread:1"})),
        ]);
        circuit.add_query(subquery_query_with_parent_key("q1", "thread", "comment", "comments", "thread"), None, None);
        let deltas = circuit.step(ChangeSet { changes: vec![Change::update("comment", "comment:1", json!({"thread": "thread:2"}))] });
        assert_eq!(deltas[0].updates, ["thread:1", "thread:2"]);
        let items = &deltas[0].subquery_items;
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].op, SubqueryOp::Remove);
        assert_eq!(items[0].parent_key, "thread:1");
        assert_eq!(items[1].op, SubqueryOp::Add);
        assert_eq!(items[1].parent_key, "thread:2");
    }

    #[test]
    fn parent_fk_change_refreshes_subquery_membership() {
        let mut circuit = Circuit::new();
        circuit.load(vec![
            Record::new("game", "game:1", json!({})),
            Record::new("game", "game:2", json!({})),
            Record::new("game_insight", "game_insight:1", json!({"game": "game:1"})),
        ]);
        circuit.add_query(reverse_one_to_one_query("q1", "game_insight", "game", "game", "game"), None, None);
        let deltas = circuit.step(ChangeSet { changes: vec![Change::update("game_insight", "game_insight:1", json!({"game": "game:2"}))] });
        assert_eq!(deltas[0].updates, ["game_insight:1"]);
        let items = &deltas[0].subquery_items;
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].id, "game:1");
        assert_eq!(items[0].op, SubqueryOp::Remove);
        assert_eq!(items[1].id, "game:2");
        assert_eq!(items[1].op, SubqueryOp::Add);
    }

    // ── Nested subquery tracking tests ─────────────────────────────

    /// Helper: build a query with a nested subquery projection.
    /// SELECT *, (SELECT *, (SELECT * FROM grandchild_table WHERE id=$parent.gc_field LIMIT 1)[0] AS gc_alias
    ///   FROM child_table WHERE child_fk=$parent.id) AS child_alias FROM parent_table
    fn nested_subquery_query(
        id: &str,
        parent_table: &str,
        child_table: &str,
        child_alias: &str,
        child_fk: &str,
        grandchild_table: &str,
        grandchild_alias: &str,
        grandchild_fk_child: &str,
        grandchild_fk_parent: &str,
    ) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Project {
                input: Box::new(OperatorPlan::Scan {
                    table: parent_table.to_string(),
                }),
                projections: vec![
                    Projection::All,
                    Projection::Subquery {
                        alias: child_alias.to_string(),
                        plan: Box::new(OperatorPlan::Project {
                            input: Box::new(OperatorPlan::Filter {
                                input: Box::new(OperatorPlan::Scan {
                                    table: child_table.to_string(),
                                }),
                                predicate: Predicate::Eq {
                                    field: crate::types::Path::new(child_fk),
                                    value: json!({"$param": "parent.id"}),
                                },
                            }),
                            projections: vec![
                                Projection::All,
                                Projection::Subquery {
                                    alias: grandchild_alias.to_string(),
                                    plan: Box::new(OperatorPlan::Limit {
                                        input: Box::new(OperatorPlan::Filter {
                                            input: Box::new(OperatorPlan::Scan {
                                                table: grandchild_table.to_string(),
                                            }),
                                            predicate: Predicate::Eq {
                                                field: crate::types::Path::new(grandchild_fk_child),
                                                value: json!({"$param": "parent.id"}),
                                            },
                                        }),
                                        limit: 1,
                                        start: 0,
                                        order_by: None,
                                    }),
                                    parent_key: Some(SubqueryParentKey {
                                        child_field: grandchild_fk_child.to_string(),
                                        parent_field: grandchild_fk_parent.to_string(),
                                    }),
                                },
                            ],
                        }),
                        parent_key: Some(SubqueryParentKey {
                            child_field: child_fk.to_string(),
                            parent_field: "id".to_string(),
                        }),
                    },
                ],
            },
        }
    }

    #[test]
    fn nested_subquery_items_tracked_on_initial_snapshot() {
        let mut circuit = Circuit::new();

        // thread → comment → user (comment.author references user.id)
        circuit.load(vec![
            Record::new("thread", "thread:1", json!({"title": "Hello"})),
            Record::new("comment", "comment:1", json!({"text": "hi", "thread": "thread:1", "author": "user:alice"})),
            Record::new("user", "user:alice", json!({"name": "Alice", "id": "user:alice"})),
        ]);

        let delta = circuit.add_query(
            nested_subquery_query(
                "q1", "thread", "comment", "comments", "thread",
                "user", "author", "id", "author",
            ),
            None,
            None,
        );

        assert!(delta.is_some());
        let d = delta.unwrap();
        // Should have thread:1 in additions
        assert_eq!(d.additions.len(), 1);
        // Should track comment:1 (level-1) and user:alice (level-2) as subquery items
        let adds: Vec<_> = d.subquery_items.iter().filter(|i| i.op == SubqueryOp::Add).collect();
        assert!(adds.iter().any(|i| i.id == "comment:1" && i.alias == "comments"));
        assert!(adds.iter().any(|i| i.id == "user:alice" && i.alias == "author"));
    }

    #[test]
    fn nested_subquery_items_added_on_step() {
        let mut circuit = Circuit::new();

        circuit.load(vec![
            Record::new("thread", "thread:1", json!({"title": "Hello"})),
        ]);

        circuit.add_query(
            nested_subquery_query(
                "q1", "thread", "comment", "comments", "thread",
                "user", "author", "id", "author",
            ),
            None,
            None,
        );

        // First add a comment with an author reference
        circuit.step(ChangeSet {
            changes: vec![Change::create(
                "comment",
                "comment:1",
                json!({"text": "hi", "thread": "thread:1", "author": "user:alice"}),
            )],
        });

        // Then add the user record
        let deltas = circuit.step(ChangeSet {
            changes: vec![Change::create(
                "user",
                "user:alice",
                json!({"name": "Alice", "id": "user:alice"}),
            )],
        });

        assert_eq!(deltas.len(), 1);
        let adds: Vec<_> = deltas[0].subquery_items.iter().filter(|i| i.op == SubqueryOp::Add).collect();
        assert!(adds.iter().any(|i| i.id == "user:alice" && i.alias == "author"));
    }
}

#[cfg(test)]
mod snapshot_and_projection_tests {
    use super::*;
    use crate::operator::plan::{OperatorPlan, OrderSpec};
    use crate::operator::predicate::Predicate;
    use crate::types::Path;
    use serde_json::json;

    fn scan(id: &str, table: &str) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Scan {
                table: table.to_string(),
            },
        }
    }

    fn top(id: &str, table: &str, limit: usize, field: &str) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Limit {
                input: Box::new(OperatorPlan::Scan {
                    table: table.to_string(),
                }),
                limit,
                start: 0,
                order_by: Some(vec![OrderSpec {
                    field: Path::new(field),
                    direction: "desc".to_string(),
                }]),
            },
        }
    }

    fn filtered(id: &str, table: &str, field: &str, value: serde_json::Value) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Filter {
                input: Box::new(OperatorPlan::Scan {
                    table: table.to_string(),
                }),
                predicate: Predicate::Eq {
                    field: Path::new(field),
                    value,
                },
            },
        }
    }

    fn row(i: i64) -> serde_json::Value {
        json!({ "id": format!("thread:t{i}"), "_00_rv": i, "score": i, "published": i % 2 == 0, "pgn": "x".repeat(50) })
    }

    fn seeded(n: i64) -> Circuit {
        let mut c = Circuit::new();
        let changes = (0..n)
            .map(|i| Change::create("thread", &format!("t{i}"), row(i)))
            .collect();
        c.step(ChangeSet { changes });
        c
    }

    /// The view's membership after `delta` — read from the circuit, since a
    /// delta carries only the count.
    fn records(c: &Circuit, delta: &ViewDelta) -> Vec<String> {
        let view = c.get_view(&delta.query_id).expect("view registered");
        assert_eq!(view.cache.len(), delta.row_count, "row_count matches the view");
        let mut r: Vec<String> = view.cache.keys().map(|k| k.to_string()).collect();
        r.sort();
        r
    }

    #[test]
    fn a_repeated_identical_ingest_produces_no_delta() {
        let mut c = seeded(3);
        c.add_query(scan("q", "thread"), None, None);
        let again = c.step(ChangeSet {
            changes: vec![Change::create("thread", "t1", row(1))],
        });
        assert!(again.is_empty(), "same bytes, no work: {again:?}");
        assert_eq!(c.dead_bytes(), 0, "and no orphaned arena bytes");
    }

    #[test]
    fn save_store_image_round_trips_rows_and_carries_no_views() {
        let mut a = seeded(5);
        a.add_query(scan("q", "thread"), None, None);
        let bytes = a.save_store_image().unwrap();
        assert!(bytes.starts_with(crate::circuit::checkpoint::STORE_MAGIC));

        let store = Circuit::restore_store(&bytes).unwrap();
        assert_eq!(
            store.collections["thread"].catchup_xor,
            a.store.collections["thread"].catchup_xor,
            "the restored accumulator comes straight out of the image"
        );
        let mut b = Circuit::new();
        let deltas = b.replace_store(store);
        assert!(deltas.is_empty(), "no views registered, nothing to publish");
        assert_eq!(b.view_count(), 0);
        assert_eq!(b.compute_table_hashes(), a.compute_table_hashes());
        assert_eq!(b.max_row_versions()["thread"], 4);

        // The JSON a full snapshot (or the previous store-only writer)
        // produced still loads on the same call, views ignored and the
        // accumulators re-seeded.
        let full = a.save().unwrap();
        let store = Circuit::restore_store(full.as_bytes()).unwrap();
        assert_eq!(store.collections["thread"].catchup_xor, a.store.collections["thread"].catchup_xor);
        let mut c = Circuit::new();
        c.replace_store(store);
        assert_eq!(c.view_count(), 0);
        assert_eq!(c.compute_table_hashes(), a.compute_table_hashes());

        assert!(Circuit::restore_store(b"neither").is_err());
    }

    #[test]
    fn replace_store_reprimes_views_registered_before_the_snapshot_landed() {
        let a = seeded(6);
        let bytes = a.save_store_image().unwrap();

        // Boot order on a client: views register against an empty store,
        // THEN the snapshot arrives.
        let mut b = Circuit::new();
        b.set_permission("thread", "true");
        assert!(b.add_query(scan("all", "thread"), None, None).is_none());
        assert!(b.add_query(top("top2", "thread", 2, "score"), None, None).is_none());
        assert!(b
            .add_query(filtered("pub", "thread", "published", json!(true)), None, None)
            .is_none());

        let deltas = b.replace_store(Circuit::restore_store(&bytes).unwrap());
        let by_id: HashMap<String, ViewDelta> =
            deltas.into_iter().map(|d| (d.query_id.clone(), d)).collect();
        assert_eq!(by_id.len(), 3, "every view republished");
        assert_eq!(records(&b, &by_id["all"]).len(), 6);
        assert_eq!(records(&b, &by_id["top2"]), vec!["thread:t4", "thread:t5"]);
        assert_eq!(records(&b, &by_id["pub"]), vec!["thread:t0", "thread:t2", "thread:t4"]);
        assert_eq!(b.permissions()["thread"], "true", "config survives the swap");

        // Operator state was primed from the restored rows: a later row that
        // outranks the window evicts the right one.
        let next = b.step(ChangeSet {
            changes: vec![Change::create("thread", "t9", row(9))],
        });
        let top = next.iter().find(|d| d.query_id == "top2").expect("top2 stepped");
        assert_eq!(records(&b, top), vec!["thread:t5", "thread:t9"]);
        assert_eq!(top.removals, vec!["thread:t4".to_string()]);
    }

    #[test]
    fn replace_store_tells_a_view_that_became_empty() {
        let mut c = seeded(2);
        c.add_query(scan("q", "thread"), None, None);
        let deltas = c.replace_store(Store::new());
        assert_eq!(deltas.len(), 1);
        assert_eq!(deltas[0].row_count, 0);
        let mut removed = deltas[0].removals.clone();
        removed.sort();
        assert_eq!(removed, vec!["thread:t0", "thread:t1"]);
    }

    #[test]
    fn reconcile_deletes_rows_the_caller_lacks_and_lists_what_it_must_fetch() {
        let mut c = seeded(3); // t0 rv0, t1 rv1, t2 rv2
        c.add_query(scan("q", "thread"), None, None);

        let entries = vec![
            ("thread:t0".to_string(), 0), // same
            ("t1".to_string(), 5),        // newer locally, raw spelling
            ("thread:t7".to_string(), 1), // unknown to the store
        ];
        let result = c.reconcile("thread", &entries);
        assert_eq!(result.fetch, vec!["t1".to_string(), "thread:t7".to_string()]);
        assert_eq!(result.deleted, 1, "t2 is gone from the caller's list");
        assert_eq!(result.deltas.len(), 1);
        assert_eq!(result.deltas[0].removals, vec!["thread:t2".to_string()]);
        assert!(!c.contains("thread", "t2"));

        // Unknown table: everything must be fetched, nothing deleted.
        let result = c.reconcile("nope", &entries);
        assert_eq!(result.fetch.len(), 3);
        assert_eq!(result.deleted, 0);
    }

    /// A row deleted and written again inside one step nets to weight zero.
    /// It used to be dropped with the other zero weights, so a view never saw
    /// the new content: here the row moves into the filter and stayed out.
    #[test]
    fn a_row_deleted_and_written_again_in_one_step_reaches_views() {
        let mut c = Circuit::new();
        c.add_query(filtered("pub", "thread", "published", json!(true)), None, None);
        c.step(ChangeSet { changes: vec![Change::create("thread", "t1", json!({ "published": false }))] });
        assert!(c.view_keys("pub").is_empty());

        let deltas = c.step(ChangeSet {
            changes: vec![
                Change::delete("thread", "t1"),
                Change::create("thread", "t1", json!({ "published": true })),
            ],
        });
        assert_eq!(c.view_keys("pub"), vec!["thread:t1"]);
        assert!(deltas.iter().any(|d| d.query_id == "pub" && d.additions == vec!["thread:t1"]));
    }

    #[test]
    fn table_meta_is_replaced_whole_and_a_forgotten_table_leaves_nothing() {
        let mut c = seeded(2);
        c.set_table_meta(
            "thread",
            TableMeta {
                permission: "owner = $auth.id".into(),
                link_targets: [("author".to_string(), "user".to_string()), ("board".to_string(), "board".to_string())]
                    .into_iter()
                    .collect(),
                opaque: ["draft".to_string()].into_iter().collect(),
                columns: ["title".to_string(), "author".to_string()].into_iter().collect(),
                indexes: vec![crate::circuit::index::IndexDef { name: "thread_author".into(), fields: vec!["author".into()] }],
            },
        );
        assert_eq!(c.link_targets()["thread"].len(), 2);

        // The schema dropped a link field and the opaque marker.
        c.set_table_meta(
            "thread",
            TableMeta {
                permission: "true".into(),
                link_targets: [("author".to_string(), "user".to_string())].into_iter().collect(),
                ..TableMeta::default()
            },
        );
        assert_eq!(c.permissions()["thread"], "true");
        assert_eq!(c.link_targets()["thread"].len(), 1, "a dropped link field does not linger");
        assert!(!c.opaque_fields().contains_key("thread"));

        c.forget_table("thread");
        assert!(!c.permissions().contains_key("thread"));
        assert!(!c.link_targets().contains_key("thread"));
        assert!(!c.columns().contains_key("thread"));
        assert!(c.table_meta("thread").is_none());
        assert!(c.store.get_collection("thread").is_none());
    }

    #[test]
    fn projection_stores_only_evaluated_fields_and_reports_what_a_new_view_lacks() {
        let mut c = Circuit::new();
        c.set_projection(true);
        c.add_query(filtered("pub", "thread", "published", json!(true)), None, None);
        c.step(ChangeSet {
            changes: (0..4)
                .map(|i| Change::create("thread", &format!("t{i}"), row(i)))
                .collect(),
        });
        let stored = c.store.get_row_by_key("thread:t1").to_owned_value();
        assert_eq!(
            stored,
            Sp00kyValue::from(json!({ "id": "thread:t1", "_00_rv": 1, "published": false })),
            "only the predicate field and the identity are kept"
        );
        assert!(c.take_missing_fields().is_empty());

        // A view ordering on `score` cannot see it: registration says so.
        let initial = c.add_query(top("top2", "thread", 2, "score"), None, None);
        assert!(initial.is_some());
        let missing = c.take_missing_fields();
        assert_eq!(
            missing["thread"],
            ["score".to_string()].into_iter().collect::<std::collections::BTreeSet<_>>()
        );
        assert!(c.take_missing_fields().is_empty(), "drained");

        // Widening: merge just that field into each stored row, and the view
        // converges. New rows keep it from now on.
        let widen = c.step(ChangeSet {
            changes: (0..4)
                .map(|i| Change::merge("thread", &format!("t{i}"), json!({ "score": i })))
                .collect(),
        });
        let top = widen.iter().find(|d| d.query_id == "top2").expect("top2 stepped");
        assert_eq!(records(&c, top), vec!["thread:t2", "thread:t3"]);
        let stored = c.store.get_row_by_key("thread:t3").to_owned_value();
        assert_eq!(
            stored,
            Sp00kyValue::from(json!({ "id": "thread:t3", "_00_rv": 3, "published": false, "score": 3 }))
        );

        let report = c.size_report();
        let thread = report.tables.iter().find(|t| t.table == "thread").unwrap();
        let mut kept = thread.retained_fields.clone().unwrap();
        kept.sort();
        assert_eq!(kept, vec!["published", "score"]);
    }

    /// Regression: an UPDATE of a row OUTSIDE a `LIMIT n` window used to grow
    /// the window by one (TopK's `evaluate_key` passed upstream through and
    /// the synthesized `+1` was never evicted). Now content updates re-place
    /// the row: out stays out, a raised score moves in and evicts the tail,
    /// a lowered score moves out and backfills.
    #[test]
    fn a_content_update_re_places_a_row_in_a_top_k_window() {
        let mut c = seeded(10); // scores 0..9
        c.add_query(top("top3", "thread", 3, "score"), None, None);
        let window = |c: &Circuit| {
            let mut r: Vec<String> = c.get_view("top3").unwrap().cache.keys().map(|k| k.to_string()).collect();
            r.sort();
            r
        };
        assert_eq!(window(&c), vec!["thread:t7", "thread:t8", "thread:t9"]);

        // Out stays out.
        let d = c.step(ChangeSet {
            changes: vec![Change::update("thread", "t1", {
                let mut r = row(1);
                r["pgn"] = json!("changed");
                r
            })],
        });
        assert!(d.is_empty(), "no membership change, no delta: {d:?}");
        assert_eq!(window(&c).len(), 3);

        // Raised score moves in and evicts t7.
        let d = c.step(ChangeSet {
            changes: vec![Change::update("thread", "t1", {
                let mut r = row(1);
                r["score"] = json!(100);
                r
            })],
        });
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].additions, vec!["thread:t1".to_string()]);
        assert_eq!(d[0].removals, vec!["thread:t7".to_string()]);
        assert_eq!(window(&c), vec!["thread:t1", "thread:t8", "thread:t9"]);

        // Lowered score moves out and t7 backfills.
        let d = c.step(ChangeSet {
            changes: vec![Change::update("thread", "t1", row(1))],
        });
        assert_eq!(d[0].additions, vec!["thread:t7".to_string()]);
        assert_eq!(d[0].removals, vec!["thread:t1".to_string()]);
        assert_eq!(window(&c), vec!["thread:t7", "thread:t8", "thread:t9"]);

        // In-window content change that keeps the order: content update only.
        let d = c.step(ChangeSet {
            changes: vec![Change::update("thread", "t9", {
                let mut r = row(9);
                r["pgn"] = json!("edited");
                r
            })],
        });
        assert_eq!(d[0].updates, vec!["thread:t9".to_string()]);
        assert!(d[0].additions.is_empty() && d[0].removals.is_empty());
    }

    #[test]
    fn compact_drops_dead_bytes_without_changing_results() {
        let mut c = seeded(10);
        c.add_query(top("top3", "thread", 3, "score"), None, None);
        for i in 0..10 {
            c.step(ChangeSet {
                changes: vec![Change::update("thread", &format!("t{i}"), {
                    let mut r = row(i);
                    r["pgn"] = json!("y".repeat(60));
                    r
                })],
            });
        }
        assert!(c.dead_bytes() > 0);
        let hashes = c.compute_table_hashes();
        let reclaimed = c.compact();
        assert!(reclaimed > 0);
        assert_eq!(c.dead_bytes(), 0);
        assert_eq!(c.compute_table_hashes(), hashes);
        let next = c.step(ChangeSet {
            changes: vec![Change::create("thread", "t99", row(99))],
        });
        assert_eq!(records(&c, &next[0]), vec!["thread:t8", "thread:t9", "thread:t99"]);
    }
}

#[cfg(test)]
mod row_version_floor_tests {
    use super::*;
    use serde_json::json;

    fn rv(circuit: &Circuit, key: &str) -> Option<i64> {
        circuit.store.get_record_version_by_key(key)
    }

    fn step(circuit: &mut Circuit, change: Change) {
        circuit.step(ChangeSet { changes: vec![change] });
    }

    #[test]
    fn off_by_default_and_versions_pass_through_unchanged() {
        let mut circuit = Circuit::new();
        assert!(!circuit.monotonic_row_versions());
        step(&mut circuit, Change::create("thread", "a", json!({ "title": "one", "_00_rv": 5 })));
        step(&mut circuit, Change::update("thread", "a", json!({ "title": "two" })));
        // The browser circuit must keep exactly what it was handed.
        assert_eq!(rv(&circuit, "thread:a"), None);
        assert_eq!(circuit.synthesized_row_versions(), 0);
    }

    #[test]
    fn missing_or_stale_version_on_a_stored_row_advances_past_the_stored_one() {
        let mut circuit = Circuit::new();
        circuit.set_monotonic_row_versions(true);
        step(&mut circuit, Change::create("thread", "a", json!({ "title": "one", "_00_rv": 5 })));
        assert_eq!(rv(&circuit, "thread:a"), Some(5));

        // No version at all (what a NONE `_00_version` lookup stamps).
        step(&mut circuit, Change::update("thread", "a", json!({ "title": "two" })));
        assert_eq!(rv(&circuit, "thread:a"), Some(6));

        // A version that went backwards.
        step(&mut circuit, Change::update("thread", "a", json!({ "title": "three", "_00_rv": 3 })));
        assert_eq!(rv(&circuit, "thread:a"), Some(7));

        // A version equal to the stored one.
        step(&mut circuit, Change::update("thread", "a", json!({ "title": "four", "_00_rv": 7 })));
        assert_eq!(rv(&circuit, "thread:a"), Some(8));

        // A genuine advance is kept verbatim, even past the floor.
        step(&mut circuit, Change::update("thread", "a", json!({ "title": "five", "_00_rv": 20 })));
        assert_eq!(rv(&circuit, "thread:a"), Some(20));
        assert_eq!(circuit.synthesized_row_versions(), 3);
        // Exactly one of those three arrived with no `_00_rv` at all; the
        // other two carried one that failed to advance. Only the first kind
        // says anything about the DB-side stamp.
        assert_eq!(circuit.synthesized_row_versions_missing(), 1);
    }

    /// The two causes of a synthesized version must stay countable apart.
    ///
    /// A missing stamp implicates `_00_version` (and its unique index); a
    /// present-but-repeating one does not. Reporting a single pooled number
    /// made the ingest warning name the index unconditionally, which is how a
    /// healthy index ends up being investigated.
    #[test]
    fn a_repeating_version_is_not_counted_as_a_missing_stamp() {
        let mut circuit = Circuit::new();
        circuit.set_monotonic_row_versions(true);
        step(&mut circuit, Change::create("thread", "a", json!({ "title": "one", "_00_rv": 5 })));

        step(&mut circuit, Change::update("thread", "a", json!({ "title": "two", "_00_rv": 5 })));
        assert_eq!(circuit.synthesized_row_versions(), 1);
        assert_eq!(
            circuit.synthesized_row_versions_missing(),
            0,
            "the stamp produced a version, it just repeated"
        );

        step(&mut circuit, Change::update("thread", "a", json!({ "title": "three" })));
        assert_eq!(circuit.synthesized_row_versions(), 2);
        assert_eq!(
            circuit.synthesized_row_versions_missing(),
            1,
            "this one carried no _00_rv at all"
        );
    }

    #[test]
    fn replayed_event_with_identical_content_publishes_nothing() {
        let mut circuit = Circuit::new();
        circuit.set_monotonic_row_versions(true);
        step(&mut circuit, Change::create("thread", "a", json!({ "title": "one", "_00_rv": 5 })));
        // Same body, no version: the digest matches, the store writes nothing.
        step(&mut circuit, Change::update("thread", "a", json!({ "title": "one" })));
        assert_eq!(rv(&circuit, "thread:a"), Some(5));
    }

    #[test]
    fn floor_is_seeded_from_rows_the_circuit_already_holds() {
        // Rows that predate the flag (a restored snapshot) still raise the
        // floor, so a synthesized version beats every version ever published.
        let mut circuit = Circuit::new();
        step(&mut circuit, Change::create("thread", "old", json!({ "title": "x", "_00_rv": 40 })));
        step(&mut circuit, Change::create("thread", "a", json!({ "title": "one", "_00_rv": 2 })));
        circuit.set_monotonic_row_versions(true);
        step(&mut circuit, Change::update("thread", "a", json!({ "title": "two" })));
        assert_eq!(rv(&circuit, "thread:a"), Some(41));
        // The floor keeps climbing: the next synthesis is above the last one.
        step(&mut circuit, Change::update("thread", "old", json!({ "title": "y" })));
        assert_eq!(rv(&circuit, "thread:old"), Some(42));
    }

    #[test]
    fn rows_without_a_stored_version_keep_a_real_incoming_one() {
        let mut circuit = Circuit::new();
        circuit.set_monotonic_row_versions(true);
        // Bootstrapped from `SELECT *`: no `_00_rv` on the row.
        step(&mut circuit, Change::create("thread", "a", json!({ "title": "one" })));
        assert_eq!(rv(&circuit, "thread:a"), None);
        step(&mut circuit, Change::update("thread", "a", json!({ "title": "two", "_00_rv": 13 })));
        assert_eq!(rv(&circuit, "thread:a"), Some(13));
        // ...and get one made up when the event carries none.
        step(&mut circuit, Change::create("thread", "b", json!({ "title": "one" })));
        step(&mut circuit, Change::update("thread", "b", json!({ "title": "two" })));
        assert_eq!(rv(&circuit, "thread:b"), Some(14));
    }

    #[test]
    fn new_rows_and_merges_are_left_alone() {
        let mut circuit = Circuit::new();
        circuit.set_monotonic_row_versions(true);
        step(&mut circuit, Change::create("thread", "a", json!({ "title": "one" })));
        assert_eq!(rv(&circuit, "thread:a"), None, "a new row carries what it was given");
        step(&mut circuit, Change::create("thread", "b", json!({ "title": "one", "_00_rv": 3 })));
        // Merge widens a projected row; it is not a content change to refetch.
        step(&mut circuit, Change::merge("thread", "b", json!({ "extra": "field" })));
        assert_eq!(rv(&circuit, "thread:b"), Some(3));
        assert_eq!(circuit.synthesized_row_versions(), 0);
    }
}

#[cfg(test)]
mod membership_digest_tests {
    use super::*;
    use crate::operator::plan::OperatorPlan;
    use serde_json::json;

    fn scan(id: &str) -> QueryPlan {
        QueryPlan { id: id.to_string(), root: OperatorPlan::Scan { table: "thread".to_string() } }
    }

    fn circuit_with(rows: &[(&str, i64)]) -> Circuit {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("thread");
        for (id, rv) in rows {
            circuit
                .store
                .apply_change(&Change::create("thread", id, json!({ "title": id, "_00_rv": rv })));
        }
        circuit
    }

    #[test]
    fn owners_and_subscribers_are_all_listed_by_canonical_id() {
        let mut circuit = circuit_with(&[("a", 1)]);
        circuit.add_query_with_auth(scan("owner"), None, None, "user:alice".into());
        circuit.attach_subscriber("owner", "_00_query:sub".into(), "user:alice".into());
        circuit.attach_subscriber("owner", "other".into(), "user:bob".into());

        let digests = circuit.membership_digests();
        assert_eq!(digests.keys().cloned().collect::<Vec<_>>(), vec!["other", "owner", "sub"]);
        // Same graph, same identity: same edges, same digest.
        assert_eq!(digests["owner"], digests["sub"]);
        // Same graph, another identity: its edges live in another table.
        assert_ne!(digests["owner"], digests["other"]);
        assert!(digests["owner"].starts_with("m1:"));

        let mut ids = circuit.registration_ids();
        ids.sort();
        assert_eq!(ids, vec!["other", "owner", "sub"]);
    }

    #[test]
    fn a_detached_owner_is_not_a_registration() {
        let mut circuit = circuit_with(&[("a", 1)]);
        circuit.add_query_with_auth(scan("owner"), None, None, String::new());
        circuit.attach_subscriber("owner", "sub".into(), String::new());
        circuit.detach_subscriber("owner");
        assert_eq!(circuit.membership_digests().keys().cloned().collect::<Vec<_>>(), vec!["sub"]);
        assert_eq!(circuit.registration_ids(), vec!["sub".to_string()]);
    }

    #[test]
    fn two_circuits_with_the_same_edges_agree_whatever_their_history() {
        // `last_hash` would differ here: the second circuit reached the same
        // membership through extra steps.
        let mut first = circuit_with(&[("a", 1), ("b", 2)]);
        first.add_query_with_auth(scan("v"), None, None, String::new());

        let mut second = circuit_with(&[("b", 2)]);
        second.add_query_with_auth(scan("v"), None, None, String::new());
        second.step(ChangeSet { changes: vec![Change::create("thread", "z", json!({ "title": "z", "_00_rv": 9 }))] });
        second.step(ChangeSet { changes: vec![Change::delete("thread", "z")] });
        second.step(ChangeSet { changes: vec![Change::create("thread", "a", json!({ "title": "a", "_00_rv": 1 }))] });

        assert_eq!(first.membership_digests(), second.membership_digests());
    }

    #[test]
    fn a_member_row_at_another_version_changes_the_digest() {
        let mut blue = circuit_with(&[("a", 1)]);
        blue.add_query_with_auth(scan("v"), None, None, String::new());
        let mut green = circuit_with(&[("a", 1)]);
        green.add_query_with_auth(scan("v"), None, None, String::new());
        assert_eq!(blue.membership_digests(), green.membership_digests());

        // An update in the handover window: membership unchanged, edge version not.
        green.step(ChangeSet { changes: vec![Change::update("thread", "a", json!({ "title": "new", "_00_rv": 2 }))] });
        assert_ne!(blue.membership_digests()["v"], green.membership_digests()["v"]);
    }
}

#[cfg(test)]
mod bounded_window_tests {
    use super::*;
    use crate::operator::plan::{OperatorPlan, OrderSpec};
    use crate::types::Path;
    use serde_json::json;

    fn window(id: &str, limit: usize, start: usize) -> QueryPlan {
        QueryPlan {
            id: id.to_string(),
            root: OperatorPlan::Limit {
                input: Box::new(OperatorPlan::Scan { table: "game".to_string() }),
                limit,
                start,
                order_by: Some(vec![OrderSpec { field: Path::new("rank"), direction: "ASC".into() }]),
            },
        }
    }

    fn sorted_ids(live: &std::collections::BTreeMap<String, i64>, limit: usize, start: usize) -> Vec<String> {
        let mut rows: Vec<(i64, String)> = live.iter().map(|(id, rank)| (*rank, format!("game:{id}"))).collect();
        rows.sort();
        let mut ids: Vec<String> = rows.into_iter().skip(start).take(limit).map(|(_, id)| id).collect();
        ids.sort();
        ids
    }

    fn view_ids(circuit: &Circuit, id: &str) -> Vec<String> {
        let mut ids = circuit.view_keys(id);
        ids.sort();
        ids
    }

    /// Draining a deep window past its slack makes the circuit prime the view
    /// again from the store, and it stays exact the whole way down.
    #[test]
    fn a_drained_window_is_primed_again_and_stays_exact() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("game");
        let mut live = std::collections::BTreeMap::new();
        for i in 0..1_000i64 {
            let id = format!("g{i}");
            let rank = (i * 7919) % 1_000;
            circuit.store.apply_change(&Change::create("game", &id, json!({ "rank": rank })));
            live.insert(id, rank);
        }
        let (limit, start) = (10, 20);
        circuit.add_query_with_auth(window("w", limit, start), None, None, String::new());
        assert_eq!(view_ids(&circuit, "w"), sorted_ids(&live, limit, start));

        let mut republished = 0;
        for _ in 0..60 {
            // Delete the row at the head of the window each time.
            let mut rows: Vec<(i64, String)> = live.iter().map(|(id, rank)| (*rank, id.clone())).collect();
            rows.sort();
            let victim = rows[start].1.clone();
            live.remove(&victim);
            let deltas = circuit.step(ChangeSet { changes: vec![Change::delete("game", &victim)] });
            if deltas.iter().any(|d| d.query_id == "w" && d.initial) {
                republished += 1;
            }
            assert_eq!(view_ids(&circuit, "w"), sorted_ids(&live, limit, start));
        }
        assert!(republished > 0, "draining past the slack should have primed the view again");
    }
}

#[cfg(test)]
mod index_tests {
    //! Views planned over mirrored indexes against the same views built as
    //! written: identical membership and deltas through random churn.
    use super::*;
    use crate::circuit::index::IndexDef;
    use crate::operator::plan::{OperatorPlan, OrderSpec, Projection};
    use crate::operator::predicate::Predicate;
    use crate::types::Path;
    use serde_json::{json, Value};

    /// xorshift: deterministic, no dependency.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn def(name: &str, fields: &[&str]) -> IndexDef {
        IndexDef { name: name.into(), fields: fields.iter().map(|f| f.to_string()).collect() }
    }

    fn game_indexes() -> Vec<IndexDef> {
        vec![
            def("game_database_sort", &["database", "sort_index"]),
            def("game_database", &["database"]),
            def("game_owner_db_sort", &["owner", "database", "sort_index"]),
            def("game_created", &["created_at"]),
            def("game_database_sort_created", &["database", "sort_index", "created_at"]),
            def("game_title", &["title"]),
        ]
    }

    fn meta(indexes: Vec<IndexDef>) -> TableMeta {
        TableMeta { permission: "true".into(), indexes, ..Default::default() }
    }

    fn eq(field: &str, value: Value) -> Predicate {
        Predicate::Eq { field: Path::new(field), value }
    }

    fn param(name: &str) -> Value {
        json!({ "$param": name })
    }

    fn scan() -> OperatorPlan {
        OperatorPlan::Scan { table: "game".into() }
    }

    fn filter(input: OperatorPlan, predicate: Predicate) -> OperatorPlan {
        OperatorPlan::Filter { input: Box::new(input), predicate }
    }

    fn order(fields: &[(&str, &str)]) -> Option<Vec<OrderSpec>> {
        Some(fields.iter().map(|(f, d)| OrderSpec { field: Path::new(f), direction: d.to_string() }).collect())
    }

    fn limit(input: OperatorPlan, limit: usize, start: usize, order_by: Option<Vec<OrderSpec>>) -> OperatorPlan {
        OperatorPlan::Limit { input: Box::new(input), limit, start, order_by }
    }

    /// The views under test: plan, params, and whether it should come out
    /// index-backed.
    fn views() -> Vec<(&'static str, OperatorPlan, Value, bool)> {
        let db = filter(scan(), eq("database", param("database")));
        vec![
            (
                "asc",
                limit(db.clone(), 7, 0, order(&[("sort_index", "ASC"), ("id", "ASC")])),
                json!({ "database": "game_database:d1" }),
                true,
            ),
            (
                "asc_deep",
                limit(db.clone(), 5, 9, order(&[("sort_index", "ASC")])),
                json!({ "database": "game_database:d2" }),
                true,
            ),
            (
                "desc",
                limit(db.clone(), 6, 3, order(&[("sort_index", "DESC")])),
                json!({ "database": "game_database:d1" }),
                true,
            ),
            ("unordered", limit(db.clone(), 8, 2, None), json!({ "database": "game_database:d3" }), true),
            (
                "literal_two_eqs",
                limit(
                    filter(filter(scan(), eq("database", json!("game_database:d2"))), eq("owner", param("auth.id"))),
                    6,
                    1,
                    order(&[("sort_index", "ASC")]),
                ),
                json!({ "auth": { "id": "user:u1" } }),
                true,
            ),
            (
                "gated",
                limit(
                    filter(
                        db.clone(),
                        Predicate::And {
                            predicates: vec![
                                Predicate::ParamEq { param: "access".into(), value: json!("account") },
                                Predicate::True,
                            ],
                        },
                    ),
                    5,
                    0,
                    order(&[("sort_index", "ASC")]),
                ),
                json!({ "database": "game_database:d1", "access": "account" }),
                true,
            ),
            (
                "gate_closed",
                limit(
                    filter(db.clone(), Predicate::ParamEq { param: "access".into(), value: json!("account") }),
                    5,
                    0,
                    order(&[("sort_index", "ASC")]),
                ),
                json!({ "database": "game_database:d1", "access": "anon" }),
                true,
            ),
            (
                "projected",
                limit(
                    OperatorPlan::Project { input: Box::new(db.clone()), projections: vec![Projection::All] },
                    6,
                    0,
                    order(&[("sort_index", "ASC")]),
                ),
                json!({ "database": "game_database:d2" }),
                true,
            ),
            (
                "ranged_scan",
                filter(
                    db.clone(),
                    Predicate::Gt { field: Path::new("sort_index"), value: json!(10) },
                ),
                json!({ "database": "game_database:d1" }),
                true,
            ),
            (
                "ranged_window",
                limit(
                    filter(db.clone(), Predicate::Lt { field: Path::new("sort_index"), value: json!(15) }),
                    4,
                    0,
                    order(&[("sort_index", "ASC")]),
                ),
                json!({ "database": "game_database:d3" }),
                true,
            ),
            (
                "mixed_directions",
                limit(db.clone(), 5, 0, order(&[("sort_index", "ASC"), ("created_at", "DESC")])),
                json!({ "database": "game_database:d1" }),
                true,
            ),
            (
                // WhitePawn's game list: mixed directions.
                "mixed_deep",
                limit(db.clone(), 6, 7, order(&[("sort_index", "ASC"), ("created_at", "DESC"), ("id", "ASC")])),
                json!({ "database": "game_database:d2" }),
                true,
            ),
            (
                "desc_asc",
                limit(db.clone(), 5, 2, order(&[("sort_index", "DESC"), ("created_at", "ASC")])),
                json!({ "database": "game_database:d3" }),
                true,
            ),
            // The record key is not a mirrored index: these report none.
            ("by_id", filter(scan(), eq("id", param("id"))), json!({ "id": "game:g3" }), false),
            (
                "by_id_window",
                limit(filter(scan(), eq("id", param("id"))), 1, 0, None),
                json!({ "id": "game:g5" }),
                false,
            ),
            ("by_id_other_table", filter(scan(), eq("id", json!("user:g3"))), json!({}), false),
            (
                // Club scope: one range per collection.
                "or_databases",
                limit(
                    filter(
                        scan(),
                        Predicate::Or { predicates: vec![eq("database", json!("game_database:d1")), eq("database", param("database"))] },
                    ),
                    6,
                    2,
                    order(&[("sort_index", "ASC"), ("created_at", "DESC")]),
                ),
                json!({ "database": "game_database:d3" }),
                true,
            ),
            (
                // Contact scope: the owner's games by either side's name.
                "owner_or_titles",
                filter(
                    filter(scan(), eq("owner", json!("user:u1"))),
                    Predicate::Or { predicates: vec![eq("title", json!("t1")), eq("title", json!("t2")), eq("title", param("title"))] },
                ),
                json!({ "title": "t3" }),
                true,
            ),
            (
                // A branch with nothing an index answers: no union.
                "or_unindexable",
                filter(
                    scan(),
                    Predicate::Or {
                        predicates: vec![eq("title", json!("t1")), Predicate::Gt { field: Path::new("created_at"), value: json!(40) }],
                    },
                ),
                json!({}),
                false,
            ),
            (
                "id_desc",
                limit(db.clone(), 5, 0, order(&[("sort_index", "ASC"), ("id", "DESC")])),
                json!({ "database": "game_database:d1" }),
                true,
            ),
            ("missing_param", limit(db.clone(), 5, 0, order(&[("sort_index", "ASC")])), json!({}), false),
            ("whole_table_by_title", limit(scan(), 5, 3, order(&[("title", "DESC")])), json!({}), true),
            ("no_index", limit(scan(), 5, 0, order(&[("owner", "ASC")])), json!({}), false),
        ]
    }

    fn random_row(rng: &mut Rng) -> Value {
        let database = match rng.below(10) {
            0..=2 => json!("game_database:d1"),
            3..=5 => json!("game_database:d2"),
            6..=7 => json!("game_database:d3"),
            8 => Value::Null,
            _ => json!(7),
        };
        let sort_index = match rng.below(12) {
            0 => Value::Null,
            1 => json!(rng.below(20) as f64 + 0.5),
            2 => json!("zz"),
            _ => json!(rng.below(20)),
        };
        let mut row = json!({
            "database": database,
            "sort_index": sort_index,
            "owner": format!("user:u{}", rng.below(3)),
            "created_at": rng.below(50),
            "title": format!("t{}", rng.below(30)),
        });
        if rng.below(15) == 0 {
            row.as_object_mut().unwrap().remove("sort_index");
        }
        row
    }

    fn random_change(rng: &mut Rng, ids: u64) -> Change {
        let id = format!("g{}", rng.below(ids));
        match rng.below(10) {
            0..=3 => Change::create("game", &id, random_row(rng)),
            4..=6 => Change::update("game", &id, random_row(rng)),
            7 => Change::merge("game", &id, json!({ "title": format!("t{}", rng.below(30)) })),
            8 => Change::merge("game", &id, json!({ "sort_index": rng.below(20) })),
            _ => Change::delete("game", &id),
        }
    }

    fn sorted(mut v: Vec<String>) -> Vec<String> {
        v.sort();
        v
    }

    /// Additions, removals and updates for `id` this step, or nothing when
    /// either side republished the view whole (a TopK reprime): the views'
    /// membership is compared after every step regardless.
    fn comparable(a: &[ViewDelta], b: &[ViewDelta], id: &str) -> bool {
        !a.iter().chain(b).any(|d| d.query_id == id && d.initial)
    }

    fn shape(deltas: &[ViewDelta], id: &str) -> (Vec<String>, Vec<String>, Vec<String>) {
        let mut out = (Vec::new(), Vec::new(), Vec::new());
        for d in deltas.iter().filter(|d| d.query_id == id) {
            out.0.extend(d.additions.iter().cloned());
            out.1.extend(d.removals.iter().cloned());
            out.2.extend(d.updates.iter().cloned());
        }
        (sorted(out.0), sorted(out.1), sorted(out.2))
    }

    /// Windows checked against the rows themselves.
    const ORACLE_VIEWS: [&str; 5] = ["asc", "asc_deep", "desc", "mixed_deep", "desc_asc"];

    /// A window computed straight from the rows.
    fn oracle(circuit: &Circuit, id: &str) -> Vec<String> {
        use crate::operator::top_k::SortableValue;
        let (db, limit, start, order): (&str, usize, usize, &[(&str, bool)]) = match id {
            "asc" => ("game_database:d1", 7, 0, &[("sort_index", false)]),
            "asc_deep" => ("game_database:d2", 5, 9, &[("sort_index", false)]),
            "desc" => ("game_database:d1", 6, 3, &[("sort_index", true)]),
            "mixed_deep" => ("game_database:d2", 6, 7, &[("sort_index", false), ("created_at", true)]),
            "desc_asc" => ("game_database:d3", 5, 2, &[("sort_index", true), ("created_at", false)]),
            _ => return vec![],
        };
        let coll = circuit.store.get_collection("game").unwrap();
        let mut rows: Vec<(Vec<SortableValue>, String)> = coll
            .membership()
            .keys()
            .filter_map(|key| {
                let row = circuit.store.get_row_by_key(key);
                (row.get("database").as_str() == Some(db)).then(|| {
                    let sort = order.iter().map(|(f, desc)| SortableValue::from_value(row.get(f), *desc)).collect();
                    (sort, key.to_string())
                })
            })
            .collect();
        rows.sort();
        sorted(rows.into_iter().skip(start).take(limit).map(|(_, k)| k).collect())
    }

    fn register_all(circuit: &mut Circuit) {
        for (id, plan, params, _) in views() {
            circuit.add_query_with_auth(QueryPlan { id: id.into(), root: plan }, Some(params), None, String::new());
        }
    }

    fn assert_same(indexed: &Circuit, plain: &Circuit, context: &str) {
        for (id, ..) in views() {
            assert_eq!(
                sorted(indexed.view_keys(id)),
                sorted(plain.view_keys(id)),
                "view {id} diverged {context}"
            );
        }
    }

    #[test]
    fn index_backed_views_match_the_plan_as_written_through_churn() {
        let seeds: u64 = std::env::var("IDX_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(6);
        for seed in 1..=seeds {
            let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ seed);
            let ids = 40 + seed * 15;
            let mut indexed = Circuit::new();
            let mut plain = Circuit::new();
            for c in [&mut indexed, &mut plain] {
                c.store.ensure_collection("game");
            }
            indexed.set_table_meta("game", meta(game_indexes()));
            plain.set_table_meta("game", meta(Vec::new()));
            for _ in 0..ids {
                let change = random_change(&mut rng, ids);
                indexed.store.apply_change(&change);
                plain.store.apply_change(&change);
            }
            register_all(&mut indexed);
            register_all(&mut plain);
            for (id, _, _, backed) in views() {
                assert_eq!(!indexed.view_index_uses(id).is_empty(), backed, "view {id} index choice");
                assert!(plain.view_index_uses(id).is_empty());
            }
            assert_same(&indexed, &plain, &format!("after registration, seed {seed}"));

            for step in 0..400 {
                let n = 1 + rng.below(4) as usize;
                let changes: Vec<Change> = (0..n).map(|_| random_change(&mut rng, ids)).collect();
                let a = indexed.step(ChangeSet { changes: changes.clone() });
                let b = plain.step(ChangeSet { changes });
                for (id, ..) in views() {
                    if comparable(&a, &b, id) {
                        assert_eq!(shape(&a, id), shape(&b, id), "view {id} delta diverged at step {step}, seed {seed}");
                    }
                }
                // Both sides against the rows themselves, not just each other.
                for id in ORACLE_VIEWS {
                    assert_eq!(sorted(plain.view_keys(id)), oracle(&plain, id), "view {id} wrong at step {step}, seed {seed}");
                }
                assert_same(&indexed, &plain, &format!("at step {step}, seed {seed}"));
            }
        }
    }

    #[test]
    fn indexes_defined_and_dropped_upstream_replan_live_views() {
        let mut rng = Rng(0xDEAD_BEEF);
        let ids = 80;
        let mut indexed = Circuit::new();
        let mut plain = Circuit::new();
        for c in [&mut indexed, &mut plain] {
            c.store.ensure_collection("game");
            c.set_table_meta("game", meta(Vec::new()));
        }
        for _ in 0..ids {
            let change = random_change(&mut rng, ids);
            indexed.store.apply_change(&change);
            plain.store.apply_change(&change);
        }
        register_all(&mut indexed);
        register_all(&mut plain);
        assert!(indexed.view_index_uses("asc").is_empty());

        let churn = |indexed: &mut Circuit, plain: &mut Circuit, rng: &mut Rng, phase: &str| {
            for step in 0..150 {
                let changes: Vec<Change> = (0..2).map(|_| random_change(rng, ids)).collect();
                let a = indexed.step(ChangeSet { changes: changes.clone() });
                let b = plain.step(ChangeSet { changes });
                for (id, ..) in views() {
                    if comparable(&a, &b, id) {
                        assert_eq!(shape(&a, id), shape(&b, id), "view {id} delta diverged at {phase} step {step}");
                    }
                }
                assert_same(indexed, plain, &format!("{phase} step {step}"));
            }
        };
        churn(&mut indexed, &mut plain, &mut rng, "before any index");

        // Someone runs DEFINE INDEX upstream: the next schema read re-plans.
        indexed.set_table_meta("game", meta(game_indexes()));
        assert!(!indexed.view_index_uses("asc").is_empty());
        assert_same(&indexed, &plain, "right after the index appeared");
        let built = indexed.store.get_collection("game").unwrap().built_indexes();
        assert!(built.contains(&"game_database_sort".to_string()), "built: {built:?}");
        churn(&mut indexed, &mut plain, &mut rng, "with indexes");

        // REMOVE INDEX upstream: views fall back and the index memory goes.
        indexed.set_table_meta("game", meta(vec![def("game_created", &["created_at"])]));
        assert!(indexed.view_index_uses("asc").is_empty());
        assert!(indexed.store.get_collection("game").unwrap().built_indexes().is_empty());
        assert_same(&indexed, &plain, "right after the index went");
        churn(&mut indexed, &mut plain, &mut rng, "after the drop");
    }

    #[test]
    fn prewarm_builds_only_selected_indexes_for_empty_sparse_and_hot_ranges() {
        let mut c = Circuit::new();
        c.store.ensure_collection("game");
        c.set_table_meta("game", meta(game_indexes()));
        for i in 0..128 {
            c.load([Record::new("game", &format!("g{i:03}"), json!({
                "database": if i < 2 { "game_database:sparse" } else { "game_database:hot" },
                "sort_index": i,
            }))]);
        }
        let plan = |id: &str| QueryPlan {
            id: id.into(),
            root: limit(filter(scan(), eq("database", param("database"))), 50, 0,
                order(&[("sort_index", "ASC")])),
        };
        let empty_params = json!({ "database": "game_database:empty" });
        let first = c.prewarm_query_indexes(&plan("empty"), Some(&empty_params));
        assert_eq!((first.indexes_built, first.rows_indexed), (1, 128));
        assert!(c.view_ids().is_empty(), "prewarming must not register a view");
        assert_eq!(c.store.get_collection("game").unwrap().built_indexes(), vec!["game_database_sort"]);
        // Cold construction establishes shared row keys once. Empty and
        // sparse windows below reuse that backing set and the built index.
        assert!(c.store.get_collection("game").unwrap().membership_built());

        for (id, db, count) in [("empty", "empty", 0), ("sparse", "sparse", 2), ("hot", "hot", 50)] {
            let params = json!({ "database": format!("game_database:{db}") });
            assert_eq!(c.prewarm_query_indexes(&plan(id), Some(&params)), IndexBuildStats::default());
            let (_, timings) = c.add_query_with_auth_timed(plan(id), Some(params), None, String::new());
            assert_eq!(timings.indexes_built, 0, "prewarmed registration must not rebuild");
            assert_eq!(c.view_keys(id).len(), count);
        }
        assert_eq!(c.prewarm_active_indexes(), IndexBuildStats::default());
        c.remove_query("empty");
        c.remove_query("sparse");
        assert_eq!(c.store.get_collection("game").unwrap().built_indexes(), vec!["game_database_sort"]);
        c.remove_query("hot");
        assert_eq!(
            c.store.get_collection("game").unwrap().built_indexes(),
            vec!["game_database_sort"],
            "the final view leaves the index warm for the idle grace"
        );
        c.set_index_idle_release(std::time::Duration::ZERO);
        c.release_unused_indexes();
        assert!(c.store.get_collection("game").unwrap().built_indexes().is_empty(), "released past the grace");
        assert_eq!(c.prewarm_query_indexes(&plan("again"), Some(&empty_params)).indexes_built, 1);
    }

    #[test]
    fn a_stepped_prewarm_lets_writes_in_and_registers_without_a_build() {
        let make = |indexes: Vec<IndexDef>| {
            let mut c = Circuit::new();
            c.store.ensure_collection("game");
            c.set_table_meta("game", meta(indexes));
            c
        };
        let mut indexed = make(game_indexes());
        let mut plain = make(Vec::new());
        for i in 0..3_000u64 {
            let record = Record::new("game", &format!("g{i}"), json!({
                "database": if i % 3 == 0 { "game_database:hot" } else { "game_database:cold" },
                "sort_index": (i * 7_919) % 3_000,
            }));
            indexed.load([record.clone()]);
            plain.load([record]);
        }
        let plan = QueryPlan {
            id: "w".into(),
            root: limit(filter(scan(), eq("database", param("database"))), 50, 100,
                order(&[("sort_index", "ASC"), ("id", "ASC")])),
        };
        let params = json!({ "database": "game_database:hot" });
        let mut steps = 0i64;
        loop {
            let (done, _) = indexed.prewarm_query_indexes_step(&plan, Some(&params), std::time::Duration::ZERO);
            assert!(indexed.view_ids().is_empty(), "prewarming must not register a view");
            if done {
                break;
            }
            steps += 1;
            // Between steps a host holds no lock, so writes land: a new row
            // inside the window, a row moved into the list, one moved out.
            let changes = vec![
                Change::create("game", &format!("n{steps}"), json!({ "database": "game_database:hot", "sort_index": 150 + steps })),
                Change::update("game", &format!("g{}", steps * 3 + 1), json!({ "database": "game_database:hot", "sort_index": 160 })),
                Change::update("game", &format!("g{}", steps * 3), json!({ "database": "game_database:cold", "sort_index": 0 })),
            ];
            indexed.step(ChangeSet { changes: changes.clone() });
            plain.step(ChangeSet { changes });
        }
        assert!(steps >= 4, "the build should take several steps, took {steps}");
        let (_, timings) = indexed.add_query_with_auth_timed(plan.clone(), Some(params.clone()), None, String::new());
        assert_eq!(timings.indexes_built, 0, "the stepped prewarm left nothing to build");
        assert!(!indexed.view_index_uses("w").is_empty(), "the view reads the index");
        plain.add_query(plan, Some(params), None);
        assert_eq!(indexed.view_keys("w").len(), 50);
        assert_eq!(sorted(indexed.view_keys("w")), sorted(plain.view_keys("w")));
    }

    #[test]
    fn schema_prewarm_reuses_active_indexes_and_rebuilds_changed_definitions() {
        let mut c = Circuit::new();
        c.store.ensure_collection("game");
        c.set_table_meta("game", meta(Vec::new()));
        for i in 0..16 {
            c.load([Record::new("game", &format!("g{i}"), json!({
                "database": "game_database:hot", "sort_index": i, "created_at": 16 - i,
            }))]);
        }
        let plan = QueryPlan {
            id: "window".into(),
            root: limit(filter(scan(), eq("database", param("database"))), 5, 0,
                order(&[("sort_index", "ASC")])),
        };
        c.add_query(plan, Some(json!({ "database": "game_database:hot" })), None);
        let before = sorted(c.view_keys("window"));
        let builds = c.set_table_meta_timed("game", meta(game_indexes()));
        assert_eq!((builds.indexes_built, builds.rows_indexed), (1, 16));
        assert_eq!(sorted(c.view_keys("window")), before);
        assert_eq!(c.prewarm_active_indexes(), IndexBuildStats::default());
        assert_eq!(c.set_table_meta_timed("game", meta(game_indexes())), IndexBuildStats::default());

        // Reuse the name with a different definition: the source binding must
        // be replaced, or it silently rebuilds the obsolete index on a write.
        let changed = def("game_database_sort", &["database", "sort_index", "created_at"]);
        let builds = c.set_table_meta_timed("game", meta(vec![changed.clone()]));
        assert_eq!(builds.indexes_built, 1);
        c.step(ChangeSet { changes: vec![Change::update("game", "g0", json!({
            "database": "game_database:hot", "sort_index": 100, "created_at": 0,
        }))] });
        assert_eq!(c.store.get_collection("game").unwrap().prewarm_index(&changed), IndexBuildStats::default(),
            "the graph must keep using the new definition");
    }

    #[test]
    fn denied_window_prewarm_does_not_wait_for_the_first_live_change() {
        let mut c = Circuit::new();
        c.store.ensure_collection("game");
        c.set_table_meta("game", meta(game_indexes()));
        c.load([Record::new("game", "a", json!({ "database": "game_database:hot", "sort_index": 1 }))]);
        let plan = QueryPlan {
            id: "denied".into(),
            root: limit(filter(scan(), Predicate::And { predicates: vec![
                eq("database", param("database")),
                Predicate::ParamEq { param: "access".into(), value: json!("account") },
            ] }), 5, 0, order(&[("sort_index", "ASC")])),
        };
        let (_, timings) = c.add_query_with_auth_timed(plan, Some(json!({
            "database": "game_database:hot", "access": "denied",
        })), None, String::new());
        assert!(c.view_keys("denied").is_empty());
        assert_eq!((timings.indexes_built, timings.rows_indexed), (1, 1));
        assert_eq!(c.prewarm_active_indexes(), IndexBuildStats::default());
    }

    /// The longest a first index build holds the store, one pass against
    /// steps: 1M games with a PGN-sized body each. `cargo test --release -p
    /// ssp --lib stepped_index_build_scale -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn stepped_index_build_scale() {
        let rows = 1_000_000u64;
        let pgn = "1. e4 e5 2. Nf3 Nc6 3. Bb5 a6 ".repeat(40);
        let build = || {
            let mut c = Circuit::new();
            c.store.ensure_collection("game");
            c.set_table_meta("game", meta(vec![def("game_database_sort", &["database", "sort_index"])]));
            for i in 0..rows {
                c.store.apply_change(&Change::create(
                    "game",
                    &format!("{i:020}"),
                    json!({ "database": format!("game_database:{:020}", i % 300), "sort_index": (i * 7919) % rows, "pgn": pgn }),
                ));
            }
            c
        };
        let plan = QueryPlan {
            id: "w".into(),
            root: limit(filter(scan(), eq("database", param("database"))), 50, 0,
                order(&[("sort_index", "ASC"), ("id", "ASC")])),
        };
        let params = json!({ "database": format!("game_database:{:020}", 0) });

        let c = build();
        let t = Instant::now();
        let stats = c.prewarm_query_indexes(&plan, Some(&params));
        eprintln!("one pass: {:?} held, {} rows", t.elapsed(), stats.rows_indexed);

        let c = build();
        let budget = std::time::Duration::from_millis(25);
        let (mut steps, mut longest, t) = (0, std::time::Duration::ZERO, Instant::now());
        loop {
            let s = Instant::now();
            let (done, _) = c.prewarm_query_indexes_step(&plan, Some(&params), budget);
            longest = longest.max(s.elapsed());
            steps += 1;
            if done {
                break;
            }
        }
        eprintln!("stepped: {steps} steps, longest {longest:?} held, {:?} in all", t.elapsed());
    }

    /// WhitePawn scale: what a replacement SSP spends rebuilding the indexes
    /// its predecessor held on a 750k-row `game` table, against the stepped
    /// build a registration runs when the index is not there.
    /// `cargo test --release -p ssp --lib index_prebuild_scale -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn index_prebuild_scale() {
        use std::time::Duration;
        let indexes = vec![
            def("game_white", &["white", "date"]),
            def("game_black", &["black", "date"]),
            def("game_owner_source", &["owner", "source"]),
        ];
        let build = || {
            let mut c = Circuit::new();
            c.store.ensure_collection("game");
            c.set_table_meta("game", meta(indexes.clone()));
            for i in 0..750_000u64 {
                let source = ["lichess", "chesscom", "pgn"][(i % 3) as usize];
                c.store.apply_change(&Change::create(
                    "game",
                    &format!("{:026}", i * 7_919 % 1_000_003),
                    json!({
                        "white": format!("user:{:020}", i * 31 % 50_000),
                        "black": format!("user:{:020}", i * 17 % 50_000),
                        "owner": format!("user:{:020}", i % 2_000),
                        "source": source,
                        "date": format!("2026-{:02}-{:02}T{:02}:00:00Z", 1 + i % 12, 1 + i % 28, i % 24),
                        "event": "Casual game", "result": "1-0", "moves": "e4 e5 Nf3 Nc6 Bb5 a6",
                    }),
                ));
            }
            c
        };
        let rss_mb = || {
            let out = std::process::Command::new("ps").args(["-o", "rss=", "-p", &std::process::id().to_string()]).output().unwrap();
            String::from_utf8_lossy(&out.stdout).trim().parse::<f64>().unwrap_or(0.0) / 1024.0
        };
        let t = Instant::now();
        let replacement = build();
        eprintln!("loaded 750k rows in {:?}", t.elapsed());
        let base = rss_mb();
        let t = Instant::now();
        for index in &indexes {
            let t1 = Instant::now();
            let outcome = replacement.prebuild_held_index("game", &index.name, &index.fields, Duration::ZERO);
            assert!(matches!(outcome, PrebuildOutcome::Built(_)), "{outcome:?}");
            eprintln!("prebuild {}: {:?}", index.name, t1.elapsed());
        }
        eprintln!("prebuild all three: {:?}, rss +{:.0} MB", t.elapsed(), rss_mb() - base);
        for held in replacement.held_indexes() {
            eprintln!("  {} rows {} recorded {:.0} MB", held.name, held.rows, held.bytes as f64 / 1048576.0);
        }
        drop(replacement);

        // What a registration pays instead, a 25 ms step at a time.
        let lazy = build();
        let collection = lazy.store.get_collection("game").unwrap();
        for index in &indexes {
            let t1 = Instant::now();
            let mut steps = 0;
            while !collection.build_index_step(index, Duration::from_millis(25)).0 {
                steps += 1;
            }
            eprintln!("stepped {}: {:?} over {steps} steps", index.name, t1.elapsed());
        }
    }

    /// Customer scale: 1M games, 422k of them in one database, a scroll of
    /// windowed registrations over it. `cargo test --release -p ssp --lib
    /// index_scale -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn index_scale() {
        let build = |indexes: Vec<IndexDef>| {
            let mut c = Circuit::new();
            c.store.ensure_collection("game");
            c.set_table_meta("game", meta(indexes));
            for i in 0..1_000_000u64 {
                let db = if i % 100 < 42 { 0 } else { 1 + i % 200 };
                c.store.apply_change(&Change::create(
                    "game",
                    &format!("{i:020}"),
                    json!({ "database": format!("game_database:{db:020}"), "sort_index": (i * 7919) % 1_000_000, "white": "someone", "black": "else" }),
                ));
            }
            c
        };
        let window = |n: usize| QueryPlan {
            id: format!("w{n}"),
            root: limit(
                filter(scan(), eq("database", param("database"))),
                50,
                n * 50,
                order(&[("sort_index", "ASC"), ("id", "ASC")]),
            ),
        };
        let params = json!({ "database": format!("game_database:{:020}", 0) });
        let rss_mb = || {
            let out = std::process::Command::new("ps")
                .args(["-o", "rss=", "-p", &std::process::id().to_string()])
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout).trim().parse::<f64>().unwrap_or(0.0) / 1024.0
        };
        let only = std::env::var("IDX_ONLY").ok();
        for (label, indexes) in [("plain", Vec::new()), ("indexed", vec![def("game_database_sort", &["database", "sort_index"])])] {
            if only.as_deref().is_some_and(|o| o != label) {
                continue;
            }
            let mut c = build(indexes);
            let base = rss_mb();
            let t = Instant::now();
            for n in 0..20 {
                let t1 = Instant::now();
                c.add_query_with_auth(window(n * 40), Some(params.clone()), None, String::new());
                if n < 2 {
                    eprintln!("{label}: registration {n} {:?}", t1.elapsed());
                }
            }
            eprintln!("{label}: 20 registrations {:?}", t.elapsed());
            let t = Instant::now();
            let by_id = QueryPlan { id: "by_id".into(), root: filter(scan(), eq("id", param("id"))) };
            c.add_query_with_auth(by_id, Some(json!({ "id": format!("game:{:020}", 4242) })), None, String::new());
            assert_eq!(c.view_keys("by_id").len(), 1);
            eprintln!("{label}: by-id registration {:?}", t.elapsed());
            let t = Instant::now();
            for step in 0..20u64 {
                let changes = (0..50u64)
                    .map(|j| {
                        Change::create(
                            "game",
                            &format!("n{step}_{j}"),
                            json!({ "database": format!("game_database:{:020}", 0), "sort_index": (step * 50 + j) * 997 % 1_000_000 }),
                        )
                    })
                    .collect();
                c.step(ChangeSet { changes });
            }
            eprintln!("{label}: 20 ingest steps of 50 rows {:?}", t.elapsed());
            let t = Instant::now();
            for step in 0..10u64 {
                let changes = (0..250u64)
                    .map(|j| {
                        let i = (step * 250 + j) * 100; // i % 100 == 0: in d000
                        Change::update(
                            "game",
                            &format!("{i:020}"),
                            json!({ "database": format!("game_database:{:020}", 0), "sort_index": (i * 31 + step) % 1_000_000, "white": "someone", "black": "else" }),
                        )
                    })
                    .collect();
                c.step(ChangeSet { changes });
            }
            eprintln!("{label}: 10 update steps of 250 rows {:?}", t.elapsed());
            let coll = c.store.get_collection("game").unwrap();
            eprintln!(
                "{label}: index bytes {:.1} MB, operator state {:.1} MB, RSS {:.0} MB over the loaded rows",
                coll.secondary_index_bytes() as f64 / 1e6,
                c.graphs.values().map(Graph::state_bytes).sum::<usize>() as f64 / 1e6,
                rss_mb() - base
            );
        }
    }

    /// WhitePawn's real lists, through the real registration path (converter
    /// + permission injection), pick the index their migration added.
    #[test]
    fn whitepawn_lists_pick_their_indexes() {
        use crate::service::view::prepare_registration_dbsp;
        let tables = ["game", "notification", "contact", "player_name", "user"];
        let mut perms: HashMap<String, String> = tables.iter().map(|t| (t.to_string(), "true".to_string())).collect();
        perms.insert(
            "notification".into(),
            r#"$access IN ["account", "_00_impersonate"] AND recipient = $auth.id"#.into(),
        );
        let mut c = Circuit::new();
        for t in tables {
            c.store.ensure_collection(t);
            c.set_table_meta(t, TableMeta { permission: perms[t].clone(), ..Default::default() });
        }
        c.set_table_meta(
            "game",
            TableMeta {
                permission: "true".into(),
                indexes: vec![
                    def("game_database_sort", &["database", "sort_index"]),
                    def("game_database_sort_date", &["database", "sort_index", "date"]),
                    def("game_owner_date", &["owner", "date"]),
                    def("game_owner_sort_date", &["owner", "sort_index", "date"]),
                    def("game_white", &["white"]),
                    def("game_black", &["black"]),
                ],
                ..Default::default()
            },
        );
        c.set_table_meta(
            "notification",
            TableMeta { permission: perms["notification"].clone(), indexes: vec![def("notification_recipient_updated", &["recipient", "updated_ms"])], ..Default::default() },
        );
        c.set_table_meta(
            "contact",
            TableMeta { permission: "true".into(), indexes: vec![def("contact_owner_rank", &["owner", "game_count", "display_name"])], ..Default::default() },
        );
        let cases: Vec<(&str, &str, Value, Vec<&str>)> = vec![
            (
                "filtered_list",
                "SELECT *, (SELECT id, name FROM player_name WHERE id=$parent.white LIMIT 1)[0] AS white, (SELECT id, name FROM player_name WHERE id=$parent.black LIMIT 1)[0] AS black FROM game WHERE database = $database ORDER BY sort_index asc, date desc, id asc LIMIT 50 START 100;",
                json!({ "database": "game_database:a" }),
                vec!["game_database_sort_date"],
            ),
            (
                "game_list",
                "SELECT * FROM game WHERE database = $database ORDER BY sort_index asc, id asc LIMIT 50 START 50;",
                json!({ "database": "game_database:a" }),
                vec!["game_database_sort"],
            ),
            (
                "all_games",
                "SELECT * FROM game WHERE owner = $owner ORDER BY sort_index asc, date desc, id asc LIMIT 50;",
                json!({ "owner": "user:u" }),
                vec!["game_owner_sort_date"],
            ),
            (
                "contact_games",
                "SELECT * FROM game WHERE owner = $owner AND (white = $p OR black = $p) ORDER BY sort_index asc, date desc, id asc LIMIT 50;",
                json!({ "owner": "user:u", "p": "player_name:x" }),
                vec!["game_white", "game_black"],
            ),
            (
                "inbox",
                "SELECT id, kind, updated_ms FROM notification ORDER BY updated_ms desc LIMIT 50;",
                json!({ "auth": { "id": "user:u" }, "access": "account" }),
                vec!["notification_recipient_updated"],
            ),
            (
                "contacts",
                "SELECT * FROM contact WHERE owner = $owner ORDER BY game_count desc, display_name asc, id asc LIMIT 60 START 60;",
                json!({ "owner": "user:u" }),
                vec!["contact_owner_rank"],
            ),
        ];
        let links = HashMap::new();
        let opaque = HashMap::new();
        for (id, surql, params, want) in cases {
            let reg = prepare_registration_dbsp(
                json!({ "id": id, "surql": surql, "params": params, "clientId": "c", "ttl": "10m", "lastActiveAt": "" }),
                c.permissions(),
                &links,
                &opaque,
            )
            .unwrap_or_else(|e| panic!("{id}: {e}"));
            c.add_query_with_auth(reg.plan, reg.safe_params, reg.format, "user:u".into());
            let mut used: Vec<String> = c.view_index_uses(id).into_iter().map(|(_, i)| i).collect();
            used.sort();
            used.dedup();
            let mut want: Vec<String> = want.iter().map(|w| w.to_string()).collect();
            want.sort();
            assert_eq!(used, want, "{id}");
        }
    }

    /// `prewarm_query_indexes` builds what a registration would, ahead of it, and
    /// `compact` keeps an index whose fields every row still holds.
    #[test]
    fn indexes_build_ahead_of_registration_and_survive_compaction() {
        let mut c = Circuit::new();
        c.set_projection(true);
        c.store.ensure_collection("game");
        c.set_table_meta("game", meta(game_indexes()));
        let (id, plan, params, _) = views().into_iter().next().unwrap();
        let plan = QueryPlan { id: id.into(), root: plan };
        // Projection is decided by the registered plans; register first so
        // rows keep the indexed fields, then drop and re-prepare.
        c.add_query_with_auth(plan.clone(), Some(params.clone()), None, String::new());
        for i in 0..30 {
            c.step(ChangeSet {
                changes: vec![Change::create("game", &format!("g{i}"), json!({ "database": "game_database:d1", "sort_index": i, "title": "x" }))],
            });
        }
        c.set_index_idle_release(std::time::Duration::ZERO);
        c.remove_query(id);
        assert!(c.store.get_collection("game").unwrap().built_indexes().is_empty());
        assert_eq!(c.prewarm_query_indexes(&plan, Some(&params)).indexes_built, 1);
        assert_eq!(c.prewarm_query_indexes(&plan, Some(&params)).indexes_built, 0, "already built");
        c.add_query_with_auth(plan, Some(params), None, String::new());
        assert_eq!(c.view_keys(id).len(), 7);
        c.store.collections.get_mut("game").unwrap().compact();
        assert_eq!(c.store.get_collection("game").unwrap().built_indexes(), vec!["game_database_sort".to_string()]);
    }

    #[test]
    fn an_index_outlives_its_last_reader_by_the_grace_then_goes() {
        let mut circuit = Circuit::new();
        circuit.store.ensure_collection("game");
        circuit.set_table_meta("game", meta(game_indexes()));
        for i in 0..20 {
            circuit.store.apply_change(&Change::create(
                "game",
                &format!("g{i}"),
                json!({ "database": "game_database:d1", "sort_index": i }),
            ));
        }
        let (id, plan, params, _) = views().into_iter().next().unwrap();
        circuit.add_query_with_auth(QueryPlan { id: id.into(), root: plan }, Some(params), None, String::new());
        assert_eq!(circuit.view_keys(id).len(), 7);
        assert!(!circuit.store.get_collection("game").unwrap().built_indexes().is_empty());
        circuit.remove_query(id);
        // Still warm for the next window a moment later...
        assert_eq!(circuit.built_indexes()["game"], vec!["game_database_sort".to_string()]);
        // ...and freed once it has sat unused past the grace.
        circuit.set_index_idle_release(std::time::Duration::ZERO);
        circuit.release_unused_indexes();
        assert!(circuit.store.get_collection("game").unwrap().built_indexes().is_empty());
        // A restart rebuilds what the previous process held.
        let held = BTreeMap::from([("game".to_string(), vec!["game_database_sort".to_string(), "gone".to_string()])]);
        assert_eq!(circuit.prebuild_indexes(&held).indexes_built, 1);
        assert_eq!(circuit.prebuild_indexes(&held).indexes_built, 0);
    }

    #[test]
    fn a_warm_index_outlives_its_grace_until_unpinned() {
        let mut circuit = Circuit::new();
        circuit.set_table_meta("game", meta(game_indexes()));
        for i in 0..20 {
            circuit.store.apply_change(&Change::create(
                "game",
                &format!("g{i}"),
                json!({ "database": "game_database:d1", "sort_index": i }),
            ));
        }
        let key = ("game".to_string(), "game_database_sort".to_string());
        circuit.set_warm_indexes(std::collections::BTreeSet::from([key.clone()]));
        assert_eq!(circuit.prebuild_indexes(&BTreeMap::from([(key.0.clone(), vec![key.1.clone()])])).indexes_built, 1);
        circuit.set_index_idle_release(std::time::Duration::ZERO);
        circuit.release_unused_indexes();
        assert_eq!(circuit.built_indexes()["game"], vec![key.1.clone()], "pinned: kept past the grace");
        assert!(circuit.held_indexes()[0].idle_ms < u64::MAX, "its idle clock runs meanwhile");
        circuit.set_warm_indexes(Default::default());
        assert!(circuit.built_indexes().is_empty(), "unpinned past the grace: released at once");
    }

    #[test]
    fn held_indexes_carry_their_idle_age_to_the_circuit_that_rebuilds_them() {
        use std::time::Duration;
        let make = || {
            let mut c = Circuit::new();
            c.store.ensure_collection("game");
            c.set_table_meta("game", meta(game_indexes()));
            for i in 0..20 {
                c.store.apply_change(&Change::create(
                    "game",
                    &format!("g{i}"),
                    json!({ "database": "game_database:d1", "sort_index": i }),
                ));
            }
            c
        };
        let (id, plan, params, _) = views().into_iter().next().unwrap();
        let register = |c: &mut Circuit| {
            c.add_query_with_auth(QueryPlan { id: id.into(), root: plan.clone() }, Some(params.clone()), None, String::new())
        };

        let mut first = make();
        assert!(first.held_indexes().is_empty());
        register(&mut first);
        let held = first.held_indexes();
        assert_eq!(held.len(), 1, "{held:?}");
        let index = &held[0];
        assert_eq!((index.table.as_str(), index.name.as_str()), ("game", "game_database_sort"));
        assert_eq!(index.fields, vec!["database".to_string(), "sort_index".to_string()]);
        assert_eq!((index.idle_ms, index.rows), (0, 20), "read by a view: not idle");
        assert!(index.bytes > 0);
        first.remove_query(id);
        std::thread::sleep(Duration::from_millis(5));
        assert!(first.held_indexes()[0].idle_ms >= 5, "idle since its last view went");

        // Another circuit over the same rows and schema rebuilds it, once.
        let ten_minutes = Duration::from_secs(600);
        let mut second = make();
        let built = second.prebuild_held_index("game", &index.name, &index.fields, ten_minutes);
        assert!(matches!(built, PrebuildOutcome::Built(stats) if stats.indexes_built == 1 && stats.rows_indexed == 20), "{built:?}");
        assert_eq!(second.prebuild_held_index("game", &index.name, &index.fields, ten_minutes), PrebuildOutcome::AlreadyBuilt);
        assert_eq!(second.prebuild_held_index("game", "gone", &index.fields, ten_minutes), PrebuildOutcome::NotDefined);
        assert_eq!(second.prebuild_held_index("other", &index.name, &index.fields, ten_minutes), PrebuildOutcome::NotDefined);
        assert_eq!(
            second.prebuild_held_index("game", &index.name, &["database".to_string()], ten_minutes),
            PrebuildOutcome::Redefined
        );
        assert!(second.held_indexes()[0].idle_ms >= 600_000, "the idle clock started ten minutes back");
        // Unread here too, so it goes when the grace runs out counting the
        // ten minutes it had already sat, not a whole grace from the rebuild.
        second.set_index_idle_release(Duration::from_secs(900));
        second.release_unused_indexes();
        assert_eq!(second.built_indexes()["game"], vec!["game_database_sort".to_string()]);
        second.set_index_idle_release(Duration::from_secs(300));
        second.release_unused_indexes();
        assert!(second.built_indexes().is_empty(), "ten minutes idle is past a five minute grace");

        // A view here reads it: its clock is not backdated.
        let mut third = make();
        register(&mut third);
        assert_eq!(third.prebuild_held_index("game", &index.name, &index.fields, ten_minutes), PrebuildOutcome::AlreadyBuilt);
        assert_eq!(third.held_indexes()[0].idle_ms, 0);
        third.set_index_idle_release(Duration::from_secs(300));
        third.remove_query(id);
        assert_eq!(third.built_indexes()["game"], vec!["game_database_sort".to_string()], "idle from now");
    }

    #[test]
    fn an_index_rebuilt_with_no_known_age_is_idle_from_then_unless_read() {
        use std::time::Duration;
        let make = || {
            let mut c = Circuit::new();
            c.store.ensure_collection("game");
            c.set_table_meta("game", meta(game_indexes()));
            for i in 0..20 {
                c.store.apply_change(&Change::create("game", &format!("g{i}"), json!({ "database": "game_database:d1", "sort_index": i })));
            }
            c
        };
        let fields = vec!["database".to_string(), "sort_index".to_string()];
        // The warm restart's indexes.json has no age: zero.
        let c = make();
        assert!(matches!(c.prebuild_held_index("game", "game_database_sort", &fields, Duration::ZERO), PrebuildOutcome::Built(_)));
        std::thread::sleep(Duration::from_millis(5));
        assert!(c.held_indexes()[0].idle_ms >= 5, "no view reads it: idle, not in use");

        // A running clock keeps its age against an unknown one and an older
        // one; a more recent read elsewhere wins.
        let c = make();
        c.prebuild_held_index("game", "game_database_sort", &fields, Duration::from_secs(600));
        c.carry_index_idle("game", "game_database_sort", Duration::ZERO);
        assert!(c.held_indexes()[0].idle_ms >= 600_000);
        c.carry_index_idle("game", "game_database_sort", Duration::from_secs(900));
        assert!((600_000..900_000).contains(&c.held_indexes()[0].idle_ms));
        c.carry_index_idle("game", "game_database_sort", Duration::from_secs(60));
        assert!((60_000..600_000).contains(&c.held_indexes()[0].idle_ms));
    }

    /// A host up for less time than the age it carries cannot set its
    /// monotonic clock back that far: the age is kept all the same, so the
    /// index goes when its grace runs out, not a whole grace later.
    #[test]
    fn an_idle_age_older_than_the_clock_is_kept() {
        use std::time::Duration;
        let mut c = Circuit::new();
        c.store.ensure_collection("game");
        c.set_table_meta("game", meta(game_indexes()));
        c.store.apply_change(&Change::create("game", "g1", json!({ "database": "game_database:d1", "sort_index": 1 })));
        let fields = vec!["database".to_string(), "sort_index".to_string()];
        // Past the range of every platform's monotonic clock (on Unix it may
        // go below zero; Windows and a browser's cannot).
        let ages = Duration::from_secs(u64::MAX / 2 + u64::MAX / 4);
        assert!(Instant::now().checked_sub(ages).is_none(), "older than any monotonic clock");
        c.prebuild_held_index("game", "game_database_sort", &fields, ages);
        assert_eq!(c.held_indexes()[0].idle_ms, u64::MAX, "reported, saturated");
        c.set_index_idle_release(ages + Duration::from_secs(86_400));
        c.release_unused_indexes();
        assert!(!c.built_indexes().is_empty(), "within its grace");
        c.set_index_idle_release(ages / 2);
        c.release_unused_indexes();
        assert!(c.built_indexes().is_empty(), "past its grace");
    }

    #[test]
    fn an_index_redefined_mid_build_drops_the_stale_part() {
        use std::time::Duration;
        let mut c = Circuit::new();
        c.store.ensure_collection("game");
        c.set_table_meta("game", meta(game_indexes()));
        for i in 0..3_000 {
            c.store.apply_change(&Change::create("game", &format!("g{i}"), json!({ "database": "game_database:d1", "sort_index": i, "white": "a" })));
        }
        let old_fields = vec!["database".to_string(), "sort_index".to_string()];
        let step = |c: &Circuit| c.prebuild_held_index_step("game", "game_database_sort", &old_fields, Duration::ZERO, Duration::ZERO);
        assert!(matches!(step(&c), PrebuildOutcome::InProgress(_)));
        assert_eq!(c.built_indexes()["game"], vec!["game_database_sort".to_string()], "part built");

        // DEFINE INDEX OVERWRITE upstream: same name, other fields.
        let mut redefined = game_indexes();
        redefined.retain(|d| d.name != "game_database_sort");
        redefined.push(def("game_database_sort", &["database", "white"]));
        c.set_table_meta("game", meta(redefined.clone()));
        assert_eq!(c.built_indexes()["game"], vec!["game_database_sort".to_string()], "the release pass keeps a defined name");
        assert_eq!(step(&c), PrebuildOutcome::Redefined);
        assert!(c.built_indexes().is_empty(), "the stale part went");

        // An index built to the current definition stays.
        let current = redefined.iter().find(|d| d.name == "game_database_sort").unwrap().clone();
        c.store.get_collection("game").unwrap().prewarm_index(&current);
        assert_eq!(step(&c), PrebuildOutcome::Redefined);
        assert_eq!(c.built_indexes()["game"], vec!["game_database_sort".to_string()]);
    }

    #[test]
    fn a_stepped_prebuild_and_a_registration_share_one_build() {
        use std::time::Duration;
        let mut c = Circuit::new();
        c.store.ensure_collection("game");
        c.set_table_meta("game", meta(game_indexes()));
        for i in 0..3_000 {
            c.store.apply_change(&Change::create(
                "game",
                &format!("g{i:05}"),
                json!({ "database": "game_database:d1", "sort_index": i }),
            ));
        }
        let (id, plan, params, _) = views().into_iter().next().unwrap();
        let plan = QueryPlan { id: id.into(), root: plan };
        let fields = vec!["database".to_string(), "sort_index".to_string()];
        let idle = Duration::from_secs(60);

        // A background prebuild and a registration's prewarm take turns on
        // the same index, one 512-row step each.
        let (mut background, mut registration) = (IndexBuildStats::default(), IndexBuildStats::default());
        let mut finished_by = None;
        for turn in 0.. {
            if turn % 2 == 0 {
                match c.prebuild_held_index_step("game", "game_database_sort", &fields, idle, Duration::ZERO) {
                    PrebuildOutcome::InProgress(stats) => background += stats,
                    PrebuildOutcome::Built(stats) => { background += stats; finished_by = Some("background"); break }
                    other => panic!("{other:?}"),
                }
            } else {
                let (done, stats) = c.prewarm_query_indexes_step(&plan, Some(&params), Duration::ZERO);
                registration += stats;
                if done { finished_by = Some("registration"); break }
            }
        }
        assert!(background.rows_indexed > 0 && registration.rows_indexed > 0, "both took turns");
        assert_eq!(background.rows_indexed + registration.rows_indexed, 3_000, "every row read once between them");
        assert_eq!(background.indexes_built + registration.indexes_built, 1, "one build, by {finished_by:?}");
        // The loser of the race sees it done; the view registers without a build.
        assert_eq!(
            c.prebuild_held_index_step("game", "game_database_sort", &fields, idle, Duration::ZERO),
            PrebuildOutcome::AlreadyBuilt
        );
        assert!(c.held_indexes()[0].idle_ms >= 60_000, "unread here: the idle age carried over");
        let (_, timings) = c.add_query_with_auth_timed(plan, Some(params), None, String::new());
        assert_eq!(timings.indexes_built, 0);
        assert_eq!(c.held_indexes()[0].rows, 3_000);
        assert_eq!(c.held_indexes()[0].idle_ms, 0, "read now");
    }
}
