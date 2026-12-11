//! The SSP side of [`ssp_protocol::index_demand`]: the profile one process
//! counts ([`IndexDemand`]: registrations from the registration path, served
//! time from the index loop), where it starts from ([`inherited`]) and the
//! warm keeper ([`keep_warm`]): the serving SSP pins what is warm now and
//! builds what is missing a short step at a time; an index that leaves the
//! warm set gets the usual idle grace from its last reader. The profile
//! rides in the SSP's index record
//! ([`crate::index_memory::SspIndexRecord::demand`]).

use std::collections::BTreeSet;
use std::time::Duration;

use ssp::circuit::Circuit;
use tokio::sync::RwLock;

pub use ssp_protocol::index_demand::*;

use crate::index_memory::{Lineage, PrebuildReport, Selection, SspIndexRecord, Wanted};

/// Time between two ticks counts as served only when it is this short: a
/// gap means the SSP was down, a standby, or not ticking.
const MAX_TICK_GAP: Duration = Duration::from_secs(5 * 60);

/// The profile to start from: the newest one this SSP's own line wrote
/// (itself, the SSP it replaces, its slot), else the one that served the
/// most hours. One record, never a sum: a successor's record already holds
/// what its predecessor's did.
pub fn inherited(records: &[SspIndexRecord], own: &Lineage) -> Option<DemandProfile> {
    let with = |record: &SspIndexRecord| record.demand.clone().map(DemandProfile::sanitized).filter(|d| !d.is_empty());
    records
        .iter()
        .filter(|r| own.owns(&r.ssp_id))
        .filter_map(|r| Some((r.at_ms, with(r)?)))
        .max_by_key(|(at, _)| *at)
        .map(|(_, demand)| demand)
        .or_else(|| {
            records
                .iter()
                .filter_map(with)
                .max_by(|a, b| a.observed_hours().total_cmp(&b.observed_hours()))
        })
}

/// One process's [`DemandProfile`], shared by the registration path (which
/// counts) and the SSP's index loop (which ticks, keeps warm and records).
#[derive(Debug, Default)]
pub struct IndexDemand {
    state: std::sync::Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    profile: DemandProfile,
    last_tick_ms: Option<u64>,
    inherited: bool,
}

impl IndexDemand {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A registration at `now_ms` read these indexes.
    pub fn note(&self, uses: &[(String, String)], now_ms: u64) {
        if !uses.is_empty() {
            self.lock().profile.note(uses, now_ms);
        }
    }

    /// Called about once a minute: the time since the last tick counts as
    /// served when `serving` and the gap is short.
    pub fn tick(&self, now_ms: u64, serving: bool) {
        let mut state = self.lock();
        if serving {
            if let Some(last) = state.last_tick_ms.filter(|last| now_ms > *last && now_ms - last <= MAX_TICK_GAP.as_millis() as u64) {
                state.profile.observe(last, now_ms);
            }
            state.last_tick_ms = Some(now_ms);
        } else {
            state.last_tick_ms = None;
        }
    }

    /// Start from what the SSPs before this one learned (see [`inherited`]),
    /// added to whatever this process counted already. Once per process: a
    /// re-bootstrap reads its own record, which holds these counts already.
    pub fn inherit(&self, records: &[SspIndexRecord], own: &Lineage) -> bool {
        let mut state = self.lock();
        if state.inherited {
            return false;
        }
        state.inherited = true;
        match inherited(records, own) {
            Some(profile) => {
                state.profile.absorb(profile);
                true
            }
            None => false,
        }
    }

    /// Whether [`Self::inherit`] ran.
    pub fn has_inherited(&self) -> bool {
        self.lock().inherited
    }

    /// See [`DemandProfile::warm_at`].
    pub fn warm_at(&self, now_ms: u64) -> Vec<WarmIndex> {
        self.lock().profile.warm_at(now_ms)
    }

    /// The profile aged to `now_ms`, rounded for storage; `None` when empty.
    pub fn snapshot(&self, now_ms: u64) -> Option<DemandProfile> {
        let mut profile = self.lock().profile.clone();
        profile.decay_to(now_ms);
        (!profile.is_empty()).then(|| profile.rounded())
    }
}

/// Default for `SPKY_SSP_INDEX_WARM_MAX_MB`.
pub const DEFAULT_WARM_MAX_BYTES: u64 = 256 * 1024 * 1024;

/// `SPKY_SSP_INDEX_WARM_MAX_MB`: how much index memory the warm set may pin
/// (default 256; 0 turns pinning and building ahead off, counting goes on).
pub fn warm_max_bytes_from_env() -> u64 {
    std::env::var("SPKY_SSP_INDEX_WARM_MAX_MB")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map_or(DEFAULT_WARM_MAX_BYTES, |mb| mb.saturating_mul(1024 * 1024))
}

/// The warm set resolved against the circuit's schema and sizes: what to
/// pin, busiest first, within `max_bytes`.
#[derive(Debug, Clone, Default)]
pub struct WarmPlan {
    pub pinned: Vec<WarmIndex>,
    /// Pinned and not complete (missing or part built): build these.
    pub build: Vec<Wanted>,
    /// Over the byte budget, `table.index`.
    pub over_budget: Vec<String>,
}

impl WarmPlan {
    pub fn keys(&self) -> BTreeSet<(String, String)> {
        self.pinned.iter().map(|w| (w.table.clone(), w.name.clone())).collect()
    }

    pub fn pinned_summary(&self) -> String {
        self.pinned.iter().map(WarmIndex::label).collect::<Vec<_>>().join(", ")
    }
}

/// Resolve `warm` against `circuit`: skip what its schema no longer
/// defines, size what is built from the index itself and the rest from its
/// table, and keep to `max_bytes`, busiest first.
pub fn plan(circuit: &Circuit, warm: Vec<WarmIndex>, max_bytes: u64) -> WarmPlan {
    let held = circuit.held_indexes();
    let mut plan = WarmPlan::default();
    let mut bytes = 0u64;
    for index in warm {
        let Some(def) = circuit.index_def(&index.table, &index.name) else { continue };
        let fields = def.fields.clone();
        let size = held
            .iter()
            .find(|h| h.table == index.table && h.name == index.name && h.fields == fields)
            .map(|h| h.bytes as u64)
            .or_else(|| circuit.estimate_index_build(&index.table, &index.name).map(|e| e.bytes as u64))
            .unwrap_or(0);
        if bytes.saturating_add(size) > max_bytes {
            plan.over_budget.push(format!("{}.{}", index.table, index.name));
            continue;
        }
        bytes += size;
        // Never step a complete index: a step restarts its idle clock, and the
        // record would say it was read just now.
        if !circuit.index_complete(&index.table, &index.name) {
            plan.build.push(Wanted { table: index.table.clone(), name: index.name.clone(), fields, idle: Duration::ZERO, bytes: size });
        }
        plan.pinned.push(index);
    }
    plan
}

/// What one [`keep_warm`] pass did.
#[derive(Debug, Default)]
pub struct WarmPass {
    pub plan: WarmPlan,
    /// The pinned set changed.
    pub changed: bool,
    pub report: PrebuildReport,
}

/// One pass of the warm keeper, about once a minute while the SSP serves:
/// pin what `demand` wants at `now_ms` within `max_bytes`, then build what
/// is pinned and missing `step` at a time (the circuit's read lock freed
/// between steps, see [`crate::index_memory::prebuild_in_background`]).
pub async fn keep_warm(
    processor: &RwLock<Circuit>,
    demand: &IndexDemand,
    now_ms: u64,
    max_bytes: u64,
    step: Duration,
    should_stop: impl Fn() -> bool,
) -> WarmPass {
    let warm = if max_bytes == 0 { Vec::new() } else { demand.warm_at(now_ms) };
    let plan = plan(&*processor.read().await, warm, max_bytes);
    let keys = plan.keys();
    let changed = *processor.read().await.warm_indexes() != keys;
    if changed {
        processor.write().await.set_warm_indexes(keys);
    }
    let selection = Selection { build: plan.build.clone(), ..Default::default() };
    let report = if selection.build.is_empty() {
        PrebuildReport::default()
    } else {
        crate::index_memory::prebuild_in_background(processor, selection, Duration::MAX, step, should_stop).await
    };
    WarmPass { plan, changed, report }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Monday 2026-12-07 00:00 UTC.
    const MONDAY: u64 = 1_796_601_600_000;

    fn uses(names: &[&str]) -> Vec<(String, String)> {
        names.iter().map(|n| ("game".to_string(), n.to_string())).collect()
    }

    #[test]
    fn ticks_count_served_time_and_skip_gaps() {
        let demand = IndexDemand::default();
        demand.tick(MONDAY, true);
        demand.tick(MONDAY + 60_000, true);
        demand.tick(MONDAY + 120_000, false);
        demand.tick(MONDAY + 180_000, true);
        demand.tick(MONDAY + 240_000, true);
        demand.tick(MONDAY + 3_600_000, true);
        let profile = demand.snapshot(MONDAY + 3_600_000).unwrap();
        assert!((profile.observed[0] - 2.0 / 60.0).abs() < 1e-3, "{}", profile.observed[0]);
    }

    #[test]
    fn a_successor_inherits_its_own_lines_newest_profile_once() {
        let profile = |hours: f64| {
            let mut p = DemandProfile::default();
            p.at_ms = MONDAY;
            p.observe(MONDAY, MONDAY + (hours * HOUR_MS as f64) as u64);
            Some(p)
        };
        let record = |ssp: &str, at_ms: u64, demand| SspIndexRecord {
            format: crate::index_memory::RECORD_FORMAT,
            ssp_id: ssp.into(),
            at_ms,
            indexes: Vec::new(),
            demand,
        };
        let records = vec![
            record("ssp-0", MONDAY, profile(10.0)),
            record("ssp-0-gab", MONDAY + 1, profile(20.0)),
            record("ssp-1", MONDAY + 2, profile(90.0)),
        ];
        let own = Lineage::new("ssp-0-gcd", Some("ssp-0-gab".into()));
        assert!((inherited(&records, &own).unwrap().observed_hours() - 20.0).abs() < 1e-6);
        let stranger = Lineage::new("ssp-7", None);
        assert!((inherited(&records, &stranger).unwrap().observed_hours() - 90.0).abs() < 1e-6, "no line: most served");

        let demand = IndexDemand::default();
        demand.note(&uses(&["a"]), MONDAY);
        assert!(demand.inherit(&records, &own));
        assert!(!demand.inherit(&records, &own), "once per process");
        let now = demand.snapshot(MONDAY).unwrap();
        assert!((now.observed_hours() - 20.0).abs() < 1e-3);
        assert_eq!(now.indexes.len(), 1, "kept what it counted itself");
    }
}
