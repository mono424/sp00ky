//! When each secondary index is wanted, learned from the registrations that
//! read it, so an SSP keeps an index warm in the hours it is needed instead
//! of building it inside the first registration after it was released.
//!
//! Every registration (a new view or a join) notes the indexes its graph
//! reads in the hour of the week it arrived ([`IndexDemand::note`]), and the
//! SSP notes how long it served in each hour of the week
//! ([`IndexDemand::tick`]). Both decay by half every [`HALF_LIFE`], so the
//! ratio is the recent registrations per served hour in that hour of the
//! week: a rate that does not depend on how long the SSP has been counting.
//!
//! An index is warm ([`DemandProfile::warm_at`]):
//! - always, when its rate over the whole week reaches [`WARM_RATE`];
//! - in an hour of the week whose own rate reaches it, from [`LEAD`] before
//!   that hour starts to its end (a nightly report, a weekday standup).
//!
//! The serving SSP pins what is warm now and builds what is missing a short
//! step at a time ([`keep_warm`]); an index that leaves the warm set gets
//! the usual idle grace from its last reader. The profile rides in the
//! SSP's index record ([`crate::index_memory::SspIndexRecord::demand`]), so
//! the SSP that replaces it starts from what this one learned.

use std::collections::BTreeSet;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use ssp::circuit::Circuit;
use tokio::sync::RwLock;

use crate::index_memory::{Lineage, PrebuildReport, Selection, SspIndexRecord, Wanted};

/// Buckets of a profile: hours of the week, Monday 00:00 UTC first.
pub const WEEK_HOURS: usize = 168;

/// Counts lose half their weight this often: a habit that stopped fades out
/// in a few weeks, a new one shows within days.
pub const HALF_LIFE: Duration = Duration::from_secs(14 * 24 * 3600);

/// Registrations per served hour that make an index warm: one every two
/// hours on average.
pub const WARM_RATE: f64 = 0.5;

/// How long before a warm hour starts its indexes are built: on a large
/// table a build takes seconds, and the first registration should not wait.
pub const LEAD: Duration = Duration::from_secs(10 * 60);

/// An hour of the week served for less than this (decayed) says nothing yet.
const MIN_OBSERVED_HOURS: f64 = 0.5;

/// Served hours a profile needs before its whole-week rate counts.
const MIN_OBSERVED_WEEK_HOURS: f64 = 24.0;

/// Time between two ticks counts as served only when it is this short: a
/// gap means the SSP was down, a standby, or not ticking.
const MAX_TICK_GAP: Duration = Duration::from_secs(5 * 60);

/// An index whose decayed registrations fell below this is forgotten.
const FORGET_BELOW: f64 = 0.01;

const HOUR_MS: u64 = 3_600_000;

/// The hour of the week `ms` (epoch milliseconds, UTC) falls in, Monday
/// 00:00 = 0. 1970-01-01 was a Thursday.
pub fn hour_of_week(ms: u64) -> usize {
    let hours = ms / HOUR_MS;
    let weekday = (hours / 24 + 3) % 7;
    (weekday * 24 + hours % 24) as usize
}

/// Decayed registrations that read one index, per hour of the week.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IndexCounts {
    pub table: String,
    pub name: String,
    pub registrations: Vec<f64>,
}

/// What an SSP learned about when its indexes are wanted. Stored with its
/// index record; see the module docs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DemandProfile {
    /// Epoch milliseconds the counts are decayed to.
    pub at_ms: u64,
    /// Hours served in each hour of the week, decayed. Empty until the first.
    #[serde(default)]
    pub observed: Vec<f64>,
    /// Sorted by (table, name).
    #[serde(default)]
    pub indexes: Vec<IndexCounts>,
}

/// Why an index is warm.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Warmth {
    /// Its rate over the whole week reaches [`WARM_RATE`].
    Always,
    /// Only in its busy hours: this many of the week's.
    Periodic { hours: usize },
}

/// One index [`DemandProfile::warm_at`] wants built now.
#[derive(Debug, Clone, PartialEq)]
pub struct WarmIndex {
    pub table: String,
    pub name: String,
    /// Registrations per served hour now (or in the hour [`LEAD`] ahead).
    pub rate: f64,
    pub warmth: Warmth,
}

impl WarmIndex {
    pub fn label(&self) -> String {
        let why = match self.warmth {
            Warmth::Always => "always".to_string(),
            Warmth::Periodic { hours } => format!("periodic {hours}h/week"),
        };
        format!("{}.{} ({why}, {:.1}/h)", self.table, self.name, self.rate)
    }
}

impl DemandProfile {
    /// Whether it holds nothing learned yet.
    pub fn is_empty(&self) -> bool {
        self.indexes.is_empty() && self.observed.iter().all(|h| *h == 0.0)
    }

    /// Hours served over the whole week, decayed.
    pub fn observed_hours(&self) -> f64 {
        self.observed.iter().sum()
    }

    /// Drop what does not read as a profile (a bucket list of another
    /// length): a record from a later layout is ignored, not misread.
    fn sanitized(mut self) -> Self {
        if self.observed.len() != WEEK_HOURS {
            self.observed = vec![0.0; WEEK_HOURS];
        }
        self.indexes.retain(|counts| counts.registrations.len() == WEEK_HOURS);
        self.indexes.sort_by(|a, b| (&a.table, &a.name).cmp(&(&b.table, &b.name)));
        self.indexes.dedup_by(|a, b| a.table == b.table && a.name == b.name);
        self
    }

    /// Age every count to `now_ms`. Never goes back in time.
    fn decay_to(&mut self, now_ms: u64) {
        if self.observed.len() != WEEK_HOURS {
            self.observed = vec![0.0; WEEK_HOURS];
        }
        if self.at_ms == 0 {
            self.at_ms = now_ms;
            return;
        }
        if now_ms <= self.at_ms {
            return;
        }
        let factor = 0.5f64.powf((now_ms - self.at_ms) as f64 / HALF_LIFE.as_millis() as f64);
        self.at_ms = now_ms;
        for hour in &mut self.observed {
            *hour *= factor;
        }
        for counts in &mut self.indexes {
            for hour in &mut counts.registrations {
                *hour *= factor;
            }
        }
        self.indexes.retain(|counts| counts.registrations.iter().sum::<f64>() >= FORGET_BELOW);
    }

    /// Count `[from_ms, to_ms)` as served.
    pub fn observe(&mut self, from_ms: u64, to_ms: u64) {
        self.decay_to(to_ms);
        let mut at = from_ms;
        while at < to_ms {
            let hour_end = (at / HOUR_MS + 1) * HOUR_MS;
            let until = hour_end.min(to_ms);
            self.observed[hour_of_week(at)] += (until - at) as f64 / HOUR_MS as f64;
            at = until;
        }
    }

    /// Count one registration at `now_ms` that reads `uses` (table, index).
    pub fn note<'a>(&mut self, uses: impl IntoIterator<Item = &'a (String, String)>, now_ms: u64) {
        self.decay_to(now_ms);
        let hour = hour_of_week(now_ms);
        let uses: BTreeSet<&(String, String)> = uses.into_iter().collect();
        for (table, name) in uses {
            let at = match self.indexes.binary_search_by(|c| (c.table.as_str(), c.name.as_str()).cmp(&(table, name))) {
                Ok(at) => at,
                Err(at) => {
                    self.indexes.insert(at, IndexCounts {
                        table: table.clone(),
                        name: name.clone(),
                        registrations: vec![0.0; WEEK_HOURS],
                    });
                    at
                }
            };
            self.indexes[at].registrations[hour] += 1.0;
        }
    }

    /// Add `other` to this one, both aged to the later of the two.
    pub fn absorb(&mut self, other: DemandProfile) {
        let mut other = other.sanitized();
        let at = self.at_ms.max(other.at_ms);
        self.decay_to(at);
        other.decay_to(at);
        for (mine, theirs) in self.observed.iter_mut().zip(&other.observed) {
            *mine += theirs;
        }
        for counts in other.indexes {
            match self.indexes.binary_search_by(|c| (&c.table, &c.name).cmp(&(&counts.table, &counts.name))) {
                Ok(at) => {
                    for (mine, theirs) in self.indexes[at].registrations.iter_mut().zip(&counts.registrations) {
                        *mine += theirs;
                    }
                }
                Err(at) => self.indexes.insert(at, counts),
            }
        }
    }

    fn hour_rate(&self, counts: &IndexCounts, hour: usize) -> Option<f64> {
        let observed = *self.observed.get(hour)?;
        (observed >= MIN_OBSERVED_HOURS).then(|| counts.registrations[hour] / observed)
    }

    fn week_rate(&self, counts: &IndexCounts) -> Option<f64> {
        let observed = self.observed_hours();
        (observed >= MIN_OBSERVED_WEEK_HOURS).then(|| counts.registrations.iter().sum::<f64>() / observed)
    }

    /// The indexes wanted at `now_ms` (see the module docs), busiest first.
    pub fn warm_at(&self, now_ms: u64) -> Vec<WarmIndex> {
        if self.observed.len() != WEEK_HOURS {
            return Vec::new();
        }
        let hours = [hour_of_week(now_ms), hour_of_week(now_ms + LEAD.as_millis() as u64)];
        let mut warm: Vec<WarmIndex> = self
            .indexes
            .iter()
            .filter_map(|counts| {
                let now = hours.iter().filter_map(|h| self.hour_rate(counts, *h)).fold(0.0, f64::max);
                let week = self.week_rate(counts).unwrap_or(0.0);
                let warmth = if week >= WARM_RATE {
                    Warmth::Always
                } else if now >= WARM_RATE {
                    let hours = (0..WEEK_HOURS).filter(|h| self.hour_rate(counts, *h).is_some_and(|r| r >= WARM_RATE)).count();
                    Warmth::Periodic { hours }
                } else {
                    return None;
                };
                Some(WarmIndex { table: counts.table.clone(), name: counts.name.clone(), rate: now.max(week), warmth })
            })
            .collect();
        warm.sort_by(|a, b| b.rate.total_cmp(&a.rate).then_with(|| (&a.table, &a.name).cmp(&(&b.table, &b.name))));
        warm
    }

    /// Rounded for storage: three decimals is a thousandth of a registration.
    fn rounded(mut self) -> Self {
        let round = |v: &mut f64| *v = (*v * 1000.0).round() / 1000.0;
        self.observed.iter_mut().for_each(round);
        for counts in &mut self.indexes {
            counts.registrations.iter_mut().for_each(round);
        }
        self
    }
}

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
    const WEEK_MS: u64 = 7 * 24 * HOUR_MS;

    fn uses(names: &[&str]) -> Vec<(String, String)> {
        names.iter().map(|n| ("game".to_string(), n.to_string())).collect()
    }

    fn warm_names(profile: &DemandProfile, at: u64) -> Vec<String> {
        profile.warm_at(at).into_iter().map(|w| w.name).collect()
    }

    #[test]
    fn hours_of_the_week_start_monday_utc() {
        assert_eq!(hour_of_week(MONDAY), 0);
        assert_eq!(hour_of_week(MONDAY + 3 * HOUR_MS + 59 * 60_000), 3);
        assert_eq!(hour_of_week(MONDAY + WEEK_MS - 1), WEEK_HOURS - 1);
        assert_eq!(hour_of_week(MONDAY + WEEK_MS), 0);
        // 1970-01-01 00:00 was a Thursday.
        assert_eq!(hour_of_week(0), 3 * 24);
    }

    #[test]
    fn a_busy_index_is_always_warm_a_nightly_one_only_around_its_hour() {
        let mut profile = DemandProfile { at_ms: MONDAY, ..Default::default() };
        for day in 0..21 {
            let midnight = MONDAY + day * 24 * HOUR_MS;
            profile.observe(midnight, midnight + 24 * HOUR_MS);
            // The home list: a registration every hour, every day.
            for hour in 0..24 {
                profile.note(&uses(&["home"]), midnight + hour * HOUR_MS + 30 * 60_000);
            }
            // A 03:00 report, every day.
            profile.note(&uses(&["report"]), midnight + 3 * HOUR_MS + 2 * 60_000);
            // Opened every third day, at a different hour each time.
            if day % 3 == 0 {
                profile.note(&uses(&["rare"]), midnight + (day % 24) * HOUR_MS);
            }
        }
        let thursday = MONDAY + 3 * WEEK_MS + 3 * 24 * HOUR_MS;
        let set = |names: Vec<String>| names.into_iter().collect::<BTreeSet<_>>();
        assert_eq!(warm_names(&profile, thursday + 12 * HOUR_MS), vec!["home"]);
        assert_eq!(
            set(warm_names(&profile, thursday + 2 * HOUR_MS + 55 * 60_000)),
            set(vec!["home".into(), "report".into()]),
            "built ahead of 03:00",
        );
        let at_three = profile.warm_at(thursday + 3 * HOUR_MS + 30 * 60_000);
        let report = at_three.iter().find(|w| w.name == "report").expect("warm during its hour");
        assert_eq!(report.warmth, Warmth::Periodic { hours: 7 });
        assert_eq!(at_three.iter().find(|w| w.name == "home").unwrap().warmth, Warmth::Always);
        assert_eq!(warm_names(&profile, thursday + 4 * HOUR_MS + 30 * 60_000), vec!["home"], "cold after");
        assert!((0..WEEK_HOURS as u64).all(|h| !warm_names(&profile, MONDAY + 3 * WEEK_MS + h * HOUR_MS).contains(&"rare".to_string())));
    }

    #[test]
    fn an_hour_not_served_yet_says_nothing() {
        let mut profile = DemandProfile::default();
        profile.at_ms = MONDAY;
        profile.observe(MONDAY, MONDAY + 2 * HOUR_MS);
        profile.note(&uses(&["a"]), MONDAY + 3 * HOUR_MS);
        assert!(profile.warm_at(MONDAY + 3 * HOUR_MS).is_empty(), "03:00 was never served");
        profile.note(&uses(&["a"]), MONDAY + HOUR_MS);
        assert_eq!(warm_names(&profile, MONDAY + HOUR_MS), vec!["a"]);
        assert!(profile.warm_at(MONDAY + 30 * 60_000).is_empty(), "00:00 served, no demand; 10 min lead does not reach 01:00");
        assert_eq!(warm_names(&profile, MONDAY + 55 * 60_000), vec!["a"], "within the lead of 01:00");
    }

    #[test]
    fn counts_halve_every_half_life_and_fade_out() {
        let mut profile = DemandProfile::default();
        profile.note(&uses(&["a"]), MONDAY);
        profile.note(&uses(&["a", "a"]), MONDAY);
        assert_eq!(profile.indexes[0].registrations[0], 2.0, "one per registration, not per use");
        profile.decay_to(MONDAY + HALF_LIFE.as_millis() as u64);
        assert!((profile.indexes[0].registrations[0] - 1.0).abs() < 1e-9);
        profile.decay_to(MONDAY + 10 * HALF_LIFE.as_millis() as u64);
        assert!(profile.indexes.is_empty(), "forgotten");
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

    #[test]
    fn a_profile_of_another_layout_is_ignored() {
        let mut odd = DemandProfile { at_ms: MONDAY, observed: vec![1.0; 24], indexes: Vec::new() };
        odd.indexes.push(IndexCounts { table: "t".into(), name: "i".into(), registrations: vec![1.0; 24] });
        let mut profile = DemandProfile::default();
        profile.absorb(odd);
        assert!(profile.is_empty());
    }
}
