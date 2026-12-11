//! When each secondary index is wanted, learned from the registrations that
//! read it, so an SSP keeps an index warm in the hours it is needed instead
//! of building it inside the first registration after it was released.
//!
//! Every registration (a new view or a join) notes the indexes its graph
//! reads in the hour of the week it arrived (`ssp_node::index_demand::IndexDemand::note`), and the
//! SSP notes how long it served in each hour of the week
//! (`IndexDemand::tick`). Both decay by half every [`HALF_LIFE`], so the
//! ratio is the recent registrations per served hour in that hour of the
//! week: a rate that does not depend on how long the SSP has been counting.
//!
//! An index is warm ([`DemandProfile::warm_at`]):
//! - always, when its rate over the whole week reaches [`WARM_RATE`];
//! - in an hour of the week whose own rate reaches it and that saw it more
//!   than once, from [`LEAD`] before that hour starts to its end (a nightly
//!   report, a weekday standup).
//!
//! The serving SSP pins what is warm now and builds what is missing
//! (`ssp_node::index_demand::keep_warm`). The profile rides in the SSP's
//! index record in `_00_sync_evidence`, so the SSP that replaces it starts
//! from what this one learned, and the scheduler's admin API reads it from
//! there for the console ([`DemandProfile::summary`]). Both use this module,
//! so they agree on what is warm.

use std::collections::BTreeSet;
use std::time::Duration;

use serde::{Deserialize, Serialize};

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

/// An hour of the week is warm on its own only past this many registrations,
/// decayed: more than one, so a habit and not a one-off (a single
/// registration starts decaying below it at once; two a week apart are still
/// 1.2 a week after the second).
const MIN_HOUR_REGISTRATIONS: f64 = 1.0;

/// Served hours a profile needs before its whole-week rate counts.
const MIN_OBSERVED_WEEK_HOURS: f64 = 24.0;

/// An index whose decayed registrations fell below this is forgotten.
const FORGET_BELOW: f64 = 0.01;

pub const HOUR_MS: u64 = 3_600_000;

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
#[serde(tag = "kind", rename_all = "snake_case")]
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
    pub fn sanitized(mut self) -> Self {
        if self.observed.len() != WEEK_HOURS {
            self.observed = vec![0.0; WEEK_HOURS];
        }
        self.indexes.retain(|counts| counts.registrations.len() == WEEK_HOURS);
        self.indexes.sort_by(|a, b| (&a.table, &a.name).cmp(&(&b.table, &b.name)));
        self.indexes.dedup_by(|a, b| a.table == b.table && a.name == b.name);
        self
    }

    /// Age every count to `now_ms`. Never goes back in time.
    pub fn decay_to(&mut self, now_ms: u64) {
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

    /// The hour's rate when it makes the index warm on its own.
    fn warm_hour(&self, counts: &IndexCounts, hour: usize) -> Option<f64> {
        let rate = self.hour_rate(counts, hour)?;
        (rate >= WARM_RATE && counts.registrations[hour] > MIN_HOUR_REGISTRATIONS).then_some(rate)
    }

    fn week_rate(&self, counts: &IndexCounts) -> Option<f64> {
        let observed = self.observed_hours();
        (observed >= MIN_OBSERVED_WEEK_HOURS).then(|| counts.registrations.iter().sum::<f64>() / observed)
    }

    /// How an index is warm when it is: `always` on its whole-week rate,
    /// else `periodic` in the hours whose own rate reaches [`WARM_RATE`];
    /// `None` when neither holds.
    fn warmth(&self, counts: &IndexCounts) -> Option<Warmth> {
        if self.week_rate(counts).is_some_and(|week| week >= WARM_RATE) {
            return Some(Warmth::Always);
        }
        let hours = (0..WEEK_HOURS).filter(|h| self.warm_hour(counts, *h).is_some()).count();
        (hours > 0).then_some(Warmth::Periodic { hours })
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
                let warmth = match self.warmth(counts)? {
                    Warmth::Always => Warmth::Always,
                    periodic if hours.iter().any(|h| self.warm_hour(counts, *h).is_some()) => periodic,
                    _ => return None,
                };
                Some(WarmIndex { table: counts.table.clone(), name: counts.name.clone(), rate: now.max(week), warmth })
            })
            .collect();
        warm.sort_by(|a, b| b.rate.total_cmp(&a.rate).then_with(|| (&a.table, &a.name).cmp(&(&b.table, &b.name))));
        warm
    }

    /// Every index it knows, as an operator reads it (the console's warm-up
    /// page): wanted now first, then by registrations.
    pub fn summary(&self, now_ms: u64) -> Vec<IndexDemandSummary> {
        let profile = self.clone().sanitized();
        let warm: BTreeSet<(String, String)> =
            profile.warm_at(now_ms).into_iter().map(|w| (w.table, w.name)).collect();
        let mut out: Vec<IndexDemandSummary> = profile
            .indexes
            .iter()
            .map(|counts| {
                let warmth = profile.warmth(counts);
                IndexDemandSummary {
                    table: counts.table.clone(),
                    name: counts.name.clone(),
                    registrations: counts.registrations.iter().sum(),
                    week_rate: profile.week_rate(counts),
                    rates: (0..WEEK_HOURS).map(|h| profile.hour_rate(counts, h)).collect(),
                    warm_hours: (0..WEEK_HOURS)
                        .map(|h| warmth == Some(Warmth::Always) || profile.warm_hour(counts, h).is_some())
                        .collect(),
                    warmth,
                    warm_now: warm.contains(&(counts.table.clone(), counts.name.clone())),
                }
            })
            .collect();
        out.sort_by(|a, b| {
            b.warm_now
                .cmp(&a.warm_now)
                .then_with(|| b.registrations.total_cmp(&a.registrations))
                .then_with(|| (&a.table, &a.name).cmp(&(&b.table, &b.name)))
        });
        out
    }

    /// Rounded for storage: three decimals is a thousandth of a registration.
    pub fn rounded(mut self) -> Self {
        let round = |v: &mut f64| *v = (*v * 1000.0).round() / 1000.0;
        self.observed.iter_mut().for_each(round);
        for counts in &mut self.indexes {
            counts.registrations.iter_mut().for_each(round);
        }
        self
    }
}

/// One index's demand, for an operator (see [`DemandProfile::summary`]).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct IndexDemandSummary {
    pub table: String,
    pub name: String,
    /// Decayed registrations that read it, all week.
    pub registrations: f64,
    /// Registrations per served hour over the week; `None` until a day served.
    pub week_rate: Option<f64>,
    /// Per hour of the week, Monday 00:00 UTC first: registrations per served
    /// hour, `None` for an hour not served long enough to tell.
    pub rates: Vec<Option<f64>>,
    /// Per hour of the week: whether the index is warm in it (every hour for
    /// `always`). The lead before a warm hour is not marked.
    pub warm_hours: Vec<bool>,
    /// `None`: never warm on its own (built on first use, kept for the grace).
    pub warmth: Option<Warmth>,
    /// Wanted at the time asked.
    pub warm_now: bool,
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
        assert!(profile.warm_at(MONDAY + HOUR_MS).is_empty(), "once is not a habit");
        profile.note(&uses(&["a"]), MONDAY + HOUR_MS + 60_000);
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
    fn a_profile_of_another_layout_is_ignored() {
        let mut odd = DemandProfile { at_ms: MONDAY, observed: vec![1.0; 24], indexes: Vec::new() };
        odd.indexes.push(IndexCounts { table: "t".into(), name: "i".into(), registrations: vec![1.0; 24] });
        let mut profile = DemandProfile::default();
        profile.absorb(odd);
        assert!(profile.is_empty());
    }

    #[test]
    fn a_summary_shows_every_hour_and_why_an_index_is_warm() {
        let mut profile = DemandProfile { at_ms: MONDAY, ..Default::default() };
        for day in 0..14 {
            let midnight = MONDAY + day * 24 * HOUR_MS;
            profile.observe(midnight, midnight + 24 * HOUR_MS);
            profile.note(&uses(&["report"]), midnight + 3 * HOUR_MS);
        }
        profile.note(&uses(&["once"]), MONDAY + 5 * HOUR_MS);
        let summary = profile.summary(MONDAY + 14 * 24 * HOUR_MS + 3 * HOUR_MS);
        assert_eq!(summary[0].name, "report", "wanted now comes first");
        assert!(summary[0].warm_now);
        assert_eq!(summary[0].warmth, Some(Warmth::Periodic { hours: 7 }));
        assert_eq!(summary[0].rates.len(), WEEK_HOURS);
        assert!((summary[0].rates[3].unwrap() - 1.0).abs() < 1e-9);
        assert_eq!(summary[0].warm_hours.iter().filter(|w| **w).count(), 7);
        assert!(summary[0].warm_hours[3] && !summary[0].warm_hours[4]);
        assert_eq!(summary[1].name, "once");
        assert_eq!((summary[1].warmth, summary[1].warm_now), (None, false));
        assert_eq!(serde_json::to_value(Warmth::Periodic { hours: 7 }).unwrap(), serde_json::json!({ "kind": "periodic", "hours": 7 }));
        assert!(DemandProfile::default().summary(MONDAY).is_empty());
    }
}
