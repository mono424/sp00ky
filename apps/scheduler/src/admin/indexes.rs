//! `GET /admin/api/indexes`: the secondary indexes each SSP holds and when
//! they are wanted, for the console's warm-up page.
//!
//! Every serving SSP keeps a record in `_00_sync_evidence:⟨ssp_indexes:<id>⟩`
//! (`ssp_node::index_memory`): the indexes it holds, which of them demand
//! pins, and its demand profile. The profile is read through
//! [`ssp_protocol::index_demand`], the module the SSP decides with, so the
//! page shows the same warm set the SSP keeps.

use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use serde_json::{json, Value};
use ssp_protocol::index_demand::{self, DemandProfile};

use super::{api_error, db_unavailable, AdminState, ApiError};

/// Every SSP's record and nothing else of the table: ids `⟨ssp_indexes:…⟩`
/// (`;` sorts right after `:`).
const RECORDS: &str = "SELECT ssp_id, at_ms, indexes, demand FROM _00_sync_evidence:⟨ssp_indexes:⟩..⟨ssp_indexes;⟩;";

/// A serving SSP rewrites its record at least every ten minutes: one older
/// than this is from an SSP that stopped (retired, replaced, crashed).
const LIVE_MS: u64 = 20 * 60_000;

pub async fn list(State(state): State<AdminState>) -> Result<Json<Value>, ApiError> {
    let Some(db) = state.db() else { return Err(db_unavailable()) };
    // The SSP makes the table with its first record; until then SurrealDB
    // answers an error ("The table ... does not exist"), not nothing.
    let records = match db.handle().query(RECORDS).await.and_then(|mut r| r.take::<Vec<Value>>(0)) {
        Ok(rows) => rows,
        Err(e) if crate::replica::is_missing_error(&e) => Vec::new(),
        Err(e) => {
            db.note_error(&format!("{e:#}"));
            return Err(api_error(StatusCode::BAD_GATEWAY, format!("Database query failed: {e}")));
        }
    };
    Ok(Json(render(&records, now_ms())))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn round(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

/// The page's payload from the raw records at `now_ms`: serving SSPs first,
/// newest first; each index's idle age carried to now.
fn render(records: &[Value], now_ms: u64) -> Value {
    let mut ssps: Vec<Value> = records
        .iter()
        .filter_map(|record| {
            let ssp_id = record["ssp_id"].as_str()?;
            let at_ms = record["at_ms"].as_u64()?;
            let age_ms = now_ms.saturating_sub(at_ms);
            let indexes: Vec<Value> = record["indexes"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default()
                .iter()
                .map(|index| {
                    let idle = index["idle_ms"].as_u64().unwrap_or(0);
                    json!({
                        "table": index["table"],
                        "name": index["name"],
                        "fields": index["fields"],
                        "rows": index["rows"].as_u64().unwrap_or(0),
                        "bytes": index["bytes"].as_u64().unwrap_or(0),
                        "pinned": index["pinned"].as_bool().unwrap_or(false),
                        // 0: a view read it when the record was written.
                        "idle_ms": if idle == 0 { 0 } else { idle.saturating_add(age_ms) },
                    })
                })
                .collect();
            let demand = serde_json::from_value::<DemandProfile>(record["demand"].clone())
                .ok()
                .map(DemandProfile::sanitized)
                .map(|profile| {
                    let summary: Vec<Value> = profile
                        .summary(now_ms)
                        .into_iter()
                        .map(|s| {
                            json!({
                                "table": s.table,
                                "name": s.name,
                                "registrations": round(s.registrations),
                                "week_rate": s.week_rate.map(round),
                                "rates": s.rates.into_iter().map(|r| r.map(round)).collect::<Vec<_>>(),
                                "warm_hours": s.warm_hours,
                                "warmth": s.warmth,
                                "warm_now": s.warm_now,
                            })
                        })
                        .collect();
                    json!({
                        "observed_hours": round(profile.observed_hours()),
                        "observed": profile.observed.iter().copied().map(round).collect::<Vec<_>>(),
                        "indexes": summary,
                    })
                });
            Some(json!({
                "ssp_id": ssp_id,
                "at_ms": at_ms,
                "age_ms": age_ms,
                "live": age_ms <= LIVE_MS,
                "indexes": indexes,
                "demand": demand,
            }))
        })
        .collect();
    ssps.sort_by_key(|ssp| {
        (std::cmp::Reverse(ssp["live"].as_bool() == Some(true)), std::cmp::Reverse(ssp["at_ms"].as_u64().unwrap_or(0)))
    });
    json!({
        "now_ms": now_ms,
        "hour_of_week": index_demand::hour_of_week(now_ms),
        "warm_rate": index_demand::WARM_RATE,
        "lead_ms": index_demand::LEAD.as_millis() as u64,
        "half_life_ms": index_demand::HALF_LIFE.as_millis() as u64,
        "ssps": ssps,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use index_demand::{HOUR_MS, WEEK_HOURS};

    /// Monday 2026-12-07 00:00 UTC.
    const MONDAY: u64 = 1_796_601_600_000;

    #[test]
    fn records_render_live_first_with_aged_idle_and_the_demand_summary() {
        let mut profile = DemandProfile { at_ms: MONDAY, ..Default::default() };
        let uses = vec![("game".to_string(), "game_white".to_string())];
        for day in 0..14 {
            let midnight = MONDAY + day * 24 * HOUR_MS;
            profile.observe(midnight, midnight + 24 * HOUR_MS);
            profile.note(&uses, midnight + 3 * HOUR_MS);
        }
        let now = MONDAY + 14 * 24 * HOUR_MS + 3 * HOUR_MS;
        let records = vec![
            json!({ "ssp_id": "ssp-0-gold", "at_ms": now - 3 * HOUR_MS, "indexes": [] }),
            json!({
                "ssp_id": "ssp-0-gnew", "at_ms": now - 60_000,
                "indexes": [
                    { "table": "game", "name": "game_white", "fields": ["white", "date"], "idle_ms": 0, "rows": 9, "bytes": 900, "pinned": true },
                    { "table": "game", "name": "game_black", "fields": ["black"], "idle_ms": 5_000, "rows": 9, "bytes": 800 },
                ],
                "demand": profile,
            }),
            json!({ "ssp_id": "broken" }),
        ];
        let out = render(&records, now);
        assert_eq!(out["hour_of_week"], 3);
        let ssps = out["ssps"].as_array().unwrap();
        assert_eq!(ssps.len(), 2, "a record that does not read is left out");
        assert_eq!((ssps[0]["ssp_id"].as_str(), ssps[0]["live"].as_bool()), (Some("ssp-0-gnew"), Some(true)));
        assert_eq!(ssps[1]["live"], false);
        assert_eq!(ssps[1]["demand"], Value::Null);
        let held = ssps[0]["indexes"].as_array().unwrap();
        assert_eq!((held[0]["pinned"].as_bool(), held[0]["idle_ms"].as_u64()), (Some(true), Some(0)));
        assert_eq!(held[1]["pinned"], false, "records before the flag read as unpinned");
        assert_eq!(held[1]["idle_ms"], 65_000, "idle carried from the record to now");
        let demand = &ssps[0]["demand"];
        assert_eq!(demand["observed"].as_array().unwrap().len(), WEEK_HOURS);
        let index = &demand["indexes"][0];
        assert_eq!(index["name"], "game_white");
        assert_eq!(index["warm_now"], true);
        assert_eq!(index["warmth"], json!({ "kind": "periodic", "hours": 7 }));
        assert_eq!(index["rates"].as_array().unwrap().len(), WEEK_HOURS);
        assert_eq!(index["rates"][3], 1.0);
        assert_eq!(index["rates"][4], 0.0);
        assert_eq!((index["warm_hours"][3].as_bool(), index["warm_hours"][4].as_bool()), (Some(true), Some(false)));
    }

    #[test]
    fn no_records_is_an_empty_fleet() {
        let out = render(&[], MONDAY);
        assert_eq!(out["ssps"], json!([]));
        assert_eq!(out["warm_rate"], 0.5);
    }
}
