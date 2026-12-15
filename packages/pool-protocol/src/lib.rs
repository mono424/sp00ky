//! Wire protocol between `spky-agent` (on a pool machine) and the scheduler.
//!
//! Plain HTTP + JSON, and **the machine always dials out**: nothing ever connects
//! to a machine, so pool machines need no inbound ports and no service discovery.
//!
//! ```text
//! POST /pool/v1/hello    once per agent start   -> how to run and watch the backend
//! POST /pool/v1/ready    backend is healthy     -> machine starts accepting jobs
//! POST /pool/v1/poll     every few seconds      -> heartbeat in, commands out
//! POST /pool/v1/result   a job attempt ended    -> terminal write, fenced
//! ```
//!
//! The scheduler keeps **no per-agent command queue**. Every `poll` reply is derived
//! from database state at that moment: a job bound to this machine that the agent
//! does not report running becomes an `Assign`; a job the agent reports that is no
//! longer bound to it becomes a `Cancel`. A scheduler restart therefore loses
//! nothing, and a lost reply is simply re-derived on the next poll.
//!
//! Every request carries `Authorization: Bearer <machine token>`.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Route prefix on the scheduler's pool listener.
pub const ROUTE_PREFIX: &str = "/pool/v1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HelloRequest {
    pub machine: String,
    #[serde(default)]
    pub agent_version: String,
}

/// Everything the agent needs to supervise the backend on its machine.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HelloReply {
    /// Port the backend listens on, on the machine's loopback.
    pub port: u16,
    /// Path probed until it answers 2xx before the machine reports ready.
    /// `None` = a TCP connect to `port` is enough.
    #[serde(default)]
    pub healthcheck: Option<String>,
    /// Extra environment for the backend process (secrets travel here, over the
    /// authenticated channel, never in provider user-data).
    #[serde(default)]
    pub env: std::collections::BTreeMap<String, String>,
    /// Seconds between polls. Also the heartbeat period.
    pub poll_secs: u64,
    /// Job lease. The agent stops a job on its own once it has gone
    /// `lease_secs - stop_margin_secs` without a successful poll, which is always
    /// before the scheduler may hand the job to another machine.
    pub lease_secs: u64,
    pub stop_margin_secs: u64,
    /// Restart the backend process after every job.
    pub recycle_per_job: bool,
    /// With no scheduler contact for this long the agent shuts its machine down
    /// (the dead-man switch behind the provider-side reaper).
    pub orphan_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReadyRequest {
    pub machine: String,
}

/// One job attempt as the agent knows it. `(job, epoch)` is the identity: the
/// same job under a later epoch is a different attempt.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobRef {
    pub job: String,
    pub epoch: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct PollRequest {
    pub machine: String,
    /// Attempts currently running on this machine.
    #[serde(default)]
    pub running: Vec<JobRef>,
    /// Free-form self report, stored as is on the machine row: the live view.
    /// The agent sends `{agent, running, host}`, `host` being its newest
    /// [`MachineSample`] (omitted until one exists).
    #[serde(default)]
    pub stats: Option<Value>,
    /// Machine samples ([`MachineSample`] JSON), oldest first. Opaque to the
    /// scheduler: it only forwards them to Sp00ky Cloud. Never deserialised
    /// into `MachineSample` here, so a bad or newer sample cannot fail the poll.
    /// Anything but an array (a future or broken agent) reads as no samples.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "lenient_samples"
    )]
    pub samples: Vec<Value>,
}

/// `samples` must never fail a poll: an array is taken as is, anything else
/// (null, an object, a string) is read as no samples.
fn lenient_samples<'de, D>(de: D) -> Result<Vec<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(match Value::deserialize(de)? {
        Value::Array(samples) => samples,
        _ => Vec::new(),
    })
}

/// One measurement of a whole machine over one interval, as the agent builds
/// it (see `docs/machine-metrics.md`). Rates and percentages cover the
/// `interval_ms` that ended at `at_ms`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MachineSample {
    /// End of the interval, unix milliseconds (wall clock).
    pub at_ms: i64,
    /// Length of the interval the rates cover, from a monotonic clock.
    pub interval_ms: u64,
    /// Logical CPUs.
    pub vcpus: u32,
    /// Busy share of the WHOLE machine, 0..100 (steal counts as busy).
    pub cpu_pct: f64,
    /// Time the hypervisor gave to other tenants, 0..100.
    pub steal_pct: f64,
    pub iowait_pct: f64,
    pub load1: f64,
    pub mem_total_bytes: u64,
    /// `MemTotal - MemAvailable`.
    pub mem_used_bytes: u64,
    /// Bytes per second.
    pub net_rx_bps: u64,
    pub net_tx_bps: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_total_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_used_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    /// Run this attempt: `POST http://127.0.0.1:{port}{path}` with `payload`,
    /// held open until the backend answers or `deadline_secs` passes.
    Assign {
        job: String,
        epoch: i64,
        path: String,
        payload: Value,
        deadline_secs: u64,
    },
    /// Stop this attempt. Its result, if any, no longer counts.
    Cancel { job: String, epoch: i64 },
    /// Stop everything and exit; the machine is being taken away.
    Shutdown,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct PollReply {
    #[serde(default)]
    pub commands: Vec<Command>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outcome {
    /// Backend answered 2xx. `body` is its response, verbatim.
    Success { body: String },
    /// Backend answered non-2xx, or the request failed. Retried per the row's
    /// retry budget.
    Failed { code: Value, reason: String },
    /// Stopped on a `Cancel`. Terminal, never retried.
    Cancelled,
    /// Stopped for exceeding `deadline_secs`. Terminal, never retried.
    DeadlineExceeded,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ResultRequest {
    pub machine: String,
    pub job: String,
    pub epoch: i64,
    pub outcome: Outcome,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ResultReply {
    /// False when the attempt was already fenced out (reclaimed, killed). The
    /// agent just drops it either way.
    pub accepted: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn commands_are_tagged_for_forward_compatibility() {
        let assign = Command::Assign {
            job: "render_job:a".into(),
            epoch: 2,
            path: "/render".into(),
            payload: json!({ "streamId": "s" }),
            deadline_secs: 60,
        };
        let v = serde_json::to_value(&assign).unwrap();
        assert_eq!(v["type"], "assign");
        assert_eq!(serde_json::from_value::<Command>(v).unwrap(), assign);
        assert_eq!(
            serde_json::to_value(Command::Shutdown).unwrap(),
            json!({ "type": "shutdown" })
        );
    }

    #[test]
    fn a_minimal_poll_parses() {
        let req: PollRequest =
            serde_json::from_value(json!({ "machine": "_00_machine:x" })).unwrap();
        assert!(req.running.is_empty());
        assert!(req.stats.is_none());
    }

    fn sample(at_ms: i64) -> MachineSample {
        MachineSample {
            at_ms,
            interval_ms: 5000,
            vcpus: 4,
            cpu_pct: 87.3,
            steal_pct: 6.1,
            iowait_pct: 0.4,
            load1: 3.92,
            mem_total_bytes: 8_104_976_384,
            mem_used_bytes: 4_904_935_424,
            net_rx_bps: 123_456,
            net_tx_bps: 654_321,
            disk_total_bytes: Some(80_307_429_376),
            disk_used_bytes: None,
        }
    }

    #[test]
    fn a_poll_round_trips_with_and_without_samples() {
        let bare = PollRequest {
            machine: "_00_machine:x".into(),
            running: vec![JobRef {
                job: "job:a".into(),
                epoch: 1,
            }],
            stats: Some(json!({ "agent": "1", "running": 1 })),
            samples: vec![],
        };
        let v = serde_json::to_value(&bare).unwrap();
        assert!(v.get("samples").is_none(), "an empty buffer is not sent");
        assert_eq!(serde_json::from_value::<PollRequest>(v).unwrap(), bare);

        let with = PollRequest {
            samples: vec![
                serde_json::to_value(sample(1)).unwrap(),
                serde_json::to_value(sample(2)).unwrap(),
            ],
            ..bare
        };
        let v = serde_json::to_value(&with).unwrap();
        assert_eq!(v["samples"][1]["at_ms"], 2);
        assert_eq!(serde_json::from_value::<PollRequest>(v).unwrap(), with);
    }

    #[test]
    fn an_old_poll_without_samples_parses() {
        let req: PollRequest = serde_json::from_value(json!({
            "machine": "_00_machine:x",
            "running": [{ "job": "job:a", "epoch": 3 }],
            "stats": { "agent": "0.0.1", "running": 1 },
        }))
        .unwrap();
        assert!(req.samples.is_empty());
        assert_eq!(req.running.len(), 1);
    }

    #[test]
    fn garbage_samples_never_fail_the_poll() {
        let req: PollRequest = serde_json::from_value(json!({
            "machine": "_00_machine:x",
            "samples": [null, "nope", 42, { "at_ms": "yesterday", "cpu_pct": [] }, { "future": true }],
        }))
        .unwrap();
        assert_eq!(
            req.samples.len(),
            5,
            "kept as is, for the control plane to judge"
        );
        for not_an_array in [json!(null), json!({ "at_ms": 1 }), json!("x"), json!(7)] {
            let req: PollRequest = serde_json::from_value(json!({
                "machine": "_00_machine:x",
                "samples": not_an_array,
            }))
            .expect("a samples field that is not an array never fails the poll");
            assert!(req.samples.is_empty());
        }
    }

    #[test]
    fn a_sample_matches_the_contract_and_skips_unknown_disk() {
        let v = serde_json::to_value(sample(1_797_299_405_123)).unwrap();
        for key in [
            "at_ms",
            "interval_ms",
            "vcpus",
            "cpu_pct",
            "steal_pct",
            "iowait_pct",
            "load1",
            "mem_total_bytes",
            "mem_used_bytes",
            "net_rx_bps",
            "net_tx_bps",
            "disk_total_bytes",
        ] {
            assert!(v.get(key).is_some(), "{key} missing");
        }
        assert!(
            v.get("disk_used_bytes").is_none(),
            "unknown is omitted, not null"
        );
        assert_eq!(
            serde_json::from_value::<MachineSample>(v).unwrap(),
            sample(1_797_299_405_123)
        );
    }

    #[test]
    fn outcomes_round_trip() {
        for o in [
            Outcome::Success { body: "{}".into() },
            Outcome::Failed {
                code: json!(500),
                reason: "boom".into(),
            },
            Outcome::Cancelled,
            Outcome::DeadlineExceeded,
        ] {
            let v = serde_json::to_value(&o).unwrap();
            assert_eq!(serde_json::from_value::<Outcome>(v).unwrap(), o);
        }
    }
}
