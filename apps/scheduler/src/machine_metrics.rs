//! Machine metrics: pool machines' samples, on their way to Sp00ky Cloud.
//!
//! Every pool agent measures its machine every 5 s and sends what it has on
//! each poll (`PollRequest.samples`, see `docs/machine-metrics.md`). The poll
//! handler hands them here and goes on: nothing in this module can fail or
//! delay a poll, because a poll is what keeps a machine's jobs leased.
//!
//! The samples stay opaque JSON. Only the control plane validates them, so a
//! new sample field needs no scheduler release. They are queued per machine
//! and flushed every 15 s (sooner once 2 000 are waiting) to
//!
//! ```text
//! POST {SPKY_CLOUD_API_URL}/v1/internal/projects/{project}/machine-metrics
//! { "machines": [ { "machine_id": "_00_machine:<key>", "samples": [ ... ] } ] }
//! ```
//!
//! through [`CloudLink`], which keeps the history for 7 days. An unlinked
//! scheduler has no forwarder: its machines' live view
//! (`_00_machine.agent.host`) works without one.
//!
//! What happens to a request is decided by its answer:
//!
//! - 2xx: delivered.
//! - 5xx, unreachable, 408, 429: requeued (still bounded), sent again next tick.
//! - 404, 405, 501 (an older control plane, or one without InfluxDB) and 502
//!   `cloud_auth` (`CloudLink`'s rewrite of an upstream 401/403): forwarding
//!   switches off for 10 minutes and drops samples at the door.
//! - any other 4xx: that request is dropped.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use serde_json::{json, Value};
use tokio::sync::Notify;
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::admin::cloud::CloudLink;
use crate::admin::ApiError;

/// Most samples one poll may hand over (10 minutes at 5 s); the newest win.
pub const POLL_SAMPLES_MAX: usize = 120;

/// The newest `max` of a poll's samples.
pub fn newest(mut samples: Vec<Value>, max: usize) -> Vec<Value> {
    if samples.len() > max {
        samples.drain(..samples.len() - max);
    }
    samples
}

#[derive(Debug, Clone)]
pub struct Limits {
    /// Queue bound per machine (one hour at 5 s); the oldest go first.
    pub per_machine: usize,
    /// Machines with a queue at once; samples of any further machine drop.
    pub machines: usize,
    /// Flush before the tick once this many samples wait.
    pub flush_at: usize,
    pub request_machines: usize,
    pub request_per_machine: usize,
    pub request_samples: usize,
    pub flush_every: Duration,
    /// How long forwarding stays off after the control plane said it cannot
    /// take samples (or does not accept this scheduler's credentials).
    pub pause_for: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            per_machine: 720,
            machines: 200,
            flush_at: 2000,
            request_machines: 64,
            request_per_machine: 600,
            request_samples: 2000,
            flush_every: Duration::from_secs(15),
            pause_for: Duration::from_secs(600),
        }
    }
}

/// One request's worth: `(machine, samples)`, each machine at most once.
type Batch = Vec<(String, Vec<Value>)>;

#[derive(Default)]
struct State {
    queues: BTreeMap<String, VecDeque<Value>>,
    queued: usize,
    paused_until: Option<Instant>,
    /// The last flush was told to come back later: wait for the tick, however
    /// full the queue gets, rather than retry at the rate polls arrive.
    backing_off: bool,
    dropped: u64,
    last_drop_log: Option<Instant>,
    last_refusal_log: Option<Instant>,
    /// Per machine, the newest `at_ms` already offered. An agent whose poll
    /// failed (scheduler database down, 503) re-sends its whole buffer every
    /// second; without this the queue would fill with copies of the same
    /// samples during exactly that incident.
    newest_offered: BTreeMap<String, i64>,
}

impl State {
    fn paused(&mut self, now: Instant) -> bool {
        match self.paused_until {
            Some(until) if now < until => true,
            Some(_) => {
                self.paused_until = None;
                info!("Machine metrics: forwarding to Sp00ky Cloud resumes");
                false
            }
            None => false,
        }
    }

    /// Counted, and logged at most once a minute.
    fn drop_samples(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        self.dropped += n as u64;
        let now = Instant::now();
        if self
            .last_drop_log
            .map_or(true, |at| now.duration_since(at) >= Duration::from_secs(60))
        {
            warn!(
                dropped = self.dropped,
                "Machine metrics: queue full, samples dropped"
            );
            self.dropped = 0;
            self.last_drop_log = Some(now);
        }
    }

    /// Drop the samples of `machine` this forwarder has already been offered
    /// (by `at_ms`, the one field peeked at; a sample without it passes and is
    /// judged by the control plane). Remembers the newest `at_ms` offered.
    fn only_new(&mut self, limits: &Limits, machine: &str, samples: Vec<Value>) -> Vec<Value> {
        let seen = self.newest_offered.get(machine).copied();
        let at = |s: &Value| s.get("at_ms").and_then(Value::as_i64);
        let fresh: Vec<Value> = samples
            .into_iter()
            .filter(|s| match (at(s), seen) {
                (Some(t), Some(newest)) => t > newest,
                _ => true,
            })
            .collect();
        if let Some(t) = fresh.iter().filter_map(at).max() {
            // Bounded like the queues: forget machines no longer queued once
            // the map outgrows several pools' worth of machines.
            if self.newest_offered.len() >= limits.machines * 4
                && !self.newest_offered.contains_key(machine)
            {
                let queues = &self.queues;
                self.newest_offered.retain(|m, _| queues.contains_key(m));
            }
            let entry = self.newest_offered.entry(machine.to_string()).or_insert(t);
            *entry = (*entry).max(t);
        }
        fresh
    }

    /// Append `samples` to `machine`'s queue (or, `front`, before what it
    /// holds), then enforce the bounds.
    fn enqueue(&mut self, limits: &Limits, machine: &str, samples: Vec<Value>, front: bool) {
        if samples.is_empty() {
            return;
        }
        if !self.queues.contains_key(machine) && self.queues.len() >= limits.machines {
            let n = samples.len();
            self.drop_samples(n);
            return;
        }
        let queue = self.queues.entry(machine.to_string()).or_default();
        let added = samples.len();
        if front {
            for s in samples.into_iter().rev() {
                queue.push_front(s);
            }
        } else {
            queue.extend(samples);
        }
        let mut over = 0;
        while queue.len() > limits.per_machine {
            queue.pop_front();
            over += 1;
        }
        self.queued = self.queued + added - over;
        self.drop_samples(over);
    }

    /// Everything queued, cut into requests within the limits, oldest first.
    fn take_batches(&mut self, limits: &Limits) -> Vec<Batch> {
        let mut batches = Vec::new();
        let mut cur: Batch = Vec::new();
        let mut cur_samples = 0usize;
        for (machine, mut rest) in std::mem::take(&mut self.queues) {
            // Samples are moved into the batches, never cloned: this runs
            // under the mutex the poll handler's `offer` takes.
            while !rest.is_empty() {
                let full = cur.len() >= limits.request_machines
                    || cur_samples >= limits.request_samples
                    // A machine appears once per request.
                    || cur.last().is_some_and(|(m, _)| *m == machine);
                if full {
                    batches.push(std::mem::take(&mut cur));
                    cur_samples = 0;
                }
                let room = limits
                    .request_per_machine
                    .min(limits.request_samples - cur_samples);
                let n = room.min(rest.len());
                cur.push((machine.clone(), rest.drain(..n).collect()));
                cur_samples += n;
            }
        }
        if !cur.is_empty() {
            batches.push(cur);
        }
        self.queued = 0;
        batches
    }
}

/// What the control plane's answer means for a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Delivered,
    Retry,
    Pause,
    Drop,
}

fn verdict(result: &Result<(StatusCode, Value), ApiError>) -> Verdict {
    let (status, body) = match result {
        Ok(_) => return Verdict::Delivered,
        Err((status, body)) => (status.as_u16(), &body.0),
    };
    match status {
        502 if body.get("code").and_then(Value::as_str) == Some("cloud_auth") => Verdict::Pause,
        404 | 405 | 501 => Verdict::Pause,
        408 | 429 | 500..=599 => Verdict::Retry,
        _ => Verdict::Drop,
    }
}

struct Inner {
    link: CloudLink,
    limits: Limits,
    state: Mutex<State>,
    wake: Notify,
}

/// Queues pool machines' samples and delivers them to Sp00ky Cloud. Cheap to
/// clone; every clone is the same queue.
#[derive(Clone)]
pub struct MachineMetricsForwarder {
    inner: Arc<Inner>,
}

impl MachineMetricsForwarder {
    pub fn new(link: CloudLink) -> Self {
        Self::with_limits(link, Limits::default())
    }

    pub fn with_limits(link: CloudLink, limits: Limits) -> Self {
        Self {
            inner: Arc::new(Inner {
                link,
                limits,
                state: Mutex::new(State::default()),
                wake: Notify::new(),
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Take one poll's samples. Never blocks on I/O and never fails: at worst
    /// the samples are dropped.
    pub fn offer(&self, machine: &str, samples: Vec<Value>) {
        if samples.is_empty() {
            return;
        }
        let limits = &self.inner.limits;
        let mut state = self.state();
        if state.paused(Instant::now()) {
            return;
        }
        let samples = state.only_new(limits, machine, samples);
        state.enqueue(limits, machine, samples, false);
        if state.queued >= limits.flush_at && !state.backing_off {
            self.inner.wake.notify_one();
        }
    }

    /// Samples waiting for `machine`.
    pub fn queued_for(&self, machine: &str) -> usize {
        self.state().queues.get(machine).map_or(0, VecDeque::len)
    }

    pub fn queued(&self) -> usize {
        self.state().queued
    }

    pub fn is_paused(&self) -> bool {
        self.state().paused(Instant::now())
    }

    /// Deliver everything queued now. Requests go one at a time, oldest
    /// samples first; see the module docs for what each answer does.
    pub async fn flush(&self) {
        let batches = {
            let mut state = self.state();
            if state.paused(Instant::now()) {
                return;
            }
            state.take_batches(&self.inner.limits)
        };
        let mut pending = batches.into_iter();
        while let Some(batch) = pending.next() {
            let machines: Vec<Value> = batch
                .iter()
                .map(|(machine, samples)| json!({ "machine_id": machine, "samples": samples }))
                .collect();
            let sent = self
                .inner
                .link
                .post("/machine-metrics", json!({ "machines": machines }))
                .await;
            let message = || match &sent {
                Ok(_) => String::new(),
                Err((status, body)) => format!(
                    "{} {}",
                    status.as_u16(),
                    body.0.get("error").and_then(Value::as_str).unwrap_or("")
                ),
            };
            match verdict(&sent) {
                Verdict::Delivered => {
                    let n: usize = batch.iter().map(|(_, s)| s.len()).sum();
                    debug!(samples = n, "Machine metrics delivered");
                    self.state().backing_off = false;
                }
                Verdict::Retry => {
                    debug!(error = %message(), "Machine metrics: control plane busy, retrying next tick");
                    let mut state = self.state();
                    state.backing_off = true;
                    // Back in front of anything that arrived meanwhile, in order.
                    let mut back: BTreeMap<String, Vec<Value>> = BTreeMap::new();
                    for (machine, samples) in std::iter::once(batch).chain(pending).flatten() {
                        back.entry(machine).or_default().extend(samples);
                    }
                    for (machine, samples) in back {
                        state.enqueue(&self.inner.limits, &machine, samples, true);
                    }
                    return;
                }
                Verdict::Pause => {
                    let mut state = self.state();
                    state.paused_until = Some(Instant::now() + self.inner.limits.pause_for);
                    let queued = std::mem::take(&mut state.queues);
                    state.queued = 0;
                    warn!(
                        error = %message(),
                        pause_secs = self.inner.limits.pause_for.as_secs(),
                        dropped_requests = 1 + pending.len(),
                        dropped_machines = queued.len(),
                        "Machine metrics: Sp00ky Cloud does not take them, forwarding is off for a while"
                    );
                    return;
                }
                Verdict::Drop => {
                    let mut state = self.state();
                    let now = Instant::now();
                    if state
                        .last_refusal_log
                        .map_or(true, |at| now.duration_since(at) >= Duration::from_secs(60))
                    {
                        warn!(error = %message(), "Machine metrics: Sp00ky Cloud refused a request, dropped it");
                        state.last_refusal_log = Some(now);
                    }
                }
            }
        }
    }

    /// The flush loop: every `flush_every`, or as soon as enough is queued.
    pub async fn run(self) {
        let mut tick = tokio::time::interval(self.inner.limits.flush_every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = self.inner.wake.notified() => {
                    if self.state().backing_off {
                        continue;
                    }
                }
            }
            self.flush().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;

    use axum::extract::State as AxState;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use axum::{Json, Router};

    use super::*;

    #[derive(Default)]
    struct Plane {
        /// Bodies received, in order.
        got: StdMutex<Vec<Value>>,
        /// Statuses to answer with, in order; 200 once empty.
        answers: StdMutex<VecDeque<u16>>,
    }

    async fn ingest(
        AxState(p): AxState<Arc<Plane>>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        assert_eq!(
            headers.get("authorization").and_then(|v| v.to_str().ok()),
            Some("Bearer cluster-secret")
        );
        p.got.lock().unwrap().push(body);
        let code = p.answers.lock().unwrap().pop_front().unwrap_or(200);
        let status = StatusCode::from_u16(code).unwrap();
        let reply = if status.is_success() {
            json!({ "accepted": 1, "skipped": 0 })
        } else {
            json!({ "error": "no", "code": "whatever" })
        };
        (status, Json(reply))
    }

    async fn forwarder() -> (MachineMetricsForwarder, Arc<Plane>) {
        let plane = Arc::new(Plane::default());
        let router = Router::new()
            .route(
                "/v1/internal/projects/:project/machine-metrics",
                post(ingest),
            )
            .with_state(plane.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let link = CloudLink::new(url, "whitepawn".into(), "cluster-secret".into()).unwrap();
        (MachineMetricsForwarder::new(link), plane)
    }

    fn samples(from: i64, n: usize) -> Vec<Value> {
        (0..n as i64)
            .map(|i| json!({ "at_ms": from + i }))
            .collect()
    }

    fn machine(i: usize) -> String {
        format!("_00_machine:m{i:03}")
    }

    /// `(machines, samples, max per machine)` of every request received.
    fn shapes(plane: &Plane) -> Vec<(usize, usize, usize)> {
        plane
            .got
            .lock()
            .unwrap()
            .iter()
            .map(|body| {
                let ms = body["machines"].as_array().unwrap();
                let per: Vec<usize> = ms
                    .iter()
                    .map(|m| m["samples"].as_array().unwrap().len())
                    .collect();
                (
                    ms.len(),
                    per.iter().sum(),
                    per.iter().copied().max().unwrap_or(0),
                )
            })
            .collect()
    }

    #[test]
    fn a_poll_hands_over_its_newest_120() {
        let kept = newest(samples(0, 150), POLL_SAMPLES_MAX);
        assert_eq!(kept.len(), 120);
        assert_eq!(kept[0]["at_ms"], 30);
        assert_eq!(kept[119]["at_ms"], 149);
        assert_eq!(newest(samples(0, 3), POLL_SAMPLES_MAX).len(), 3);
    }

    #[tokio::test]
    async fn a_resent_buffer_is_queued_once() {
        let (fwd, plane) = forwarder().await;
        // An agent whose polls fail re-sends its whole ring each second.
        fwd.offer("_00_machine:a", samples(0, 120));
        fwd.offer("_00_machine:a", samples(0, 120));
        fwd.offer("_00_machine:a", samples(0, 121)); // one new sample
        assert_eq!(fwd.queued_for("_00_machine:a"), 121);
        // Another machine's timeline is its own.
        fwd.offer("_00_machine:b", samples(0, 3));
        assert_eq!(fwd.queued_for("_00_machine:b"), 3);
        fwd.flush().await;
        // Already delivered samples offered again stay out too.
        fwd.offer("_00_machine:a", samples(100, 21));
        assert_eq!(fwd.queued_for("_00_machine:a"), 0);
        assert_eq!(shapes(&plane), vec![(2, 124, 121)]);
    }

    #[tokio::test]
    async fn garbage_is_forwarded_as_is_for_the_control_plane_to_judge() {
        let (fwd, plane) = forwarder().await;
        fwd.offer(
            "_00_machine:a",
            vec![Value::Null, json!("x"), json!({ "at_ms": "soon" })],
        );
        fwd.flush().await;
        let got = plane.got.lock().unwrap()[0].clone();
        assert_eq!(got["machines"][0]["machine_id"], "_00_machine:a");
        assert_eq!(got["machines"][0]["samples"][1], "x");
    }

    #[tokio::test]
    async fn each_machine_keeps_its_newest_720_and_at_most_200_machines_queue() {
        let (fwd, _plane) = forwarder().await;
        for chunk in 0..7 {
            fwd.offer("_00_machine:a", samples(chunk * 120, 120));
        }
        assert_eq!(fwd.queued_for("_00_machine:a"), 720);
        for i in 0..250 {
            fwd.offer(&machine(i), samples(0, 1));
        }
        assert_eq!(fwd.queued_for(&machine(198)), 1);
        assert_eq!(
            fwd.queued_for(&machine(199)),
            0,
            "200 machines, the first one included"
        );
        assert_eq!(fwd.queued(), 720 + 199);

        let (fwd, plane) = forwarder().await;
        for chunk in 0..7 {
            fwd.offer("_00_machine:a", samples(chunk * 120, 120));
        }
        fwd.flush().await;
        let first = &plane.got.lock().unwrap()[0];
        assert_eq!(
            first["machines"][0]["samples"][0]["at_ms"], 120,
            "the oldest went"
        );
    }

    #[tokio::test]
    async fn requests_are_split_at_64_machines_600_per_machine_and_2000_samples() {
        // 64 machines max: 100 machines of 5 samples.
        let (fwd, plane) = forwarder().await;
        for i in 0..100 {
            fwd.offer(&machine(i), samples(0, 5));
        }
        fwd.flush().await;
        assert_eq!(shapes(&plane), vec![(64, 320, 5), (36, 180, 5)]);

        // 600 per machine: one machine with 720 goes out as 600 then 120,
        // never twice in one request.
        let (fwd, plane) = forwarder().await;
        for chunk in 0..6 {
            fwd.offer("_00_machine:a", samples(chunk * 120, 120));
        }
        fwd.offer("_00_machine:a", samples(10_000, 120));
        fwd.offer("_00_machine:b", samples(0, 10));
        fwd.flush().await;
        assert_eq!(shapes(&plane), vec![(1, 600, 600), (2, 130, 120)]);
        let got = plane.got.lock().unwrap();
        assert_eq!(
            got[1]["machines"][0]["samples"][0]["at_ms"], 10_000,
            "in order"
        );

        // 2000 per request: 5 machines of 500.
        drop(got);
        let (fwd, plane) = forwarder().await;
        for i in 0..5 {
            for chunk in 0..5 {
                fwd.offer(&machine(i), samples(chunk * 100, 100));
            }
        }
        fwd.flush().await;
        let s = shapes(&plane);
        assert!(
            s.iter().all(|(_, n, per)| *n <= 2000 && *per <= 600),
            "{s:?}"
        );
        assert_eq!(s.iter().map(|(_, n, _)| n).sum::<usize>(), 2500);
        assert_eq!(s[0].1, 2000);
    }

    #[tokio::test]
    async fn a_5xx_requeues_in_order_and_the_next_flush_delivers() {
        let (fwd, plane) = forwarder().await;
        plane.answers.lock().unwrap().push_back(503);
        fwd.offer("_00_machine:a", samples(0, 3));
        fwd.flush().await;
        assert_eq!(fwd.queued_for("_00_machine:a"), 3, "requeued");
        fwd.offer("_00_machine:a", samples(3, 2)); // arrived meanwhile
        assert!(!fwd.is_paused());

        fwd.flush().await;
        assert_eq!(fwd.queued(), 0);
        let got = plane.got.lock().unwrap();
        let at: Vec<i64> = got[1]["machines"][0]["samples"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["at_ms"].as_i64().unwrap())
            .collect();
        assert_eq!(at, vec![0, 1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn a_retry_also_keeps_the_requests_not_yet_sent() {
        let (fwd, plane) = forwarder().await;
        plane.answers.lock().unwrap().push_back(429);
        for i in 0..100 {
            fwd.offer(&machine(i), samples(0, 2));
        }
        fwd.flush().await;
        assert_eq!(
            plane.got.lock().unwrap().len(),
            1,
            "stops at the first refusal"
        );
        assert_eq!(fwd.queued(), 200);
    }

    #[tokio::test]
    async fn a_missing_route_pauses_forwarding_and_drops_at_the_door() {
        for code in [404u16, 405, 501] {
            let (fwd, plane) = forwarder().await;
            plane.answers.lock().unwrap().push_back(code);
            fwd.offer("_00_machine:a", samples(0, 3));
            fwd.flush().await;
            assert!(fwd.is_paused(), "{code}");
            assert_eq!(fwd.queued(), 0);
            fwd.offer("_00_machine:a", samples(3, 3));
            assert_eq!(fwd.queued(), 0, "dropped at the door");
            fwd.flush().await;
            assert_eq!(
                plane.got.lock().unwrap().len(),
                1,
                "nothing sent while paused"
            );
        }
    }

    #[tokio::test]
    async fn rejected_credentials_pause_instead_of_retrying_every_tick() {
        // CloudLink turns the control plane's 401 into 502 `cloud_auth`.
        let (fwd, plane) = forwarder().await;
        plane.answers.lock().unwrap().push_back(401);
        fwd.offer("_00_machine:a", samples(0, 3));
        fwd.flush().await;
        assert!(fwd.is_paused());
        assert_eq!(fwd.queued(), 0);

        // A plain 502 (a proxy in the way) is an outage: retried.
        let (fwd, plane) = forwarder().await;
        plane.answers.lock().unwrap().push_back(502);
        fwd.offer("_00_machine:a", samples(0, 3));
        fwd.flush().await;
        assert!(!fwd.is_paused());
        assert_eq!(fwd.queued(), 3);
    }

    #[tokio::test]
    async fn a_pause_ends() {
        let plane = Arc::new(Plane::default());
        plane.answers.lock().unwrap().push_back(404);
        let router = Router::new()
            .route(
                "/v1/internal/projects/:project/machine-metrics",
                post(ingest),
            )
            .with_state(plane.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let link = CloudLink::new(url, "whitepawn".into(), "cluster-secret".into()).unwrap();
        let fwd = MachineMetricsForwarder::with_limits(
            link,
            Limits {
                pause_for: Duration::from_millis(50),
                ..Limits::default()
            },
        );
        fwd.offer("_00_machine:a", samples(0, 1));
        fwd.flush().await;
        assert!(fwd.is_paused());
        tokio::time::sleep(Duration::from_millis(80)).await;
        fwd.offer("_00_machine:a", samples(1, 1));
        assert_eq!(fwd.queued(), 1);
        fwd.flush().await;
        assert_eq!(plane.got.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn another_4xx_drops_that_request_and_carries_on() {
        let (fwd, plane) = forwarder().await;
        plane.answers.lock().unwrap().push_back(400);
        for i in 0..100 {
            fwd.offer(&machine(i), samples(0, 1));
        }
        fwd.flush().await;
        assert_eq!(
            plane.got.lock().unwrap().len(),
            2,
            "the second request still went"
        );
        assert_eq!(fwd.queued(), 0);
        assert!(!fwd.is_paused());
    }

    #[tokio::test]
    async fn the_loop_flushes_early_once_2000_wait() {
        let (fwd, plane) = forwarder().await;
        tokio::spawn(fwd.clone().run()); // the 15 s tick will not come in this test
        for i in 0..20 {
            fwd.offer(&machine(i), samples(0, 100));
        }
        for _ in 0..200 {
            if !plane.got.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            !plane.got.lock().unwrap().is_empty(),
            "flushed before the tick"
        );
    }

    #[test]
    fn verdicts() {
        let err = |code: u16, body: Value| -> Result<(StatusCode, Value), ApiError> {
            Err((StatusCode::from_u16(code).unwrap(), axum::Json(body)))
        };
        assert_eq!(
            verdict(&Ok((StatusCode::OK, json!({})))),
            Verdict::Delivered
        );
        assert_eq!(
            verdict(&err(502, json!({ "code": "cloud_auth" }))),
            Verdict::Pause
        );
        assert_eq!(
            verdict(&err(502, json!({ "error": "unreachable" }))),
            Verdict::Retry
        );
        assert_eq!(verdict(&err(503, json!({}))), Verdict::Retry);
        assert_eq!(verdict(&err(408, json!({}))), Verdict::Retry);
        assert_eq!(verdict(&err(429, json!({}))), Verdict::Retry);
        assert_eq!(verdict(&err(404, json!({}))), Verdict::Pause);
        assert_eq!(verdict(&err(405, json!({}))), Verdict::Pause);
        assert_eq!(verdict(&err(501, json!({}))), Verdict::Pause);
        assert_eq!(verdict(&err(400, json!({}))), Verdict::Drop);
        assert_eq!(verdict(&err(413, json!({}))), Verdict::Drop);
        assert_eq!(verdict(&err(409, json!({}))), Verdict::Drop);
    }
}
