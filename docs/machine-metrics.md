# 24. Machine metrics (pool and dedicated machines)

Status: contract v3, 2026-12-15 (v1 reviewed, code reviewed; findings folded
in, and the text matches what was built).
Shared by the `spooky` repo (agent, pool protocol, scheduler, dashboard) and
this repo (control plane). Both copies of this file
(`spooky/docs/machine-metrics.md` and this one) must stay identical.

## Why

A job on a pool machine (first consumer: WhitePawn's cloud broadcast renderer,
Hetzner `cx33`) can be starved for CPU and nobody can tell afterwards. Today:

- The pool agent reports only `{agent, running}` on each poll.
- The control plane measures docker containers on core hosts every 15 s into
  InfluxDB (`vm_metrics`, bucket retention 24 h, set once at Influx init), and
  `project_hosts` once a minute (latest value only). Pool VMs and dedicated VMs
  are never measured: a dedicated backend's `vms` row is its forwarder container
  on the core host.
- A pool machine's `_00_machine` row is pruned 24 h after it is gone, and its
  control plane row keeps no numbers.

Goal: every pool and dedicated machine reports CPU, CPU steal, load, memory,
network and disk. Sp00ky shows the latest values live. Sp00ky Cloud keeps the
history for 7 days, readable after the machine is gone.

## Non-negotiable: metrics never hurt liveness

Metrics ride on calls that keep machines alive (the pool agent's poll renews job
leases; the machine-agent's status report keeps a dedicated VM from being
healed). Therefore:

- A malformed, oversized or unexpected sample may cost that sample, never the
  call it rides on. Receivers decode samples one by one and skip bad ones.
- The scheduler does not parse samples at all (opaque JSON values); only the
  control plane validates them. New sample fields need no scheduler release.
- Nothing slow (Influx) runs before the liveness write; its failure never
  changes the reply.

## Machine identity

`pool_machines` has `machine_key` (bare, `^[a-z0-9]{1,40}$`) and `machine_id`
(the scheduler's full record id, e.g. `_00_machine:kerdi3nq0cuj3b8bp7jc`). For
dedicated machines both are the same key.

- Everywhere in this feature (Influx tag, API responses, the `machine` query
  param, the `/stats` join) the id is the **`machine_key`**, returned as
  `machine_id` in JSON for continuity.
- Inputs accept either spelling and normalise with `machineKey()`
  (`internal/machines/service.go`): the scheduler forwards `req.machine` as it
  comes (`_00_machine:<key>`).
- The dashboard joins `/stats` `pool_machines[]` rows to the agent's live view
  on this key.

## The sample

Wire form (agent and machine-agent to their receiver):

```json
{
  "at_ms": 1797299405123,
  "interval_ms": 5000,
  "vcpus": 4,
  "cpu_pct": 87.3,
  "steal_pct": 6.1,
  "iowait_pct": 0.4,
  "load1": 3.92,
  "mem_total_bytes": 8104976384,
  "mem_used_bytes": 4904935424,
  "net_rx_bps": 123456,
  "net_tx_bps": 654321,
  "disk_total_bytes": 80307429376,
  "disk_used_bytes": 4687237120
}
```

Types: Rust `pool-protocol::MachineSample` (used by the agent to build it; the
scheduler never deserialises it), Go `pkg/machinemetrics.Sample`.

| Field | Type | Source (Linux) | Meaning |
|---|---|---|---|
| `at_ms` | i64, unix ms, wall clock | `SystemTime::now()` / `time.Now()` | end of the interval |
| `interval_ms` | u64, MONOTONIC clock | `Instant` / `time.Since` on monotonic | length of the interval the rates cover |
| `vcpus` | u32 | number of `cpuN` lines in `/proc/stat` | logical CPUs |
| `cpu_pct` | f64, 0..100 | `/proc/stat` first line, delta | busy share of the WHOLE machine: all fields except `idle` and `iowait` (so `steal` counts as busy). 100 = every core busy. NOT the docker convention of 100 per core |
| `steal_pct` | f64, 0..100 | `steal` delta / total delta | time the hypervisor gave to other tenants |
| `iowait_pct` | f64, 0..100 | `iowait` delta / total delta | |
| `load1` | f64 | `/proc/loadavg` first field | |
| `mem_total_bytes` | u64 | `/proc/meminfo` `MemTotal` | |
| `mem_used_bytes` | u64 | `MemTotal - MemAvailable` | |
| `net_rx_bps`, `net_tx_bps` | u64, BYTES per second | `/proc/net/dev` | see Network below; same unit as `vm_metrics` |
| `disk_total_bytes`, `disk_used_bytes` | u64, optional (omitted when unknown) | `statvfs("/")` | |

CPU `total` = sum of the `/proc/stat` cpu fields `user nice system idle iowait
irq softirq steal` (NOT `guest`, `guest_nice`, already inside `user`/`nice`).

Network: per interface deltas, then summed.

- Interfaces counted: those with a `/sys/class/net/<if>/device` entry (physical
  or virtio NICs). If none qualifies (inside the pool container, whose `eth0` is
  a veth), every interface except `lo`. This stops `docker0`, `br-*` and `veth*`
  from counting the same bytes two or three times on a host.
- Deltas are per interface: an interface that appears has no delta yet, one that
  disappears is dropped, one whose counter went backwards contributes 0. None of
  this skips the sample.

Sampler rules (both implementations):

- Its own task/goroutine, a 5 s ticker with Delay/Skip semantics (never burst to
  catch up). Never blocked by the poll loop, job handling, `report`,
  `start_until_healthy` or `Reconcile`.
- Two readings are needed for rates, so the first sample comes one interval
  after start.
- Skip a sample when the CPU total delta is 0, when `interval_ms < 1000`, or
  when the CPU TOTAL went backwards (a reset). A single field going backwards
  (the aggregate `iowait`, and on some kernels `idle`, step back under NO_HZ)
  counts as 0 for that interval and keeps the sample. Both implementations
  share one fixture for this.
- Clamp every percentage to 0..100 and every rate to >= 0; never emit NaN or
  infinity.
- Off Linux (developer machines) the sampler produces nothing.
- The live view (`stats.host`, `Status.Host`) is the newest sample ever taken,
  kept apart from the delivery buffer, so it does not vanish when a delivered
  request empties the buffer.

Where the numbers come from on each machine kind:

- **Pool machine (Hetzner and the local docker provider):** `spky-agent` is the
  backend container's entrypoint, on docker's default bridge without host PID or
  network namespaces. `/proc/stat`, `/proc/loadavg` and `/proc/meminfo` are not
  namespaced, so CPU, load and memory are the WHOLE machine (the docker provider
  on a laptop reports the laptop). `/proc/net/dev` IS namespaced: network is the
  backend container's own traffic, which on a pool VM is all the job's traffic.
  `statvfs("/")` is the container root (overlay on the VM disk).
- **Dedicated machine:** `cmd/machine-agent` is a systemd service on the VM
  itself, so every number is the host's.

## Buffering (both agents)

- Undelivered samples wait in a ring of at most 120 (10 minutes); beyond that
  the oldest is dropped.
- A request carries every buffered sample, oldest first (at most 120).
- When a 2xx reply arrives, remove only samples with `at_ms` <= the newest
  `at_ms` that request carried (samples taken while a poll was held stay). A
  failed or dropped request removes nothing. A sample may therefore arrive
  twice; storage is idempotent (see Storage).

## Pool machines: agent -> scheduler -> control plane

### Agent (`spooky/apps/agent`)

- Sampler as above, started before `hello`.
- Every `PollRequest` carries `samples` (the buffer) and
  `stats = {"agent": <version>, "running": <n>, "host": <newest sample>}`
  (`host` omitted until a sample exists). `stats` is what the scheduler stores
  on `_00_machine.agent` (unchanged code path): the live view.
- No new crate dependency: `/proc` and `/sys` through `std::fs`, `statvfs`
  through the existing `libc`, timestamps from `SystemTime` (unix ms). The agent
  image builds only `apps/agent` and `packages/pool-protocol` (musl, scratch):
  the sampler lives in the agent crate, the type in `pool-protocol`.

### Protocol (`spooky/packages/pool-protocol`)

```rust
pub struct PollRequest {
    pub machine: String,
    #[serde(default)] pub running: Vec<JobRef>,
    #[serde(default)] pub stats: Option<Value>,
    /// Machine samples (MachineSample JSON), opaque to the scheduler: it only
    /// forwards them. Never deserialised into MachineSample here, so a bad or
    /// newer sample cannot fail the poll.
    /// Anything but an array reads as no samples (lenient deserializer).
    #[serde(default, skip_serializing_if = "Vec::is_empty", deserialize_with = "lenient_samples")]
    pub samples: Vec<serde_json::Value>,   // NEW
}

/// What the agent builds and serialises into `samples` (and `stats.host`).
pub struct MachineSample { /* fields above; disk_* Option<u64>, skipped when None */ }
```

Agent and scheduler are released under one tag; `#[serde(default)]` keeps an
older peer on either side working.

### Scheduler (`spooky/apps/scheduler`)

- `poll` handler (`pool_engine.rs`), after `authorize()`: take at most the LAST
  120 entries of `req.samples` (drop the rest), and when the project is linked
  (`CloudLink` present) hand `(machine, samples)` to the
  `MachineMetricsForwarder`. Not linked (self-hosted, docker provider): drop
  them; the live view on `_00_machine.agent.host` still works. Never let this
  path fail or delay the poll.
- `MachineMetricsForwarder`:
  - Queue per machine, at most 720 samples per machine (one hour at 5 s),
    oldest dropped first, and at most 200 machines; drops are counted and logged
    at most once a minute.
  - Every 15 s (or sooner at 2 000 queued) it flushes in requests of at most
    64 machines, 600 samples per machine and 2 000 samples per request, as many
    requests as needed, to `POST /machine-metrics` via `CloudLink`
    (`{SPKY_CLOUD_API_URL}/v1/internal/projects/{SPKY_CLOUD_PROJECT}/machine-metrics`,
    project secret).
  - 2xx: the request's samples are done. 5xx, transport error, 408, 429:
    requeue (still bounded) and retry next tick. Note `CloudLink` rewrites an
    upstream 401/403 to 502 `cloud_auth`: treat 502 with `code: cloud_auth` as
    "pause 10 minutes" like below, not as retry-every-tick.
  - 404, 405, 501 (route not there: older control plane, or one without
    Influx): switch off for 10 minutes, dropping samples at the door, one log
    line per switch-off.
  - Other 4xx: drop that request, one log line (rate limited).
  - Runs wherever the pool listener runs (the scheduler singleton). A handover
    loses at most the queue (flushing on handover prepare is a later nicety).
- Duplicates: the forwarder remembers per machine the newest `at_ms` it was
  offered and queues only newer samples (an agent whose polls fail re-sends
  its whole buffer every second). Samples are handed over right after
  `authorize()`, before the engine step.
- Live view: `on_poll` stores `stats` as is on `_00_machine.agent` in the
  same write that renews `last_seen`; if that write fails, it falls back to
  the plain touch, so stats never cost the heartbeat. Otherwise unchanged:
  `_00_machine.agent` (the row is already rewritten on every poll for
  `last_seen`; `host` adds about 350 bytes).

### Control plane ingest (this repo)

`POST /v1/internal/projects/{projectID}/machine-metrics`, behind
`auth.ProjectSecretMiddleware`, mounted whenever InfluxDB is configured (NOT
only when `HETZNER_CLOUD_TOKEN` is set). Added to the internal route allow-list
test, and `machine_metrics` added to the `/health` `apiFeatures` list.

```json
{ "machines": [ { "machine_id": "_00_machine:kerdi3nq0cuj3b8bp7jc", "samples": [ {...}, ... ] } ] }
```

- Body at most 2 MiB (413 beyond). Decode the envelope with
  `Samples []json.RawMessage`; decode each sample alone and skip bad ones.
- More than 64 machines or 600 samples per machine: keep the first 64 machines
  and the newest 600 samples each, count the rest as skipped. Never reject for
  counts.
- Project: resolved like `/stats` does (id or slug, active, tenant). Every tag
  comes from the database row, never from the request.
- `machine_id`: normalised with `machineKey()`, looked up as
  `(project_id, machine_key)` with `kind = 'pool'` and status not `failed`; if
  `destroyed`, then destroyed less than 1 h ago. Otherwise skipped.
- A sample with `at_ms` older than 6 h or more than 2 min in the future is
  skipped. Numbers are clamped as in Sampler rules.
- Point time = `at_ms` truncated to whole seconds.
- Influx refusing the points for good (400, 422: outside the retention, a
  field type conflict) counts them as skipped and still answers 200, so the
  forwarder never retries them forever.
- Answer `200 {"accepted": n, "skipped": m}`; log a line when `skipped > 0`
  (rate limited per project) so a skewed clock or id mismatch is visible.
  Influx unavailable or bucket not ready = 503 (the scheduler retries).

## Dedicated machines: machine-agent -> control plane

- `cmd/machine-agent` runs the sampler in its own goroutine (Reconcile can
  block for minutes during a deploy) and buffers as above.
- `machineagent.Status` gains `Samples SampleList json:"samples,omitempty"`
  (a `[]json.RawMessage` that reads anything but an array as empty)
  and `Host json.RawMessage json:"host,omitempty"` (newest sample).
- `report()` returns whether `PostStatus` succeeded (2xx), so the buffer is
  trimmed only then.
- `POST /__/machines/{key}/status`:
  1. Body limit raised from 256 KiB to 1 MiB; at most the newest 120 samples are
     used.
  2. `RecordAgentStatus` FIRST, with `samples` stripped (`agent_status` keeps
     `host`).
  3. Then the Influx write (kind `dedicated`) under a timeout of at most 3 s,
     skipped at once while the store is not ready. Its failure is logged (at
     most once a minute per machine) and never changes the 204. Samples are
     lost while Influx is down; that is accepted.
- A machine-agent older than this change sends neither field. The binary is
  fetched once by user-data and run from disk; there is no self-update path, so
  a running dedicated VM reports metrics only after it is replaced (shape
  change, heal, or a manual replace). Self-update is out of scope.

## Storage: InfluxDB

- A bucket of its own: `MACHINE_METRICS_BUCKET` (default `machine_metrics`),
  retention `MACHINE_METRICS_RETENTION` (default `168h`). The existing
  `vm_metrics` bucket and its 24 h are untouched.
- Ensuring it: the buckets API (org id looked up from `INFLUXDB_ORG` by name),
  create if missing, update the retention rule if it differs. Done in the
  background at API start, retried with backoff until it succeeds, and again
  when a write reports the bucket missing. Until then ingest answers 503 and
  reads 503. A refused retention update (Influx rejects a retention under the
  shard group duration) is logged and the existing bucket is used. The token in use is the admin token, which may do this.
- The API has no Influx writer today, and `monitoring.Writer`/`Reader` are bound
  to one bucket and the `vm_metrics` measurement: add a writer/reader pair for
  the new bucket (or parametrise them) rather than reusing the old ones.
- Measurement `machine_metrics`. Tags, all from the `pool_machines` row:
  `project_id` (`projects.id` UUID, never the slug), `kind` (`pool` |
  `dedicated`), `pool` (pool name; for a dedicated machine its machine NAME, as
  stored in `pool_machines.pool`), `machine_id` (the `machine_key`),
  `server_type`, `location`. Fields: every numeric sample field (ints as int64,
  floats as float64); `at_ms` is the point time.
- Idempotency: same tags + same timestamp overwrite, so a sample delivered twice
  is stored once. Truncating to whole seconds also caps writes at one point per
  second per machine.
- Cardinality: bounded by machines that existed in the last 7 days.

## Reading

### Control plane

`GET /v1/internal/projects/{projectID}/machine-metrics` (project secret) and
`GET /v1/projects/{projectID}/machine-metrics` (account auth, tenant scoped),
one handler.

| Param | Default | Meaning |
|---|---|---|
| `machine` | none | machine key (either spelling), repeatable or comma separated |
| `pool` | none | pool name (dedicated: machine name) |
| `kind` | all | `pool` or `dedicated` |
| `since` | `1h` | RFC 3339 time or a Go duration back from now (`90m`, `48h`) |
| `until` | now | RFC 3339 time |
| `step` | auto | Go duration, at least 5 s. Auto: raw points when the range is at most 2 h, else range/600 rounded up to a multiple of 10 s |

- Range may not exceed the retention (400). A step that would give more than
  2 000 points per machine is 400.
- Machine list: `pool_machines` rows of the project (resolved like `/stats`,
  bind params only) with `status <> 'failed'` whose life overlaps the range
  (`created_at <= until AND (destroyed_at IS NULL OR destroyed_at >= since)`),
  filtered by `machine`/`pool`/`kind`, newest first, at most 200
  (`truncated: true` when cut).
- Points are returned only when `machine` or `pool` is given; without either the
  answer is the machine list alone (`points` omitted). Flux gets the project
  UUID and the machine keys read from the rows, never request text, and filters
  on `project_id` in every query.

```json
{
  "retention": "168h",
  "since": "...", "until": "...", "step": "30s", "truncated": false,
  "machines": [
    {
      "machine_id": "kerdi3nq0cuj3b8bp7jc", "kind": "pool", "pool": "render",
      "status": "destroyed", "server_type": "cx33", "location": "fsn1",
      "created_at": "...", "destroyed_at": "...",
      "points": [
        { "at": "...", "cpu_pct": 91.2, "cpu_pct_max": 99.8,
          "steal_pct": 7.0, "steal_pct_max": 19.5, "iowait_pct": 0.1,
          "load1": 4.1, "vcpus": 4,
          "mem_used_bytes": 0, "mem_total_bytes": 0,
          "net_rx_bps": 0, "net_tx_bps": 0,
          "disk_used_bytes": 0, "disk_total_bytes": 0 }
      ]
    }
  ]
}
```

Aggregation with a step (`aggregateWindow(every: step, createEmpty: false)`):
`at` is the window END (RFC 3339). Means for `cpu_pct`, `steal_pct`,
`iowait_pct`, `load1`, `mem_used_bytes`, `net_rx_bps`, `net_tx_bps`,
`disk_used_bytes` (integer fields rounded back to integers); max for
`cpu_pct_max` and `steal_pct_max`; last for `vcpus`, `mem_total_bytes`,
`disk_total_bytes`. Raw points carry `*_max` equal to the value and the answer
says `"step": "raw"`. Influx unavailable = 503.

`/stats` (both routes):

- `pool_machines[].machine_id` is the bare `machine_key` (it used to be the
  scheduler's full `_00_machine:<key>`; its only consumer shows it as a name).
- `sample` everywhere in `/stats` is the wire sample shape (`at_ms`).
- The machine series and samples reads share one 3 s timeout and run in
  parallel; on timeout the machines get empty series and no sample, the rest
  of `/stats` is unaffected. The series range ends on a 15 s boundary so the
  newest point is a whole window.
- Every `pool_machines[]` entry gains `sample` (newest point if younger than
  `statsStale`, else null) and `cpu_series` / `mem_series` over `statsWindow`
  downsampled to 15 s (same length as services). Units: machine `cpu_series` is
  0..100 of the WHOLE machine (services use 100 per core); `mem_series` is
  `mem_used_bytes`.
- Every dedicated `machines[]` entry gains `sample` from
  `agent_status.host` (no Influx needed) when younger than `statsStale`, and the
  same series from Influx.

### Scheduler admin and MCP (`spooky`)

- `GET /admin/api/cloud/machine-metrics?<same query>`: passes the query through
  `CloudLink` to the control plane route above (409 `not_linked` when not
  linked); read scope allowed.
- MCP tool `machine_metrics` (read only, scheduler only), params `machine`,
  `pool`, `kind`, `since`, `until`, `step`; `machine` or `pool` required for
  points (say so in the description). Description: CPU, CPU steal, load, memory,
  network and disk of pool and dedicated machines over time, kept 7 days by
  Sp00ky Cloud, also for machines that are already gone.
- `pool_machines` (existing tool) already returns `agent`, which now holds
  `host`: the live view, also for unlinked projects.
- Dashboard `routes/Resources.tsx`: the machines table shows CPU (with steal),
  memory and network from `cloud/stats` `sample` and a CPU sparkline from
  `cpu_series` (labelled as % of the machine), the way hosts show theirs. Types
  in `api/types.ts` (`CloudPoolMachine`, `CloudDedicatedMachine`). Freshness is
  about 30 s (poll hold + flush), inside `statsStale`.

## Rollout order

1. Control plane: migration-free. Deploy; the bucket is ensured; ingest and read
   routes answer; `/health` lists `machine_metrics`. Old schedulers send
   nothing.
2. Sp00ky release (agent + scheduler under one tag). A project gets it when its
   scheduler is upgraded; its next pool machine runs the new agent. A new
   scheduler against an old control plane gets 404 and pauses forwarding.
3. Dedicated machines report once they run the new machine-agent (next VM
   replacement).

## Tests that must exist

- `pool-protocol`: serde round trip with and without `samples`; an old
  `PollRequest` JSON (no `samples`) parses; a `PollRequest` whose `samples`
  contain garbage values (null, strings, objects with wrong types) still parses.
- Agent: `/proc` and `/sys` parsers on fixture text (cpu incl. steal; meminfo;
  loadavg; net/dev with `lo` excluded, physical filter, interface appearing,
  vanishing and resetting); zero-delta and short-interval skips; ring bound;
  trimming only up to the newest sent `at_ms`; a poll carries `samples` and
  `stats.host`; buffer kept on a failed poll (extend `apps/agent/tests/agent.rs`,
  which records polls).
- Scheduler: the poll handler accepts garbage samples; forwarder per-machine
  bound, request splitting at 64/600/2 000, retry on 5xx, pause on 404 and on
  502 `cloud_auth`, drop on 400, against a fake control plane (pattern:
  `pool_cloud.rs` tests); MCP table test passes with the new tool.
- Control plane: `pkg/machinemetrics` sampler parsers (same fixtures as Rust);
  ingest: bad sample skipped while good ones land, unknown machine, other
  project's machine, `failed` machine, destroyed over 1 h ago, both id
  spellings, truncation at 64/600, out-of-range time, clamping, tags from the
  row, with a fake writer; status handler: `RecordAgentStatus` happens even when
  the Influx writer errors or hangs, stored `agent_status` has no `samples`, 1
  MiB limit; read: step/range parsing and limits, `failed` rows excluded, no
  points without `machine`/`pool`, project isolation (another project's machine
  key gives nothing); internal routes allow-list; `/health` features.
