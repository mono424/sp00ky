# 24. Machine metrics (pool and dedicated machines)

Status: contract, 2026-12-15. Shared by the `spooky` repo (agent, pool
protocol, scheduler, dashboard) and this repo (control plane). Both copies of
this file (`spooky/docs/machine-metrics.md` and this one) must stay identical.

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
network and disk. Sp00ky shows the latest values in real time. Sp00ky Cloud
keeps the history for 7 days, readable after the machine is gone.

## The sample

One JSON object, the same in Rust (`pool-protocol::MachineSample`) and Go
(`pkg/machinemetrics.Sample`). It describes the interval that ENDS at `at`.

```json
{
  "at": "2026-12-15T01:30:05.123Z",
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

| Field | Type | Source (Linux) | Meaning |
|---|---|---|---|
| `at` | RFC 3339 UTC string, ms precision | clock | end of the interval |
| `interval_ms` | u64 | clock | length of the interval the rates cover |
| `vcpus` | u32 | number of `cpuN` lines in `/proc/stat` | logical CPUs |
| `cpu_pct` | f64, 0..100 | `/proc/stat` first line, delta | busy share of the WHOLE machine: every field except `idle` and `iowait` (so `steal` counts as busy, same rule as `project_hosts`). 100 = all cores busy. NOT the docker convention of 100 per core |
| `steal_pct` | f64, 0..100 | `/proc/stat` `steal` delta / total delta | time the hypervisor gave to other tenants. High on shared vCPU under contention |
| `iowait_pct` | f64, 0..100 | `/proc/stat` `iowait` delta / total delta | |
| `load1` | f64 | `/proc/loadavg` first field | |
| `mem_total_bytes` | u64 | `/proc/meminfo` `MemTotal` | |
| `mem_used_bytes` | u64 | `MemTotal - MemAvailable` | |
| `net_rx_bps`, `net_tx_bps` | u64, BYTES per second | `/proc/net/dev`, delta summed over every interface except `lo` | same unit as `vm_metrics` |
| `disk_total_bytes`, `disk_used_bytes` | u64, optional (omit when unknown) | `statvfs("/")` | |

`total` in the percentages is the sum of all `/proc/stat` cpu fields except
`guest` and `guest_nice` (they are already inside `user` and `nice`).

Rules:

- A sampler needs two readings for rates, so the first sample comes one interval
  after start. Counter going backwards (reset) = skip that interval.
- Every rate and percentage is clamped to its range; NaN and negative values are
  never sent.
- Off Linux (developer machines) the sampler returns nothing; nothing else
  changes.

### Where the numbers come from on each machine kind

- **Pool machine (Hetzner and the local docker provider):** `spky-agent` is the
  backend container's entrypoint, on docker's default bridge without host PID or
  network namespaces. `/proc/stat`, `/proc/loadavg` and `/proc/meminfo` are not
  namespaced, so CPU, load and memory are the WHOLE machine (the docker
  provider on a laptop therefore reports the laptop). `/proc/net/dev` IS
  namespaced: network is the backend container's own traffic, which on a pool
  VM is all the job's traffic. `statvfs("/")` is the container's root (overlay
  on the VM disk).
- **Dedicated machine:** `cmd/machine-agent` runs as a systemd service on the
  VM itself, so every number is the host's.

## Pool machines: agent -> scheduler -> control plane

### Agent (`spooky/apps/agent`)

- A sampler task takes a sample every 5 s (`SAMPLE_EVERY = 5s`) from the moment
  the agent starts (before `hello`).
- Samples not yet delivered wait in a ring buffer of at most 120 samples
  (10 minutes); beyond that the oldest are dropped.
- Every `PollRequest` carries:
  - `samples`: every buffered sample, oldest first. The buffer is emptied only
    when a 2xx poll reply ARRIVES (a poll dropped in flight, or failed, keeps
    them for the next poll). A sample may therefore be delivered twice; that is
    allowed (see Idempotency).
  - `stats`: `{"agent": <version>, "running": <n>, "host": <newest sample>}`
    (`host` omitted until the first sample exists). This is what the scheduler
    stores on `_00_machine.agent`: the real-time view.
- No new dependency: `/proc` is read with `std::fs`, `statvfs` through the
  existing `libc` dependency. The agent image builds only `apps/agent` and
  `packages/pool-protocol` (musl, scratch), so the sampler lives in the agent
  crate and the type in `pool-protocol`.

### Protocol (`spooky/packages/pool-protocol`)

```rust
pub struct PollRequest {
    pub machine: String,
    #[serde(default)] pub running: Vec<JobRef>,
    #[serde(default)] pub stats: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub samples: Vec<MachineSample>,   // NEW
}
```

`MachineSample` derives `Serialize, Deserialize, Clone, Debug, PartialEq` with
the field names above; `disk_*` are `Option<u64>` with
`skip_serializing_if = "Option::is_none"`. Agent and scheduler are released
under one tag (the scheduler names the agent image by its own version), and both
sides use `#[serde(default)]`, so either side tolerates the other being older.

### Scheduler (`spooky/apps/scheduler`)

- `poll` handler (`pool_engine.rs`), after `authorize()`: when `req.samples` is
  not empty AND the project is linked to Sp00ky Cloud (`CloudLink` present),
  hand `(req.machine, req.samples)` to a `MachineMetricsForwarder`. Not linked
  (self-hosted, docker provider): samples are dropped; the real-time view on
  `_00_machine.agent.host` still works.
- `MachineMetricsForwarder`: in-memory queue, bounded at 20 000 samples overall
  (oldest dropped first, counted in a log line at most once a minute). Flushes
  every 15 s, or sooner when 2 000 samples are queued, with
  `POST /machine-metrics` through `CloudLink` (so
  `{SPKY_CLOUD_API_URL}/v1/internal/projects/{SPKY_CLOUD_PROJECT}/machine-metrics`
  with the project secret). A failed flush keeps the batch for the next attempt
  (still bounded). A 4xx other than 408/429 drops the batch (it will never be
  accepted) with one log line. It runs wherever the pool listener runs (the
  scheduler singleton); a handover loses at most one queue.
- Real-time view: unchanged code path. `on_poll` already stores `stats` as is on
  `_00_machine.agent`, so `agent.host` is the newest sample.

### Control plane ingest (this repo)

`POST /v1/internal/projects/{projectID}/machine-metrics`, behind
`auth.ProjectSecretMiddleware` like `/stats`. Mounted whenever InfluxDB is
configured (NOT only when `HETZNER_CLOUD_TOKEN` is set). Added to the internal
route allow-list test.

Request:

```json
{ "machines": [ { "machine_id": "kerdi3nq0cuj3b8bp7jc", "samples": [ <MachineSample>, ... ] } ] }
```

- Body at most 2 MiB; at most 64 machines; at most 600 samples per machine.
  Larger = 413/400.
- `machine_id` is the id the scheduler gave in `POST /pools/{pool}/machines`
  (the `_00_machine` record key). It must be a `pool_machines` row of this
  project with `kind = 'pool'`, in any status, and if `destroyed` then
  destroyed less than 1 h ago. Anything else is skipped (counted, not an error).
- A sample with `at` older than 6 h or more than 2 min in the future is skipped.
  Out-of-range numbers are clamped as in Rules.
- Answer `200 {"accepted": <samples written>, "skipped": <samples skipped>}`.
  Influx unavailable = 503 (the scheduler retries).

## Dedicated machines: machine-agent -> control plane

- `cmd/machine-agent` samples every 5 s with `pkg/machinemetrics` (same rules)
  and buffers like the pool agent (ring of 120).
- `machineagent.Status` gains `Samples []machinemetrics.Sample
  json:"samples,omitempty"` (the undelivered buffer, emptied on a 2xx status
  reply) and `Host *machinemetrics.Sample json:"host,omitempty"` (the newest).
- `POST /__/machines/{key}/status` writes `Samples` to Influx (kind
  `dedicated`) and stores the status JSON as today, with `samples` stripped
  before `RecordAgentStatus` so `agent_status` keeps only `host`.
- A machine-agent older than this change simply sends neither field. Document
  how a running dedicated VM picks up the new agent (VM replacement, or
  whatever the existing update path is).

## Storage: InfluxDB

- A bucket of its own: `MACHINE_METRICS_BUCKET` (default `machine_metrics`),
  retention `MACHINE_METRICS_RETENTION` (default `168h`). The API ensures it at
  startup with the buckets API (create if missing, update the retention rule if
  it differs), with the token it already has. The existing `vm_metrics` bucket
  and its 24 h are not touched.
- Measurement `machine_metrics`. Tags: `project_id`, `kind` (`pool` |
  `dedicated`), `pool` (pool name; for a dedicated machine its backend name),
  `machine_id`, `server_type`, `location`. Fields: every numeric sample field
  except `at` (which is the point time), ints as int64, floats as float64.
- Idempotency: same tags + same timestamp overwrite, so a sample delivered twice
  is stored once.

## Reading

### Control plane

`GET /v1/internal/projects/{projectID}/machine-metrics` (project secret) and
`GET /v1/projects/{projectID}/machine-metrics` (account auth, tenant scoped),
one handler.

Query:

| Param | Default | Meaning |
|---|---|---|
| `machine` | all | machine id; repeatable or comma separated |
| `pool` | all | pool name (dedicated: backend name) |
| `kind` | all | `pool` or `dedicated` |
| `since` | `1h` | RFC 3339 time or a Go duration back from now (`90m`, `48h`) |
| `until` | now | RFC 3339 time |
| `step` | auto | Go duration. Auto: raw points when the range is at most 2 h, otherwise range/600 rounded up to a multiple of 10 s |

Range may not exceed the retention (400). The machine list is every
`pool_machines` row of the project whose life overlaps the range
(`created_at <= until AND (destroyed_at IS NULL OR destroyed_at >= since)`),
filtered by the params, at most 200, newest first. Answer:

```json
{
  "retention": "168h",
  "since": "...", "until": "...", "step": "30s",
  "machines": [
    {
      "machine_id": "kerdi3nq0cuj3b8bp7jc", "kind": "pool", "pool": "render",
      "status": "destroyed", "server_type": "cx33", "location": "fsn1",
      "created_at": "...", "destroyed_at": "...",
      "points": [
        { "at": "...", "cpu_pct": 91.2, "cpu_pct_max": 99.8, "steal_pct": 7.0,
          "iowait_pct": 0.1, "load1": 4.1, "vcpus": 4,
          "mem_used_bytes": 0, "mem_total_bytes": 0,
          "net_rx_bps": 0, "net_tx_bps": 0,
          "disk_used_bytes": 0, "disk_total_bytes": 0 }
      ]
    }
  ]
}
```

With a step, every field is the mean over the window except `cpu_pct_max` (max
of `cpu_pct`); raw points carry `cpu_pct_max = cpu_pct`. Influx unavailable =
503.

`/stats` (both routes): every `pool_machines[]` and `machines[]` (dedicated)
entry gains `sample` (newest point if younger than `statsStale`, else null) and
`cpu_series` / `mem_series` over `statsWindow`, the same shape the `services[]`
entries have, read from the new measurement.

### Scheduler admin and MCP (`spooky`)

- `GET /admin/api/cloud/machine-metrics?<same query>`: passes the query through
  `CloudLink` to the control plane route above (409 `not_linked` when not
  linked), read scope allowed.
- MCP tool `machine_metrics` (read only, scheduler only), params `machine`,
  `pool`, `kind`, `since`, `until`, `step`. Description: CPU, CPU steal, load,
  memory and network of pool and dedicated machines over time, kept 7 days by
  Sp00ky Cloud, also for machines that are already gone.
- `pool_machines` (existing tool) already returns `agent`, which now holds
  `host`: the live view.
- Dashboard `routes/Resources.tsx`: the machines table shows CPU (with steal),
  memory and network from `cloud/stats` (`sample`), and a CPU sparkline from
  `cpu_series`, the way hosts and services already show theirs. Types in
  `api/types.ts` (`CloudPoolMachine`, `CloudDedicatedMachine`).

## Rollout order

1. Control plane: migration-free. Deploy; the bucket is created; ingest and
   read routes answer. Old schedulers send nothing, nothing breaks.
2. Sp00ky release (agent + scheduler under one tag). A project gets it when its
   scheduler is upgraded; its next pool machine runs the new agent.
3. Dedicated machines start reporting when they run the new machine-agent.

## Tests that must exist

- `pool-protocol`: serde round trip with and without `samples`; an old
  `PollRequest` JSON (no `samples`) still parses.
- Agent: `/proc` parsers on fixture text (cpu incl. steal, meminfo, loadavg,
  net/dev with `lo` excluded, counter reset); ring buffer bound; a poll carries
  `samples` and `stats.host`; the buffer is kept on a failed poll and emptied
  after a 2xx (extend `apps/agent/tests/agent.rs`, which already records polls).
- Scheduler: forwarder batching, bound, retry on 5xx, drop on 400, against a fake
  control plane (pattern: `pool_cloud.rs` tests); MCP table test passes with the
  new tool.
- Control plane: `pkg/machinemetrics` parsers (same fixtures); ingest validation
  (unknown machine, other project's machine, old destroyed machine, too many
  samples, out-of-range time, clamping) with a fake writer; step and range
  parsing; internal routes allow-list; machine-agent status carries `samples`
  and `host` and the stored `agent_status` has no `samples`.
