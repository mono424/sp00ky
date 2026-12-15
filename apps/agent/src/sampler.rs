//! Machine samples: CPU (with steal), load, memory, network and disk of the
//! machine the agent runs on, every 5 seconds (see `docs/machine-metrics.md`).
//!
//! Every parser here is a pure function over the text of a `/proc` or `/sys`
//! file, so the logic is tested on any OS. Only [`read_linux`] touches the
//! files, and the sampler task exists only on Linux: on a developer machine it
//! produces nothing.
//!
//! The sampler is its own task, so nothing the poll loop does (a held poll, a
//! job report, a backend restart) can delay it. What it measures waits in a
//! [`SampleBuffer`] until a poll has carried it to the scheduler.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pool_protocol::MachineSample;
use serde_json::Value;

/// How often the machine is measured.
pub const SAMPLE_EVERY: Duration = Duration::from_secs(5);
/// Most samples kept while undelivered (10 minutes at 5 s); beyond that the
/// oldest is dropped.
pub const BUFFER_MAX: usize = 120;
/// Shortest interval a sample may cover; anything shorter is noise.
const MIN_INTERVAL_MS: u64 = 1000;

// ---------------------------------------------------------------------------
// Parsers
// ---------------------------------------------------------------------------

/// The cpu line of `/proc/stat`, in jiffies.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CpuTimes {
    /// `user nice system idle iowait irq softirq steal`. `guest` and
    /// `guest_nice` are already inside `user` and `nice`, so they are left out.
    pub total: u64,
    pub idle: u64,
    pub iowait: u64,
    pub steal: u64,
}

/// The aggregate `cpu` line and the number of `cpuN` lines (logical CPUs).
pub fn parse_proc_stat(text: &str) -> Option<(CpuTimes, u32)> {
    let mut times = None;
    let mut vcpus = 0u32;
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let Some(name) = fields.next() else { continue };
        if name == "cpu" {
            let values: Vec<u64> = fields.take(8).map(|f| f.parse().unwrap_or(0)).collect();
            if values.len() < 4 {
                return None;
            }
            let at = |i: usize| values.get(i).copied().unwrap_or(0);
            times = Some(CpuTimes {
                total: values.iter().fold(0u64, |a, v| a.saturating_add(*v)),
                idle: at(3),
                iowait: at(4),
                steal: at(7),
            });
        } else if name.len() > 3
            && name.starts_with("cpu")
            && name[3..].bytes().all(|b| b.is_ascii_digit())
        {
            vcpus += 1;
        }
    }
    times.map(|t| (t, vcpus))
}

/// `(MemTotal, MemTotal - MemAvailable)` in bytes.
pub fn parse_meminfo(text: &str) -> Option<(u64, u64)> {
    let kib = |key: &str| {
        text.lines().find_map(|line| {
            let rest = line.strip_prefix(key)?.strip_prefix(':')?;
            rest.split_whitespace().next()?.parse::<u64>().ok()
        })
    };
    let total = kib("MemTotal")?.saturating_mul(1024);
    // Kernels before 3.14 have no MemAvailable; free is the closest honest guess.
    let available = kib("MemAvailable")
        .or_else(|| kib("MemFree"))?
        .saturating_mul(1024);
    Some((total, total.saturating_sub(available)))
}

/// The 1 minute load average, the first field of `/proc/loadavg`.
pub fn parse_loadavg(text: &str) -> Option<f64> {
    let v: f64 = text.split_whitespace().next()?.parse().ok()?;
    v.is_finite().then_some(v.max(0.0))
}

/// Bytes received and sent per interface, from `/proc/net/dev`.
pub fn parse_net_dev(text: &str) -> BTreeMap<String, (u64, u64)> {
    let mut out = BTreeMap::new();
    // Two header lines, then `  name: rx_bytes rx_packets ... tx_bytes ...`.
    for line in text.lines().skip(2) {
        let Some((name, counters)) = line.split_once(':') else {
            continue;
        };
        let fields: Vec<u64> = counters
            .split_whitespace()
            .map(|f| f.parse().unwrap_or(0))
            .collect();
        if fields.len() < 9 {
            continue;
        }
        out.insert(name.trim().to_string(), (fields[0], fields[8]));
    }
    out
}

/// Which interfaces count. Those backed by a device (physical or virtio NICs);
/// when none is (inside a container, whose `eth0` is a veth), every interface
/// but `lo`. This keeps `docker0`, `br-*` and `veth*` from counting the same
/// bytes two or three times on a host.
pub fn counted_interfaces(
    all: BTreeMap<String, (u64, u64)>,
    has_device: impl Fn(&str) -> bool,
) -> BTreeMap<String, (u64, u64)> {
    let physical: BTreeMap<_, _> = all
        .iter()
        .filter(|(name, _)| has_device(name))
        .map(|(n, v)| (n.clone(), *v))
        .collect();
    if !physical.is_empty() {
        return physical;
    }
    all.into_iter().filter(|(name, _)| name != "lo").collect()
}

// ---------------------------------------------------------------------------
// Readings and samples
// ---------------------------------------------------------------------------

/// Everything read from the machine at one moment. Two make a sample.
#[derive(Debug, Clone)]
pub struct Reading {
    /// Wall clock, unix ms.
    pub at_ms: i64,
    /// Monotonic clock, for the interval length.
    pub mono: Instant,
    pub cpu: CpuTimes,
    pub vcpus: u32,
    pub load1: f64,
    pub mem_total: u64,
    pub mem_used: u64,
    /// Counted interfaces only (see [`counted_interfaces`]).
    pub net: BTreeMap<String, (u64, u64)>,
    /// `(total, used)` of the root filesystem, when known.
    pub disk: Option<(u64, u64)>,
}

fn pct(part: u64, whole: u64) -> f64 {
    let v = part as f64 / whole as f64 * 100.0;
    if v.is_finite() {
        v.clamp(0.0, 100.0)
    } else {
        0.0
    }
}

/// The sample covering `prev..cur`, or `None` when it would be meaningless:
/// the CPU counters did not move or went backwards, or the interval is under a
/// second.
pub fn sample_between(prev: &Reading, cur: &Reading) -> Option<MachineSample> {
    let interval_ms = cur.mono.checked_duration_since(prev.mono)?.as_millis() as u64;
    if interval_ms < MIN_INTERVAL_MS {
        return None;
    }
    let (a, b) = (prev.cpu, cur.cpu);
    // Only the total going backwards means a reset. The aggregate iowait (and,
    // on some kernels, idle) is documented to step backwards under NO_HZ, so a
    // field that did counts as 0 for the interval instead of costing the whole
    // sample: under IO load is exactly when the numbers matter. Same rule as
    // the control plane's `pkg/machinemetrics`.
    if b.total < a.total {
        return None;
    }
    let total = b.total - a.total;
    if total == 0 {
        return None;
    }
    let idle = b.idle.saturating_sub(a.idle);
    let iowait = b.iowait.saturating_sub(a.iowait);
    let steal = b.steal.saturating_sub(a.steal);
    let busy = total.saturating_sub(idle).saturating_sub(iowait);

    // Per interface: a new one has no delta yet, a vanished one is gone, and a
    // counter that went backwards (a reset) contributes nothing this time.
    let (mut rx, mut tx) = (0u64, 0u64);
    for (name, (crx, ctx)) in &cur.net {
        if let Some((prx, ptx)) = prev.net.get(name) {
            rx = rx.saturating_add(crx.checked_sub(*prx).unwrap_or(0));
            tx = tx.saturating_add(ctx.checked_sub(*ptx).unwrap_or(0));
        }
    }
    let per_sec =
        |bytes: u64| (bytes as u128 * 1000 / interval_ms as u128).min(u64::MAX as u128) as u64;

    Some(MachineSample {
        at_ms: cur.at_ms,
        interval_ms,
        vcpus: cur.vcpus,
        cpu_pct: pct(busy, total),
        steal_pct: pct(steal, total),
        iowait_pct: pct(iowait, total),
        load1: if cur.load1.is_finite() {
            cur.load1.max(0.0)
        } else {
            0.0
        },
        mem_total_bytes: cur.mem_total,
        mem_used_bytes: cur.mem_used,
        net_rx_bps: per_sec(rx),
        net_tx_bps: per_sec(tx),
        disk_total_bytes: cur.disk.map(|(t, _)| t),
        disk_used_bytes: cur.disk.map(|(_, u)| u),
    })
}

fn unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// `(total, used)` bytes of the filesystem holding `path`.
#[cfg(unix)]
fn statvfs(path: &str) -> Option<(u64, u64)> {
    let c_path = std::ffi::CString::new(path).ok()?;
    // SAFETY: a zeroed statvfs is a valid out-parameter; the path is a valid
    // NUL-terminated string that outlives the call.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let frsize = st.f_frsize as u64;
    let total = (st.f_blocks as u64).saturating_mul(frsize);
    let free = (st.f_bfree as u64).saturating_mul(frsize);
    (total > 0).then(|| (total, total.saturating_sub(free)))
}

/// One reading of this Linux machine. `None` when the essentials (cpu,
/// memory) cannot be read.
pub fn read_linux() -> Option<Reading> {
    let read = |p: &str| std::fs::read_to_string(p).ok();
    let (cpu, vcpus) = parse_proc_stat(&read("/proc/stat")?)?;
    let (mem_total, mem_used) = parse_meminfo(&read("/proc/meminfo")?)?;
    let load1 = read("/proc/loadavg")
        .and_then(|t| parse_loadavg(&t))
        .unwrap_or(0.0);
    let net = read("/proc/net/dev")
        .map(|t| {
            counted_interfaces(parse_net_dev(&t), |name| {
                std::path::Path::new("/sys/class/net")
                    .join(name)
                    .join("device")
                    .exists()
            })
        })
        .unwrap_or_default();
    #[cfg(unix)]
    let disk = statvfs("/");
    #[cfg(not(unix))]
    let disk = None;
    Some(Reading {
        at_ms: unix_ms(),
        mono: Instant::now(),
        cpu,
        vcpus,
        load1,
        mem_total,
        mem_used,
        net,
        disk,
    })
}

// ---------------------------------------------------------------------------
// Buffer
// ---------------------------------------------------------------------------

/// Samples waiting for a poll to carry them, oldest first, at most
/// [`BUFFER_MAX`]. Shared by the sampler task and the poll loop.
#[derive(Debug, Clone, Default)]
pub struct SampleBuffer {
    inner: Arc<Mutex<VecDeque<MachineSample>>>,
    /// The newest sample ever taken, kept apart from the queue: a 2xx empties
    /// the queue, but the live view (`stats.host`) must not vanish with it
    /// until the next sample arrives.
    latest: Arc<Mutex<Option<MachineSample>>>,
}

/// What one poll carries.
#[derive(Debug, Clone, Default)]
pub struct Outgoing {
    /// Every buffered sample, oldest first.
    pub samples: Vec<Value>,
    /// The newest sample: the live view, `stats.host`.
    pub newest: Option<Value>,
    /// The newest `at_ms` carried; a 2xx trims up to here.
    pub through_ms: Option<i64>,
}

impl SampleBuffer {
    pub fn push(&self, sample: MachineSample) {
        *self.latest.lock().unwrap_or_else(|e| e.into_inner()) = Some(sample.clone());
        let mut q = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        q.push_back(sample);
        while q.len() > BUFFER_MAX {
            q.pop_front();
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// What the next poll carries. Nothing is removed: only a 2xx does that,
    /// through [`SampleBuffer::delivered`].
    pub fn outgoing(&self) -> Outgoing {
        let q = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let samples: Vec<Value> = q
            .iter()
            .filter_map(|s| serde_json::to_value(s).ok())
            .collect();
        let newest = self
            .latest
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|s| serde_json::to_value(s).ok());
        Outgoing {
            newest,
            through_ms: q.iter().map(|s| s.at_ms).max(),
            samples,
        }
    }

    /// A poll carrying samples up to `through_ms` was answered 2xx. Samples
    /// taken while it was held open are newer and stay.
    pub fn delivered(&self, through_ms: Option<i64>) {
        let Some(through) = through_ms else { return };
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|s| s.at_ms > through);
    }
}

/// Measure this machine every [`SAMPLE_EVERY`] into `buffer`, in a task of its
/// own. `None` off Linux, where there is nothing to read.
pub fn spawn(buffer: SampleBuffer) -> Option<tokio::task::JoinHandle<()>> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    Some(tokio::spawn(async move {
        let mut ticker = tokio::time::interval(SAMPLE_EVERY);
        // Never burst to catch up after a stall: a burst would be samples
        // over sub-second intervals, which are skipped anyway.
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut prev: Option<Reading> = None;
        loop {
            ticker.tick().await;
            let cur = match tokio::task::spawn_blocking(read_linux).await {
                Ok(Some(cur)) => cur,
                _ => continue,
            };
            if let Some(sample) = prev.as_ref().and_then(|p| sample_between(p, &cur)) {
                buffer.push(sample);
            }
            prev = Some(cur);
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    const STAT_A: &str = "cpu  100 0 50 800 10 0 0 40 7 0\n\
cpu0 50 0 25 400 5 0 0 20 0 0\n\
cpu1 50 0 25 400 5 0 0 20 0 0\n\
intr 12345\n\
ctxt 99\n";
    // +100 user, +20 system, +60 idle, +4 iowait, +16 steal, guest +3 (ignored).
    const STAT_B: &str = "cpu  200 0 70 860 14 0 0 56 10 0\n\
cpu0 100 0 35 430 7 0 0 28 0 0\n\
cpu1 100 0 35 430 7 0 0 28 0 0\n";

    const MEMINFO: &str = "MemTotal:        8000000 kB\n\
MemFree:          500000 kB\n\
MemAvailable:    3000000 kB\n\
Buffers:          100000 kB\n";

    const NET_A: &str = "Inter-|   Receive                                                |  Transmit\n \
face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n    \
lo: 5000      10    0    0    0     0          0         0     5000      10    0    0    0     0       0          0\n  \
eth0: 1000000   100    0    0    0     0          0         0   2000000   200    0    0    0     0       0          0\n\
docker0: 700000   100    0    0    0     0          0         0   700000   200    0    0    0     0       0          0\n";
    const NET_B: &str = "Inter-|   Receive                                                |  Transmit\n \
face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n    \
lo: 9000      10    0    0    0     0          0         0     9000      10    0    0    0     0       0          0\n  \
eth0: 1500000   100    0    0    0     0          0         0   2250000   200    0    0    0     0       0          0\n\
docker0: 900000   100    0    0    0     0          0         0   900000   200    0    0    0     0       0          0\n";

    fn reading(stat: &str, net: &str, t0: Instant, after_ms: u64) -> Reading {
        let (cpu, vcpus) = parse_proc_stat(stat).unwrap();
        let (mem_total, mem_used) = parse_meminfo(MEMINFO).unwrap();
        Reading {
            at_ms: 1_797_299_400_000 + after_ms as i64,
            mono: t0 + Duration::from_millis(after_ms),
            cpu,
            vcpus,
            load1: 3.92,
            mem_total,
            mem_used,
            net: counted_interfaces(parse_net_dev(net), |n| n == "eth0"),
            disk: Some((100, 40)),
        }
    }

    #[test]
    fn proc_stat_counts_steal_as_busy_and_leaves_guest_out() {
        let (cpu, vcpus) = parse_proc_stat(STAT_A).unwrap();
        assert_eq!(vcpus, 2);
        assert_eq!(
            cpu.total,
            100 + 50 + 800 + 10 + 40,
            "guest (7) is inside user already"
        );
        assert_eq!((cpu.idle, cpu.iowait, cpu.steal), (800, 10, 40));

        let t0 = Instant::now();
        let s = sample_between(
            &reading(STAT_A, NET_A, t0, 0),
            &reading(STAT_B, NET_B, t0, 5000),
        )
        .unwrap();
        // total delta 200: busy = 100 user + 20 system + 16 steal = 136.
        assert!((s.cpu_pct - 68.0).abs() < 1e-9, "{}", s.cpu_pct);
        assert!((s.steal_pct - 8.0).abs() < 1e-9);
        assert!((s.iowait_pct - 2.0).abs() < 1e-9);
        assert_eq!(s.vcpus, 2);
        assert_eq!(s.interval_ms, 5000);
        assert_eq!(s.at_ms, 1_797_299_405_000);
    }

    #[test]
    fn meminfo_used_is_total_minus_available() {
        assert_eq!(
            parse_meminfo(MEMINFO),
            Some((8_000_000 * 1024, 5_000_000 * 1024))
        );
        let old_kernel = "MemTotal: 1000 kB\nMemFree: 250 kB\n";
        assert_eq!(parse_meminfo(old_kernel), Some((1_024_000, 768_000)));
        assert_eq!(parse_meminfo("Garbage: 1 kB\n"), None);
    }

    #[test]
    fn loadavg_takes_the_first_field() {
        assert_eq!(parse_loadavg("3.92 2.10 1.05 3/412 12345\n"), Some(3.92));
        assert_eq!(parse_loadavg(""), None);
        assert_eq!(parse_loadavg("nan 1 1"), None, "never NaN");
    }

    #[test]
    fn net_dev_parses_every_interface() {
        let all = parse_net_dev(NET_A);
        assert_eq!(all.len(), 3);
        assert_eq!(all["eth0"], (1_000_000, 2_000_000));
        assert_eq!(all["lo"], (5000, 5000));
    }

    #[test]
    fn physical_interfaces_win_and_lo_never_counts() {
        let physical = counted_interfaces(parse_net_dev(NET_A), |n| n == "eth0");
        assert_eq!(physical.keys().collect::<Vec<_>>(), vec!["eth0"]);
        // Inside a container nothing has a device: everything but lo.
        let veth = counted_interfaces(parse_net_dev(NET_A), |_| false);
        assert_eq!(veth.keys().collect::<Vec<_>>(), vec!["docker0", "eth0"]);
    }

    #[test]
    fn network_is_a_per_interface_rate_in_bytes_per_second() {
        let t0 = Instant::now();
        let s = sample_between(
            &reading(STAT_A, NET_A, t0, 0),
            &reading(STAT_B, NET_B, t0, 5000),
        )
        .unwrap();
        // eth0 only: +500 000 rx, +250 000 tx over 5 s. lo and docker0 do not count.
        assert_eq!((s.net_rx_bps, s.net_tx_bps), (100_000, 50_000));
    }

    #[test]
    fn interfaces_appearing_vanishing_and_resetting_never_skip_the_sample() {
        let t0 = Instant::now();
        let mut a = reading(STAT_A, NET_A, t0, 0);
        let mut b = reading(STAT_B, NET_B, t0, 1000);
        a.net = BTreeMap::from([
            ("eth0".into(), (1000, 1000)),
            ("gone".into(), (5000, 5000)),
            ("reset".into(), (9000, 9000)),
        ]);
        b.net = BTreeMap::from([
            ("eth0".into(), (3000, 2000)),
            ("new".into(), (7000, 7000)),
            ("reset".into(), (10, 10)),
        ]);
        let s = sample_between(&a, &b).unwrap();
        assert_eq!((s.net_rx_bps, s.net_tx_bps), (2000, 1000), "eth0 alone");
    }

    #[test]
    fn zero_delta_backwards_counters_and_short_intervals_are_skipped() {
        let t0 = Instant::now();
        let a = reading(STAT_A, NET_A, t0, 0);
        assert!(
            sample_between(&a, &reading(STAT_A, NET_A, t0, 5000)).is_none(),
            "cpu did not move"
        );
        assert!(
            sample_between(&a, &reading(STAT_B, NET_B, t0, 999)).is_none(),
            "under a second"
        );
        let b = reading(STAT_B, NET_B, t0, 5000);
        let mut back = reading(STAT_A, NET_A, t0, 10_000);
        back.at_ms = b.at_ms + 5000;
        assert!(
            sample_between(&b, &back).is_none(),
            "counters went backwards"
        );
        assert!(sample_between(&b, &a).is_none(), "time went backwards");
    }

    /// The real thing, where it exists: two readings of this machine's /proc
    /// and /sys make a sane sample. Runs only on Linux (CI, or
    /// `docker run rust:alpine cargo test -p spky-agent`).
    #[cfg(target_os = "linux")]
    #[test]
    fn reads_this_linux_machine() {
        let a = read_linux().expect("first reading");
        // Burn a little CPU so the total surely moves.
        let t = Instant::now();
        let mut x = 0u64;
        while t.elapsed() < Duration::from_millis(1100) {
            x = x.wrapping_add(1);
        }
        assert!(x > 0);
        let b = read_linux().expect("second reading");
        let s = sample_between(&a, &b).expect("a sample after a second");
        assert!(s.vcpus > 0 && s.mem_total_bytes > 0 && s.mem_used_bytes <= s.mem_total_bytes);
        assert!(s.cpu_pct > 0.0 && s.cpu_pct <= 100.0, "{}", s.cpu_pct);
        assert!((0.0..=100.0).contains(&s.steal_pct) && (0.0..=100.0).contains(&s.iowait_pct));
        assert!(s.interval_ms >= 1000 && s.load1 >= 0.0);
        assert!(s.disk_total_bytes.is_some_and(|t| t > 0));
        eprintln!("{}", serde_json::to_string(&s).unwrap());
    }

    #[test]
    fn an_iowait_stepping_back_counts_as_zero_and_keeps_the_sample() {
        // Shared fixture with the control plane's pkg/machinemetrics: from
        // STAT_A, total +204, idle +70, iowait 10 -> 8 (NO_HZ), steal +16.
        const STAT_IOWAIT_BACK: &str = "cpu  200 0 70 870 8 0 0 56 10 0\n\
cpu0 100 0 35 435 4 0 0 28 0 0\n\
cpu1 100 0 35 435 4 0 0 28 0 0\n";
        let t0 = Instant::now();
        let s = sample_between(
            &reading(STAT_A, NET_A, t0, 0),
            &reading(STAT_IOWAIT_BACK, NET_B, t0, 5000),
        )
        .expect("a backwards iowait never costs the sample");
        assert_eq!(s.iowait_pct, 0.0);
        assert!((s.cpu_pct - 134.0 / 204.0 * 100.0).abs() < 1e-9, "{}", s.cpu_pct);
        assert!((s.steal_pct - 16.0 / 204.0 * 100.0).abs() < 1e-9);
    }

    #[test]
    fn every_number_is_finite_and_in_range() {
        let t0 = Instant::now();
        let mut b = reading(STAT_B, NET_B, t0, 5000);
        b.load1 = f64::NAN;
        let s = sample_between(&reading(STAT_A, NET_A, t0, 0), &b).unwrap();
        for v in [s.cpu_pct, s.steal_pct, s.iowait_pct, s.load1] {
            assert!(v.is_finite() && (0.0..=100.0).contains(&v), "{v}");
        }
        assert_eq!(s.load1, 0.0);
        assert_eq!(
            (s.disk_total_bytes, s.disk_used_bytes),
            (Some(100), Some(40))
        );
    }

    fn at(at_ms: i64) -> MachineSample {
        MachineSample {
            at_ms,
            interval_ms: 5000,
            ..Default::default()
        }
    }

    #[test]
    fn the_buffer_keeps_the_newest_120() {
        let buf = SampleBuffer::default();
        for i in 0..130 {
            buf.push(at(i));
        }
        assert_eq!(buf.len(), BUFFER_MAX);
        let out = buf.outgoing();
        assert_eq!(out.samples.len(), BUFFER_MAX);
        assert_eq!(out.samples[0]["at_ms"], 10, "the oldest went first");
        assert_eq!(out.newest.unwrap()["at_ms"], 129);
        assert_eq!(out.through_ms, Some(129));
    }

    #[test]
    fn delivery_trims_only_what_the_poll_carried() {
        let buf = SampleBuffer::default();
        buf.push(at(1));
        buf.push(at(2));
        let out = buf.outgoing();
        buf.push(at(3)); // taken while the poll was held open
        buf.delivered(out.through_ms);
        let left = buf.outgoing();
        assert_eq!(left.samples.len(), 1);
        assert_eq!(left.samples[0]["at_ms"], 3);

        buf.delivered(None); // a poll that carried nothing trims nothing
        assert_eq!(buf.len(), 1);
    }

    #[test]
    fn the_live_view_outlives_delivery() {
        let buf = SampleBuffer::default();
        buf.push(at(1));
        let out = buf.outgoing();
        buf.delivered(out.through_ms);
        let next = buf.outgoing();
        assert!(next.samples.is_empty(), "delivered samples leave the queue");
        assert_eq!(
            next.newest.expect("stats.host stays until a newer sample")["at_ms"],
            1
        );
    }

    #[test]
    fn an_empty_buffer_sends_nothing() {
        let out = SampleBuffer::default().outgoing();
        assert!(out.samples.is_empty() && out.newest.is_none() && out.through_ms.is_none());
    }
}
