//! The kernel's own profile, served as `perf.snapshot`
//! (`docs/cardo-wire-v3.md` §27). One meter per process, always on: every
//! span is cumulative since the process started, so each reader can define
//! a window by diffing two snapshots.
//!
//! Windows reports process CPU, peak working set and span CPU. The
//! per-thread name table (`process.threads`) is absent on Windows.

use crate::clock::now_ms;
use crate::redproof::broken;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

#[derive(Default)]
struct Span {
    count: u64,
    total_us: u64,
    max_us: u64,
    cpu_total_us: Option<u64>,
    cpu_max_us: Option<u64>,
    warned_at: Option<Instant>,
    suppressed: u64,
}

/// A client names its own ops, so `op.*` keys are bounded: past this many
/// distinct spans a new name is not recorded.
const MAX_SPANS: usize = 1024;

static SPANS: LazyLock<Mutex<BTreeMap<String, Span>>> = LazyLock::new(Mutex::default);

/// The process's start, read once; the meter's first use if the platform
/// can't say.
static STARTED_MS: LazyLock<u64> = LazyLock::new(|| process_start_ms().unwrap_or_else(now_ms));

/// A completed sample, safe to carry between worker and owner threads.
#[derive(Clone, Copy, Debug)]
pub struct Measurement {
    /// Elapsed time.
    pub wall: Duration,
    /// CPU time of the measured thread; `None` when it wasn't measured.
    pub cpu: Option<Duration>,
}

/// A same-thread clock pair. Deliberately neither Send nor Sync: finish it
/// on the thread that started it, then hand off only the Measurement.
pub struct Timer {
    wall: Instant,
    cpu: Option<Duration>,
    _thread: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Default for Timer {
    fn default() -> Self {
        Self::start()
    }
}

impl Timer {
    /// Starts timing on this thread.
    pub fn start() -> Self {
        Self {
            wall: Instant::now(),
            cpu: thread_cpu(),
            _thread: std::marker::PhantomData,
        }
    }

    /// The wall and CPU time since the start.
    pub fn elapsed(&self) -> Measurement {
        Measurement {
            wall: self.wall.elapsed(),
            cpu: self
                .cpu
                .zip(thread_cpu())
                .map(|(start, end)| end.saturating_sub(start)),
        }
    }
}

#[cfg(unix)]
fn thread_cpu() -> Option<Duration> {
    // SAFETY: clock_gettime writes only to this initialized timespec.
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } != 0 {
        return None;
    }
    Some(Duration::new(
        u64::try_from(time.tv_sec).ok()?,
        u32::try_from(time.tv_nsec).ok()?,
    ))
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// Adds one sample to the span `name`, with no CPU time.
pub fn record(name: &str, elapsed: Duration) {
    record_measurement(
        name,
        Measurement {
            wall: elapsed,
            cpu: None,
        },
    );
}

/// Adds one finished sample to the span `name`. The meter holds at most 1,024
/// names; a new name past that is not recorded.
pub fn record_measurement(name: &str, sample: Measurement) {
    if broken("no_span") {
        return;
    }
    let mut spans = SPANS.lock().unwrap_or_else(PoisonError::into_inner);
    if !spans.contains_key(name) {
        if spans.len() >= MAX_SPANS {
            return;
        }
        spans.insert(name.to_owned(), Span::default());
    }
    let span = spans.get_mut(name).expect("a recorded span");
    span.count = span.count.saturating_add(1);
    let wall = micros(sample.wall);
    span.total_us = span.total_us.saturating_add(wall);
    span.max_us = span.max_us.max(wall);
    if let Some(cpu) = sample.cpu {
        let cpu = micros(cpu);
        span.cpu_total_us = Some(span.cpu_total_us.unwrap_or(0).saturating_add(cpu));
        span.cpu_max_us = Some(span.cpu_max_us.unwrap_or(0).max(cpu));
    }
}

/// Runs `work` as one wall and thread-CPU sample.
pub fn span<T>(name: &str, work: impl FnOnce() -> T) -> T {
    let started = Timer::start();
    let value = work();
    record_measurement(name, started.elapsed());
    value
}

/// Receives the runtime's structured log lines: failed and slow ingest runs,
/// and wire requests. The default writes each to stderr.
pub type SlowRunSink = Arc<dyn Fn(Value) + Send + Sync>;
struct SlowRuns {
    wall: Duration,
    cpu: Duration,
    sink: SlowRunSink,
}
static SLOW_RUNS: LazyLock<Mutex<SlowRuns>> = LazyLock::new(|| {
    Mutex::new(SlowRuns {
        wall: Duration::from_millis(250),
        cpu: Duration::from_millis(100),
        sink: Arc::new(|line| eprintln!("{line}")),
    })
});

/// Sets the process-wide wall and CPU thresholds past which an ingest run is
/// logged as slow, and optionally replaces the log sink. The defaults are
/// 250 ms wall and 100 ms CPU. Per-name rate limits are kept.
pub fn configure_slow_runs(wall: Duration, cpu: Duration, sink: Option<SlowRunSink>) {
    let mut config = SLOW_RUNS.lock().unwrap_or_else(PoisonError::into_inner);
    config.wall = wall;
    config.cpu = cpu;
    if let Some(sink) = sink {
        config.sink = sink;
    }
}

/// Sends one structured log line to the configured sink.
pub fn emit_log(line: Value) {
    let sink = SLOW_RUNS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .sink
        .clone();
    sink(line);
}

/// Logs `ingest.slow_run` when `sample` passes either threshold, at most once
/// per `name` per 60 seconds. The limiter lives in the capped span table, so a
/// name with no recorded span never warns.
pub fn warn_run(
    name: &str,
    graph: &str,
    binding: &str,
    sample: Measurement,
    result: &str,
    edits: usize,
) {
    let sink = {
        let config = SLOW_RUNS.lock().unwrap_or_else(PoisonError::into_inner);
        if sample.wall <= config.wall && sample.cpu.is_none_or(|cpu| cpu <= config.cpu) {
            return;
        }
        config.sink.clone()
    };
    let suppressed = {
        let mut spans = SPANS.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(span) = spans.get_mut(name) else {
            return;
        };
        let now = Instant::now();
        if span
            .warned_at
            .is_some_and(|at| now.duration_since(at) < Duration::from_secs(60))
        {
            span.suppressed = span.suppressed.saturating_add(1);
            return;
        }
        span.warned_at = Some(now);
        std::mem::take(&mut span.suppressed)
    };
    sink(json!({
        "ts": crate::clock::format_rfc3339(crate::clock::millis(SystemTime::now())),
        "level": "warn", "component": "cardo-runtime", "event": "ingest.slow_run",
        "data": {"document": graph, "binding": binding, "span": name,
            "wall_ms": sample.wall.as_secs_f64() * 1000.0,
            "cpu_ms": sample.cpu.map(|cpu| cpu.as_secs_f64() * 1000.0),
            "result": result, "edits": edits, "suppressed": suppressed}
    }));
}

/// The `perf.snapshot` result (wire v3 §27): process readings and every span.
/// `ticks` is always empty.
pub fn snapshot() -> Value {
    let taken_at_ms = now_ms();
    let spans: Map<String, Value> = SPANS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|(name, span)| {
            (name.clone(), {
                let mut value =
                    json!({"count": span.count, "total_us": span.total_us, "max_us": span.max_us});
                if let (Some(total), Some(max)) = (span.cpu_total_us, span.cpu_max_us) {
                    value["cpu_total_us"] = json!(total);
                    value["cpu_max_us"] = json!(max);
                }
                value
            })
        })
        .collect();
    #[cfg(unix)]
    let mut process = {
        let (cpu_ms, max_rss_kb) = usage();
        json!({"cpu_ms":cpu_ms,"max_rss_kb":max_rss_kb})
    };
    #[cfg(windows)]
    let mut process = windows::usage();
    if let Some(threads) = threads() {
        let threads: Map<String, Value> = threads
            .into_iter()
            .map(|(name, cpu_ms)| (name, json!({"cpu_ms": cpu_ms})))
            .collect();
        process["threads"] = Value::Object(threads);
    }
    json!({
        "taken_at_ms": taken_at_ms,
        "uptime_ms": taken_at_ms.saturating_sub(*STARTED_MS),
        "process": process,
        "spans": spans,
        "ticks": {},
    })
}

/// User plus system CPU of the whole process, and its peak resident set.
#[cfg(unix)]
fn usage() -> (u64, u64) {
    // SAFETY: getrusage fills the zeroed struct it is handed.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) != 0 {
            return (0, 0);
        }
        usage
    };
    let ms = |time: libc::timeval| time.tv_sec as u64 * 1000 + time.tv_usec as u64 / 1000;
    // ru_maxrss is bytes on macOS and kilobytes on Linux.
    let max_rss_kb = if cfg!(target_os = "macos") {
        usage.ru_maxrss as u64 / 1024
    } else {
        usage.ru_maxrss as u64
    };
    (ms(usage.ru_utime) + ms(usage.ru_stime), max_rss_kb)
}

/// Each live thread's CPU in ms, summed by name; unnamed threads under
/// `"unnamed"`.
#[cfg(unix)]
fn by_name(threads: impl IntoIterator<Item = (String, u64)>) -> BTreeMap<String, u64> {
    let mut named = BTreeMap::new();
    for (name, cpu_ms) in threads {
        let name = if name.is_empty() {
            "unnamed".to_owned()
        } else {
            name
        };
        *named.entry(name).or_insert(0) += cpu_ms;
    }
    named
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
    // libc's mach_task_self() wrapper is deprecated in favour of mach2.
    static mach_task_self_: libc::mach_port_t;
    fn mach_port_deallocate(task: libc::mach_port_t, name: libc::mach_port_t) -> libc::c_int;
}

#[cfg(target_os = "macos")]
fn threads() -> Option<BTreeMap<String, u64>> {
    use std::ffi::CStr;
    let mut list: libc::thread_act_array_t = std::ptr::null_mut();
    let mut count: libc::mach_msg_type_number_t = 0;
    // SAFETY: task_threads hands back `count` send rights in a vm
    // allocation; each right and the allocation are released below.
    unsafe {
        let task = mach_task_self_;
        if libc::task_threads(task, &mut list, &mut count) != libc::KERN_SUCCESS {
            return None;
        }
        let ports = std::slice::from_raw_parts(list, count as usize);
        let mut threads = Vec::with_capacity(ports.len());
        for &port in ports {
            let mut info: libc::thread_extended_info = std::mem::zeroed();
            let mut size = libc::THREAD_EXTENDED_INFO_COUNT;
            if libc::thread_info(
                port,
                libc::THREAD_EXTENDED_INFO as libc::thread_flavor_t,
                (&mut info as *mut libc::thread_extended_info).cast(),
                &mut size,
            ) == libc::KERN_SUCCESS
            {
                let name = CStr::from_ptr(info.pth_name.as_ptr())
                    .to_string_lossy()
                    .into_owned();
                let cpu_ns = info.pth_user_time + info.pth_system_time;
                threads.push((name, cpu_ns / 1_000_000));
            }
            mach_port_deallocate(task, port);
        }
        libc::vm_deallocate(
            task,
            list as libc::vm_address_t,
            std::mem::size_of_val(ports) as libc::vm_size_t,
        );
        Some(by_name(threads))
    }
}

#[cfg(target_os = "linux")]
fn threads() -> Option<BTreeMap<String, u64>> {
    let ticks = clock_ticks()?;
    let threads = std::fs::read_dir("/proc/self/task")
        .ok()?
        .flatten()
        .filter_map(|task| {
            let path = task.path();
            let name = std::fs::read_to_string(path.join("comm")).ok()?;
            let stat = std::fs::read_to_string(path.join("stat")).ok()?;
            // utime and stime are fields 14 and 15; the name in field 2 may
            // hold spaces, so count from after its closing parenthesis.
            let fields: Vec<&str> = stat[stat.rfind(')')? + 1..].split_whitespace().collect();
            let used: u64 =
                fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?;
            Some((name.trim_end().to_owned(), used * 1000 / ticks))
        });
    Some(by_name(threads))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn threads() -> Option<BTreeMap<String, u64>> {
    None
}

#[cfg(target_os = "linux")]
fn clock_ticks() -> Option<u64> {
    // SAFETY: sysconf reads a constant.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    u64::try_from(ticks).ok().filter(|ticks| *ticks > 0)
}

#[cfg(target_os = "macos")]
fn process_start_ms() -> Option<u64> {
    // SAFETY: proc_pidinfo fills at most `size` bytes of the zeroed struct.
    unsafe {
        let mut info: libc::proc_bsdinfo = std::mem::zeroed();
        let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
        let filled = libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        );
        (filled == size).then(|| info.pbi_start_tvsec * 1000 + info.pbi_start_tvusec / 1000)
    }
}

#[cfg(target_os = "linux")]
fn process_start_ms() -> Option<u64> {
    // starttime (field 22) is in clock ticks since boot; btime is boot in
    // seconds since the epoch.
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let fields: Vec<&str> = stat[stat.rfind(')')? + 1..].split_whitespace().collect();
    let started: u64 = fields.get(19)?.parse().ok()?;
    let boot: u64 = std::fs::read_to_string("/proc/stat")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .trim()
        .parse()
        .ok()?;
    Some(boot * 1000 + started * 1000 / clock_ticks()?)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn process_start_ms() -> Option<u64> {
    None
}

#[cfg(windows)]
use windows::thread_cpu;

// Windows reports span CPU and peak working set. No per-thread name table.
#[cfg(windows)]
mod windows {
    use super::*;
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::{ProcessStatus::*, Threading::*},
    };
    fn times(thread: bool) -> Option<Duration> {
        let [mut created, mut end, mut kernel, mut user] = [FILETIME::default(); 4];
        // SAFETY: pseudo handles for this process/thread and four live outputs.
        let ok = unsafe {
            if thread {
                GetThreadTimes(
                    GetCurrentThread(),
                    &mut created,
                    &mut end,
                    &mut kernel,
                    &mut user,
                )
            } else {
                GetProcessTimes(
                    GetCurrentProcess(),
                    &mut created,
                    &mut end,
                    &mut kernel,
                    &mut user,
                )
            }
        };
        let ticks = |t: FILETIME| (u64::from(t.dwHighDateTime) << 32) | u64::from(t.dwLowDateTime);
        (ok != 0).then(|| Duration::from_nanos((ticks(kernel) + ticks(user)).saturating_mul(100)))
    }
    pub(super) fn thread_cpu() -> Option<Duration> {
        times(true)
    }
    pub(super) fn usage() -> Value {
        let mut result = json!({});
        if let Some(cpu) = times(false) {
            result["cpu_ms"] = json!(cpu.as_millis())
        }
        let mut mem = PROCESS_MEMORY_COUNTERS::default();
        let size = size_of_val(&mem) as u32;
        if unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut mem, size) } != 0 {
            result["max_rss_kb"] = json!(mem.PeakWorkingSetSize / 1024)
        }
        result
    }
}
