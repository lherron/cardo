//! The kernel's own profile, served as `perf.snapshot` (docs/cardo-wire-v2.md
//! §14). One meter per process, always on: every span is cumulative since
//! the process started and nothing resets it, so several readers can each
//! window it by diffing two snapshots.

use crate::redproof::broken;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Default)]
struct Span {
    count: u64,
    total_us: u64,
    max_us: u64,
}

/// A client names its own ops, so `op.*` keys are bounded: past this many
/// distinct spans a new name is not recorded.
const MAX_SPANS: usize = 1024;

static SPANS: LazyLock<Mutex<BTreeMap<String, Span>>> = LazyLock::new(Mutex::default);

/// The process's start, read once; the meter's first use if the platform
/// can't say.
static STARTED_MS: LazyLock<u64> = LazyLock::new(|| process_start_ms().unwrap_or_else(now_ms));

/// Adds one `elapsed` sample to span `name`.
pub fn record(name: &str, elapsed: Duration) {
    // redproof no_span: the meter records nothing.
    if broken("no_span") {
        return;
    }
    let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
    let mut spans = SPANS.lock().unwrap_or_else(PoisonError::into_inner);
    if !spans.contains_key(name) {
        if spans.len() >= MAX_SPANS {
            return;
        }
        spans.insert(name.to_owned(), Span::default());
    }
    let span = spans.get_mut(name).expect("a recorded span");
    span.count += 1;
    span.total_us = span.total_us.saturating_add(micros);
    span.max_us = span.max_us.max(micros);
}

/// Runs `work` as one sample of span `name`.
pub fn span<T>(name: &str, work: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let value = work();
    record(name, started.elapsed());
    value
}

/// The §14 result: process readings, every span, and no ticks of the
/// kernel's own.
pub fn snapshot() -> Value {
    let taken_at_ms = now_ms();
    let spans: Map<String, Value> = SPANS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|(name, span)| {
            (
                name.clone(),
                json!({"count": span.count, "total_us": span.total_us, "max_us": span.max_us}),
            )
        })
        .collect();
    let (cpu_ms, max_rss_kb) = usage();
    let mut process = json!({"cpu_ms": cpu_ms, "max_rss_kb": max_rss_kb});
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

/// User plus system CPU of the whole process, and its peak resident set.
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
