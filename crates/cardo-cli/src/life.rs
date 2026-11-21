//! A kernel's lifecycle from the CLI: `stop`, `restart`, `reload`, `log`
//! and `conform` (design `cardo-lattice-v1.md` §3.6, §4, §5.2).

use crate::address::Address;
use crate::args::Words;
use crate::out::{self, Fail, refusal};
use crate::registry::{self, Entry};
use crate::session::Session;
use serde_json::{Value, json};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const POLL: Duration = Duration::from_millis(100);

/// The kernel log of the instance a record (or address) names: what
/// `cardo_app::Paths` gives under `root`.
pub fn log_path(root: &Path, entry: &Entry) -> PathBuf {
    paths(
        root,
        entry.raw["app"].as_str().unwrap_or(&entry.mount),
        entry.raw["instance"].as_str(),
    )
    .log
}

fn paths(root: &Path, app: &str, instance: Option<&str>) -> cardo_app::Paths {
    let args = cardo_app::Args {
        root: Some(root.to_path_buf()),
        instance: instance.map(str::to_string),
        ..cardo_app::Args::default()
    };
    cardo_app::Paths::new(app, &args)
}

/// Waits until no process holds `socket`'s lock; `false` at the deadline.
fn released(pid: u32, socket: &Path, deadline: Instant) -> bool {
    while registry::is_live(pid, socket) {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(POLL);
    }
    true
}

/// Sends `kernel.stop` and waits until the lock is released.
fn stop_kernel(root: &Path, addr: &Address, deadline: Instant) -> Result<Entry, Fail> {
    let mut s = Session::open(root, addr)?;
    let entry = s.entry.clone();
    s.write("kernel.stop", json!({}), None)?;
    if !released(entry.pid, &entry.socket, deadline) {
        return Err(Fail::Timeout(
            json!({"mount": addr.mount, "stopped": false, "pid": entry.pid,
            "reason": "the kernel still holds its lock at the time bound"}),
        ));
    }
    Ok(entry)
}

/// `cardo <m> stop [--timeout SECONDS]`: sends the built-in `kernel.stop`
/// and waits until the kernel's lock is released (30 s by default).
pub fn stop(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("stop", words, &["--timeout"], &[])?;
    words.exactly("stop", &[])?;
    let deadline = Instant::now() + Duration::from_secs_f64(words.seconds_or("--timeout", 30.0)?);
    let entry = stop_kernel(root, addr, deadline)?;
    out::print(
        &json!({"mount": addr.mount, "stopped": true, "pid": entry.pid,
        "incarnation": entry.raw["incarnation"]}),
    );
    Ok(())
}

/// `cardo <m> restart [--timeout SECONDS]`: stops the kernel, then starts it
/// again from its record's `start` (§4). A kernel `cardo <app> start` ran
/// (`by: start`) is run again with the same argv in the same directory; any
/// other refuses `restart_unsupported` before anything is stopped. It waits
/// for the new record to read `serving`, and refuses with the record's
/// failure and fix line when it reads `failed` (60 s by default).
pub fn restart(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("restart", words, &["--timeout"], &[])?;
    words.exactly("restart", &[])?;
    let deadline = Instant::now() + Duration::from_secs_f64(words.seconds_or("--timeout", 60.0)?);
    let Some(entry) = registry::read(root, &addr.mount) else {
        return Err(registry::not_live(&addr.mount, None));
    };
    let start = &entry.raw["start"];
    let argv: Vec<String> = start["argv"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|word| word.as_str().map(str::to_string))
        .collect();
    if start["by"] != "start" || argv.is_empty() {
        let by = start["by"].as_str().unwrap_or("foreground");
        let message = format!(
            "{} was started by {by}, not by `cardo {} start`, so cardo cannot start it again",
            addr.mount,
            addr.app()
        );
        return Err(Fail::Refused(refusal(
            "restart_unsupported",
            "mount",
            &message,
            &format!(
                "stop it with `cardo {} stop` and let whatever started it ({}) start it again",
                addr.mount,
                if argv.is_empty() {
                    "its launcher".to_string()
                } else {
                    argv.join(" ")
                }
            ),
        )));
    }
    let previous = json!({"pid": entry.pid, "incarnation": entry.raw["incarnation"],
        "started_at": entry.raw["started_at"]});
    if entry.live {
        stop_kernel(root, addr, deadline)?;
    }
    let cwd = start["cwd"].as_str().map(PathBuf::from);
    // The child's own stdout and stderr, not JSON lines: logging L2 exempts a
    // `.raw.` file in the app's log directory.
    let start_log = log_path(root, &entry).with_extension("start.raw.log");
    launch(
        root,
        addr,
        Launch {
            argv: &argv,
            cwd: cwd.as_deref(),
            deadline,
            previous,
            log: &start_log,
            restart: true,
        },
    )
}

/// Starts a recorded argv and waits on its registry state. Shared by start/restart.
pub(crate) struct Launch<'a> {
    pub argv: &'a [String],
    pub cwd: Option<&'a Path>,
    pub deadline: Instant,
    pub previous: Value,
    pub log: &'a Path,
    pub restart: bool,
}

pub(crate) fn launch(root: &Path, addr: &Address, launch: Launch<'_>) -> Result<(), Fail> {
    let Launch {
        argv,
        cwd,
        deadline,
        previous,
        log: start_log,
        restart,
    } = launch;
    if let Some(dir) = start_log.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let output = OpenOptions::new().create(true).append(true).open(start_log);
    let (stdout, stderr) = match output.and_then(|f| Ok((f.try_clone()?, f))) {
        Ok((a, b)) => (Stdio::from(a), Stdio::from(b)),
        Err(_) => (Stdio::null(), Stdio::null()),
    };
    let mut command = Command::new(&argv[0]);
    command
        .args(&argv[1..])
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .process_group(0);
    if let Some(cwd) = &cwd {
        command.current_dir(cwd);
    }
    let mut child = command.spawn().map_err(|error| {
        Fail::Refused(refusal(
            "start_failed",
            "start.argv",
            &format!("could not run {}: {error}", argv.join(" ")),
            "check that the recorded binary still exists, or start the kernel by hand",
        ))
    })?;
    let pid = child.id();
    loop {
        if let Some(record) = registry::read(root, &addr.mount)
            && (record.pid == pid || record.raw["started_at"] != previous["started_at"])
        {
            match record.state.as_str() {
                "serving" if record.live => {
                    out::print(
                        &json!({"mount": addr.mount, "restarted": restart, "started": true, "pid": record.pid,
                        "incarnation": record.raw["incarnation"], "state": "serving",
                        "previous": previous}),
                    );
                    return Ok(());
                }
                "failed" => {
                    let failure = &record.raw["failure"];
                    let message = format!(
                        "{} did not start: {}",
                        addr.mount,
                        failure["message"]
                            .as_str()
                            .unwrap_or("its record reads failed")
                    );
                    return Err(Fail::Refused(
                        json!({"code": failure["code"], "message": message,
                        "details": {"failure": failure, "violations": [{"path": "mount",
                            "rule": failure["code"], "message": message, "fix": failure["fix"]}]}}),
                    ));
                }
                _ => {}
            }
        }
        if let Ok(Some(status)) = child.try_wait() {
            let tail = tail_lines(start_log, 5).join(" | ");
            return Err(Fail::Refused(refusal(
                "start_failed",
                "mount",
                &format!(
                    "{} exited ({status}) before its record read serving: {tail}",
                    argv.join(" ")
                ),
                &format!(
                    "read {} and fix what it names, then start the kernel again",
                    start_log.display()
                ),
            )));
        }
        if Instant::now() >= deadline {
            return Err(Fail::Timeout(
                json!({"mount": addr.mount, "restarted": false, "pid": pid,
                "reason": "the new kernel's record did not read serving within the time bound",
                "start_log": start_log}),
            ));
        }
        std::thread::sleep(POLL);
    }
}

fn tail_lines(path: &Path, n: usize) -> Vec<String> {
    let Ok(file) = File::open(path) else {
        return Vec::new();
    };
    let lines: Vec<String> = BufReader::new(file).lines().map_while(Result::ok).collect();
    lines[lines.len().saturating_sub(n)..].to_vec()
}

/// `cardo <m> reload`: forces the hot and warm reload paths through
/// `kernel.reload` (§3.6). A kernel that declares none refuses
/// `reload_unsupported`.
pub fn reload(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    Words::parse("reload", words, &[], &[])?.exactly("reload", &[])?;
    let mut s = Session::open(root, addr)?;
    match s.write("kernel.reload", json!({}), None) {
        Ok(reply) => {
            out::print(&reply.result);
            Ok(())
        }
        Err(Fail::Refused(error))
            if matches!(
                error["code"].as_str(),
                Some("unknown_operation" | "unknown_declaration")
            ) =>
        {
            Err(Fail::Refused(refusal(
                "reload_unsupported",
                "",
                &format!(
                    "{} declares no kernel.reload: it loads no module, so it has no hot or warm level",
                    addr.mount
                ),
                &format!(
                    "a change to its Rust is cold: `cardo {} restart`",
                    addr.mount
                ),
            )))
        }
        Err(other) => Err(other),
    }
}

/// `cardo <m> log [--lines N] [--for SECONDS]`: the last lines of the
/// instance's kernel log, then with `--for` every line it writes until the
/// bound (exit 3). It reads the file, so it works on a mount that is not live.
pub fn log(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("log", words, &["--lines", "--for"], &[])?;
    words.exactly("log", &[])?;
    let lines: usize = match words.one("--lines")? {
        Some(text) => text
            .parse()
            .map_err(|_| Fail::Usage(format!("--lines is a number, not {text:?}")))?,
        None => 50,
    };
    let path = match registry::read(root, &addr.mount) {
        Some(entry) => log_path(root, &entry),
        None => paths(root, addr.app(), addr.instance()).log,
    };
    let Ok(mut file) = File::open(&path) else {
        return Err(Fail::Refused(refusal(
            "log_missing",
            "mount",
            &format!("{} has no log at {}", addr.mount, path.display()),
            "start the kernel once; it writes the log",
        )));
    };
    for line in tail_lines(&path, lines) {
        println!("{line}");
    }
    if !words.has("--for") {
        return Ok(());
    }
    let deadline = Instant::now() + Duration::from_secs_f64(words.seconds("log", "--for")?);
    let mut at = file.seek(SeekFrom::End(0)).unwrap_or(0);
    let mut partial = String::new();
    while Instant::now() < deadline {
        let mut chunk = String::new();
        let _ = file.seek(SeekFrom::Start(at));
        if let Ok(read) = file.read_to_string(&mut chunk) {
            at += read as u64;
            partial.push_str(&chunk);
            while let Some(end) = partial.find('\n') {
                let line: String = partial.drain(..=end).collect();
                println!("{}", line.trim_end());
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    Err(Fail::Timeout(
        json!({"end": {"reason": "time", "log": path}}),
    ))
}

/// The wire suite's classes that grade the socket they are given. The
/// others serve hosts of their own (routed, ledger, restart) and run under
/// `just conformance`.
const SOCKET_CLASSES: &[&str] = &[
    "envelope",
    "discovery",
    "fence",
    "revision",
    "atomicity",
    "persistence",
    "generation",
    "query",
    "replay",
    "node_verbs",
    "refusal_detail",
    "perf",
    "idempotency",
];

/// `cardo <m> conform`: the protocol 3 wire suite's socket classes against
/// the mount, for the apps cardo keeps a profile of (design §10: each
/// product's profile lives in its own repo and runs there).
pub fn conform(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    Words::parse("conform", words, &[], &[])?.exactly("conform", &[])?;
    let s = Session::open(root, addr)?;
    let target = match addr.app() {
        "cardo-proof" => "cardo",
        "cardo-ui" => "cardo-ui",
        other => {
            return Err(Fail::Refused(refusal(
                "conform_unsupported",
                "mount",
                &format!("cardo keeps no conformance profile for kernel {other}"),
                "run cardo's suite from that kernel's own repo, at the cardo tag it pins",
            )));
        }
    };
    let suite = suite_path().ok_or_else(|| {
        Fail::Refused(refusal(
            "conform_unsupported",
            "",
            "the wire suite is not installed beside this cardo",
            "install the CLI with `just install` from the cardo checkout",
        ))
    })?;
    let work = std::env::temp_dir().join(format!("cardo-conform-{}", std::process::id()));
    let output = Command::new("python3")
        .arg(&suite)
        .args(["--protocol", "3", "--target", target, "--socket"])
        .arg(&s.entry.socket)
        .arg("--workdir")
        .arg(&work)
        .args(SOCKET_CLASSES.iter().flat_map(|class| ["--class", class]))
        .output();
    let _ = std::fs::remove_dir_all(&work);
    let output = output.map_err(|error| {
        Fail::Refused(refusal(
            "conform_failed",
            "",
            &format!("python3: {error}"),
            "install python3",
        ))
    })?;
    let text = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = text.lines().collect();
    let summary: Vec<Value> = lines
        .iter()
        .rev()
        .take(20)
        .rev()
        .map(|l| json!(l))
        .collect();
    if output.status.success() {
        out::print(&json!({"mount": addr.mount, "target": target, "green": true, "tail": summary}));
        Ok(())
    } else {
        Err(Fail::Refused(
            json!({"code": "conform_red", "message": format!("the wire suite is red against {}", addr.mount),
            "details": {"tail": summary, "violations": [{"path": "mount", "rule": "conform_red",
                "message": format!("the wire suite is red against {}", addr.mount),
                "fix": "read the red classes above and fix the kernel"}]}}),
        ))
    }
}

/// The wire suite: installed beside the binary (`just install`), else the
/// checkout this CLI was built from.
fn suite_path() -> Option<PathBuf> {
    let installed = std::env::current_exe()
        .ok()?
        .parent()?
        .join("../lib/cardo/conformance/wire_suite.py");
    let built = PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/wire_suite.py"
    ));
    [installed, built].into_iter().find(|path| path.is_file())
}
