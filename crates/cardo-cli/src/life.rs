//! A kernel's lifecycle from the CLI: `stop`, `reload`, `log`
//! and `conform` (`docs/cardo-lattice-v1.md` §3.6, §4, §5.2).

use crate::args::Words;
use crate::out::{self, Fail, refusal};
use crate::registry;
use cardo_client::Address;
use cardo_client::cli::Session;
use cardo_client::cli::{log_path, paths};
use serde_json::{Value, json};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// `cardo <m> stop [--timeout SECONDS]`: sends the built-in `kernel.stop`
/// and waits until the kernel's lock is released (30 s by default).
pub fn stop(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("stop", words, &["--timeout"], &[])?;
    words.exactly("stop", &[])?;
    let timeout = Duration::from_secs_f64(words.seconds_or("--timeout", 30.0)?);
    out::print(&json!(cardo_client::stop(root, addr, timeout)?));
    Ok(())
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
    match s
        .write("kernel.reload", json!({}), None)
        .map_err(Fail::from)
    {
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
                    "{} has no modules, so there is nothing to reload",
                    addr.mount
                ),
                &format!(
                    "to run a new build of its Rust, stop it with `cardo {} stop` and start it again",
                    addr.mount
                ),
            )))
        }
        Err(other) => Err(other),
    }
}

/// `cardo <m> log [--lines N] [--for SECONDS] [--logs DIR]`: the last lines of the
/// instance's kernel log, then with `--for` every line it writes until the
/// bound (exit 3). It reads the file, so it works on a mount that is not live.
/// A clean stop removes the record, so a stopped kernel that was started with
/// `--logs DIR` needs the same `--logs DIR` here.
pub fn log(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("log", words, &["--lines", "--for", "--logs"], &[])?;
    words.exactly("log", &[])?;
    let lines: usize = match words.one("--lines")? {
        Some(text) => text
            .parse()
            .map_err(|_| Fail::bad(text, format!("--lines is a number, not {text:?}")))?,
        None => 50,
    };
    let path = match (words.one("--logs")?, registry::read(root, &addr.mount)) {
        (Some(dir), _) => {
            let args = cardo_app::Args {
                root: Some(root.to_path_buf()),
                logs: Some(PathBuf::from(dir)),
                instance: addr.instance().map(str::to_string),
                ..cardo_app::Args::default()
            };
            cardo_app::Paths::new(addr.app(), &args).log
        }
        (None, Some(entry)) => log_path(root, &entry),
        (None, None) => paths(root, addr.app(), addr.instance()).log,
    };
    let Ok(mut file) = File::open(&path) else {
        return Err(Fail::Refused(refusal(
            "log_missing",
            "mount",
            &format!("{} has no log at {}", addr.mount, path.display()),
            "start the kernel once; it writes the log. If it was started with --logs DIR, pass the same --logs DIR here",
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
    Err(Fail::StreamEnd(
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
/// the mount, for this repo's own reference kernels. A product keeps its own
/// profile in its own repo and runs the suite there (§10).
pub fn conform(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    Words::parse("conform", words, &[], &[])?.exactly("conform", &[])?;
    let s = Session::open(root, addr)?;
    if cfg!(windows) {
        return Err(out::refused(
            "unsupported_platform",
            "",
            "conformance requires Unix",
            "use a Unix host",
        ));
    }
    let target = match addr.app() {
        "cardo-proof" => "cardo",
        "cardo-ui" => "cardo-ui",
        other => {
            return Err(Fail::Refused(refusal(
                "conform_unsupported",
                "mount",
                &format!(
                    "conform knows only the reference kernels cardo-proof and cardo-ui, not {other}"
                ),
                &format!(
                    "grade any running kernel read-only from a cardo checkout: just conformance-live {}",
                    s.entry.socket.display()
                ),
            )));
        }
    };
    let suite = suite_path().ok_or_else(|| {
        Fail::Refused(refusal(
            "conform_unsupported",
            "",
            "the wire suite is not installed beside this cardo",
            "install the CLI from a cardo checkout with `just install-cli`",
        ))
    })?;
    let work = std::env::temp_dir().join(format!("cardo-conform-{}", std::process::id()));
    let output = cardo_runtime::component_command("python3")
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
