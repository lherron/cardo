//! Reading the kernel registry (`docs/cardo-lattice-v1.md` §4) and the
//! protocol check (§10).
//!
//! A record is read leniently: the CLI needs its name, socket, pid,
//! protocol and state, and ignores every member it does not know, so a
//! record written by a kernel at a newer minor version still reads. A
//! record is live when its pid runs and the lock beside its socket is held.

use crate::failure::{Failure as Fail, refusal};
use cardo_app::record::{Record, kernels_dir, lock_path, record_path};
use serde_json::{Value, json};
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};

/// The protocol this CLI speaks. `CARDO_CLI_PROTOCOL=MAJOR.MINOR` replaces
/// it, so the version-skew test can run a CLI that reports another minor
/// against a real kernel; nothing else reads it.
fn cli_protocol() -> (u64, u64) {
    std::env::var("CARDO_CLI_PROTOCOL")
        .ok()
        .and_then(|text| {
            let (major, minor) = text.split_once('.')?;
            Some((major.parse().ok()?, minor.parse().ok()?))
        })
        .unwrap_or(cardo_runtime::wire3::PROTOCOL)
}

/// One registry record, and whether its kernel is running.
#[derive(Clone, Debug)]
pub struct Entry {
    /// The record's file.
    pub path: PathBuf,
    /// The record as written, every member kept.
    pub raw: Value,
    /// The kernel's mount: the record's `name`.
    pub mount: String,
    /// The kernel's socket.
    pub socket: PathBuf,
    /// The kernel's process id; 0 when the record names none.
    pub pid: u32,
    /// The protocol it speaks, `(major, minor)`.
    pub protocol: Option<(u64, u64)>,
    /// The recorded state.
    pub state: String,
    /// Whether the process runs and holds its lock.
    pub live: bool,
}

impl Entry {
    fn read(path: &Path) -> Option<Entry> {
        let raw: Value = serde_json::from_str(&std::fs::read_to_string(path).ok()?).ok()?;
        let mount = raw["name"].as_str()?.to_string();
        let socket = PathBuf::from(raw["socket"].as_str()?);
        let pid = raw["pid"].as_u64().unwrap_or(0) as u32;
        let protocol = raw["protocol"]["major"]
            .as_u64()
            .map(|major| (major, raw["protocol"]["minor"].as_u64().unwrap_or(0)));
        let state = raw["state"].as_str().unwrap_or("serving").to_string();
        // Use the host record's liveness check when the record matches
        // this version. Keep accepting partial records and future state names.
        let live = pid != 0
            && state != "failed"
            && serde_json::from_value::<Record>(raw.clone())
                .map_or_else(|_| is_live(pid, &socket), |record| record.is_live());
        Some(Entry {
            path: path.to_path_buf(),
            raw,
            mount,
            socket,
            pid,
            protocol,
            state,
            live,
        })
    }

    /// The protocol as `MAJOR.MINOR`, or `unknown`.
    pub fn protocol_text(&self) -> String {
        self.protocol.map_or("unknown".into(), |(major, minor)| {
            format!("{major}.{minor}")
        })
    }

    /// Arguments for a `resync` whose caller reads no nodes: they are left
    /// out of the answer since protocol 3.14, and an older kernel takes none.
    pub(crate) fn resync_args(&self) -> Value {
        if self.protocol >= Some((3, 14)) {
            json!({"nodes": false})
        } else {
            json!({})
        }
    }

    /// Refuses a kernel whose major version differs from the CLI's, with one
    /// line that says which side is older and what moves it (§10). A newer
    /// or older minor is fine.
    pub fn check_protocol(&self) -> Result<(), Fail> {
        let (major, minor) = cli_protocol();
        let Some((kernel_major, kernel_minor)) = self.protocol else {
            return Err(Fail::refused(refusal(
                "protocol_mismatch",
                "protocol",
                &format!(
                    "{}'s registry record names no protocol; this cardo CLI speaks {major}.{minor}",
                    self.mount
                ),
                &format!(
                    "move the kernel to protocol {major}: rebuild {} on a cardo at protocol {major} and start it again",
                    self.mount
                ),
            )));
        };
        if kernel_major == major {
            return Ok(());
        }
        let (message, fix) = if kernel_major < major {
            (
                format!(
                    "kernel {} speaks protocol {kernel_major}.{kernel_minor} and this cardo CLI speaks {major}.{minor}: the kernel is older",
                    self.mount
                ),
                format!(
                    "move the kernel: rebuild {} on a cardo at protocol {major} and start it again, or drive it with a CLI at protocol {kernel_major}",
                    self.mount
                ),
            )
        } else {
            (
                format!(
                    "kernel {} speaks protocol {kernel_major}.{kernel_minor} and this cardo CLI speaks {major}.{minor}: the CLI is older",
                    self.mount
                ),
                format!(
                    "move the CLI: install a cardo at protocol {kernel_major} (`just install` in its checkout)"
                ),
            )
        };
        Err(Fail::refused(json!({
            "code": "protocol_mismatch",
            "message": message,
            "details": {
                "kernel": {"major": kernel_major, "minor": kernel_minor},
                "cli": {"major": major, "minor": minor},
                "violations": [{"path": "protocol", "rule": "protocol_mismatch", "message": message, "fix": fix}],
            },
        })))
    }
}

/// The record for `mount` under `root`, live or not.
pub fn read(root: &Path, mount: &str) -> Option<Entry> {
    Entry::read(&record_path(root, mount))
}

/// Every readable record under `root`, by name.
pub fn list(root: &Path) -> Vec<Entry> {
    let Ok(entries) = std::fs::read_dir(kernels_dir(root)) else {
        return Vec::new();
    };
    let mut listed: Vec<Entry> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .filter_map(|path| Entry::read(&path))
        .collect();
    listed.sort_by(|a, b| a.mount.cmp(&b.mount));
    listed
}

/// Whether `pid` runs and some process holds the lock beside `socket`.
pub fn is_live(pid: u32, socket: &Path) -> bool {
    pid_runs(pid) && lock_held(socket)
}

use cardo_core::platform::pid_runs;

/// Whether some process holds the single-instance lock beside `socket`.
/// Probing takes the lock for an instant when it is free.
fn lock_held(socket: &Path) -> bool {
    let Ok(file) = OpenOptions::new().write(true).open(lock_path(socket)) else {
        return false;
    };
    matches!(File::try_lock(&file), Err(TryLockError::WouldBlock))
}

/// The exit-75 answer for a mount with no live kernel.
pub fn not_live(mount: &str, entry: Option<&Entry>) -> Fail {
    match entry {
        None => {
            let message = format!("no kernel has a registry record named {mount}");
            Fail::not_live(
                json!({"mount": mount, "live": false, "record": null}),
                refusal(
                    "mount_unknown",
                    "mount",
                    &message,
                    "name a live mount from `cardo ls`, or start the kernel",
                ),
            )
        }
        Some(entry) => {
            let message = format!(
                "{mount} is not live: its record reads {} and pid {} does not hold its lock",
                entry.state, entry.pid
            );
            Fail::not_live(
                json!({"mount": mount, "live": false, "state": entry.state,
                    "failure": entry.raw["failure"], "record": entry.raw}),
                refusal(
                    "mount_not_live",
                    "mount",
                    &message,
                    &format!("start {mount} again; `cardo {mount} status` shows why it stopped"),
                ),
            )
        }
    }
}
