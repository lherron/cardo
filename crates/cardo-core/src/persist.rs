//! Persistence (spec §8.1, §8.2): the generic native graph codec (file key `cardo_doms`) and the
//! one durable write routine behind both durability modes.
//!
//! - Per-commit: attach a `FileStore` to the `Graph`; every commit, undo
//!   and redo writes before the swap, and a failed write refuses it.
//! - Explicit save: `save` on demand.
//!
//! A saved file restores its revision: `load` returns the `GraphData`, and
//! `Graph::open`/`load` validates it, starts a new session and keeps the
//! graph id. Unavailable nodes load, and save again byte for byte.

use crate::Refusal;
use crate::graph_data::{GraphData, Link, Node};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
use serde_json::{Map, Number, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// The version of the generic envelope below, owned by cardo.
const CODEC_VERSION: u64 = 1;

/// A kernel's file format: the only thing a kernel contributes to the codec.
/// A file whose identity or version differs is refused.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Format {
    /// The name of the format, such as `notes`. A file naming another is refused.
    pub identity: String,
    /// The kernel's own format version. A file with any other version is refused.
    pub version: u64,
}

impl Format {
    /// A format with this identity and version.
    pub fn new(identity: impl Into<String>, version: u64) -> Self {
        Self {
            identity: identity.into(),
            version,
        }
    }
}

#[derive(Serialize)]
struct FileOut<'a> {
    cardo_doms: u64,
    format: &'a str,
    format_version: u64,
    #[serde(rename = "document_id")]
    graph_id: &'a str,
    revision: u64,
    nodes: Vec<&'a Node>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileIn {
    cardo_doms: u64,
    format: String,
    format_version: u64,
    #[serde(rename = "document_id")]
    graph_id: String,
    revision: u64,
    nodes: Vec<NodeIn>,
}

/// `Node`'s wire form with its two JSON layers kept as text, so they can be
/// parsed exactly (see `exact`).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeIn {
    id: String,
    #[serde(rename = "type")]
    type_name: String,
    schema_version: u64,
    provider: String,
    created_revision: u64,
    updated_revision: u64,
    #[serde(default)]
    hierarchies: BTreeMap<String, Link>,
    domain_attributes: Box<RawValue>,
    payload: Box<RawValue>,
}

/// Encode a graph: nodes in id order, pretty JSON, trailing newline.
/// Session state (issued ids) is not saved.
pub fn encode(graph_data: &GraphData, format: &Format) -> Vec<u8> {
    let file = FileOut {
        cardo_doms: CODEC_VERSION,
        format: &format.identity,
        format_version: format.version,
        graph_id: graph_data.graph_id(),
        revision: graph_data.revision(),
        nodes: graph_data
            .nodes()
            .values()
            .map(|node| node.as_ref())
            .collect(),
    };
    let mut bytes = serde_json::to_vec_pretty(&file).expect("doms is plain JSON");
    bytes.push(b'\n');
    bytes
}

/// Decode a file of the declared format. Structural and codec errors refuse;
/// node types are not consulted, so an unavailable type never does.
pub fn decode(bytes: &[u8], format: &Format) -> Result<GraphData, Refusal> {
    let file: FileIn =
        serde_json::from_slice(bytes).map_err(|e| persistence("codec_invalid", e.to_string()))?;
    if file.cardo_doms != CODEC_VERSION {
        return Err(persistence(
            "format_unsupported",
            format!("cardo_doms {} is not {CODEC_VERSION}", file.cardo_doms),
        ));
    }
    if file.format != format.identity || file.format_version != format.version {
        return Err(persistence(
            "format_unsupported",
            format!(
                "{:?} version {} is not the declared {:?} version {}",
                file.format, file.format_version, format.identity, format.version
            ),
        ));
    }
    let nodes = file
        .nodes
        .into_iter()
        .map(|raw| {
            let mut node = Node::new(
                raw.id,
                raw.type_name,
                raw.schema_version,
                raw.provider,
                exact(&raw.payload)?,
            );
            node.created_revision = raw.created_revision;
            node.updated_revision = raw.updated_revision;
            node.hierarchies = raw.hierarchies;
            node.domain_attributes = exact(&raw.domain_attributes)?;
            Ok(node)
        })
        .collect::<Result<Vec<_>, serde_json::Error>>()
        .map_err(|e| persistence("codec_invalid", e.to_string()))?;
    GraphData::from_nodes(file.graph_id, file.revision, nodes)
}

/// Explicit save: encode and run the durable write routine.
pub fn save(graph_data: &GraphData, path: &Path, format: &Format) -> Result<(), Refusal> {
    save_staged(graph_data, path, format).map_err(|failure| failure.refusal)
}

/// A failed explicit save, and whether it failed after the rename, when
/// the destination may already hold the new bytes (spec §8.1).
#[derive(Debug)]
pub struct SaveFailure {
    /// The refusal to report.
    pub refusal: Refusal,
    /// Whether the rename had already happened, so the destination may hold the new
    /// bytes.
    pub after_rename: bool,
}

/// `save`, telling a failure before the rename (destination unchanged)
/// from one after it (destination bytes uncertain).
pub fn save_staged(
    graph_data: &GraphData,
    path: &Path,
    format: &Format,
) -> Result<(), SaveFailure> {
    let mut renamed = false;
    let written = write_durable_observed(path, &encode(graph_data, format), &mut |step| {
        renamed |= step == DurableStep::Renamed;
    });
    written.map_err(|e| SaveFailure {
        refusal: write_failed(path, e),
        after_rename: renamed,
    })
}

/// Read and decode a saved graph. Temporary files are never read.
pub fn load(path: &Path, format: &Format) -> Result<GraphData, Refusal> {
    let bytes = fs::read(path)
        .map_err(|e| persistence("load_read_failed", format!("{}: {e}", path.display())))?;
    decode(&bytes, format)
}

/// Per-commit durability: a `CommitStore` that saves every next state with
/// the durable write routine before the Graph swaps it in.
pub struct FileStore {
    path: PathBuf,
    format: Format,
    observer: Option<Box<dyn FnMut(DurableStep) + Send>>,
}

impl FileStore {
    /// A store that replaces the file at `path` on every write.
    pub fn new(path: impl Into<PathBuf>, format: Format) -> Self {
        Self {
            path: path.into(),
            format,
            observer: None,
        }
    }
    /// The file this store writes.
    pub fn path(&self) -> &Path {
        &self.path
    }
    /// Crash tests only: called at each step of the durable write routine.
    #[doc(hidden)]
    pub fn observed(mut self, observer: Box<dyn FnMut(DurableStep) + Send>) -> Self {
        self.observer = Some(observer);
        self
    }
}

impl crate::CommitStore for FileStore {
    fn write(&mut self, next: &GraphData) -> Result<(), Refusal> {
        let bytes = encode(next, &self.format);
        let mut renamed = false;
        write_durable_observed(&self.path, &bytes, &mut |step| {
            renamed |= step == DurableStep::Renamed;
            if let Some(observer) = &mut self.observer {
                observer(step);
            }
        })
        .map_err(|e| match write_failed(&self.path, e) {
            Refusal::Persistence { message, .. } if renamed => {
                persistence(STORE_WRITE_UNCERTAIN, message)
            }
            refusal => refusal,
        })
    }
}

/// Crash points of a durable write. Windows acknowledges at Renamed after flushing
/// the temporary file. This covers process crashes and excludes power loss.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DurableStep {
    /// The temporary file is written and fully synced; not yet renamed.
    TempSynced,
    /// Renamed over the destination; the directory is not yet synced.
    Renamed,
    /// Unix only. The directory is synced; not yet acknowledged.
    DirectorySynced,
}

/// The one durable write routine (spec §8.1). Write a temporary file in the
/// destination directory, full-sync it (`File::sync_all` is `F_FULLFSYNC` on
/// Apple platforms), rename it over the destination, sync the directory on Unix, and
/// only then return. A failure before the rename leaves the destination
/// unchanged and removes the temporary file.
pub fn write_durable(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_durable_observed(path, bytes, &mut |_| {})
}

#[doc(hidden)]
pub fn write_durable_observed(
    path: &Path,
    bytes: &[u8],
    observe: &mut dyn FnMut(DurableStep),
) -> io::Result<()> {
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "destination has no file name")
    })?;
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let prefix = format!(".{}.cardo-tmp.", name.to_string_lossy());
    remove_stale_temps(dir, &prefix);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let temp = dir.join(format!("{prefix}{}.{nanos:x}", std::process::id()));
    let staged = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp)
        .and_then(|mut file| {
            file.write_all(bytes)?;
            file.sync_all()
        })
        .and_then(|()| {
            observe(DurableStep::TempSynced);
            fs::rename(&temp, path)
        });
    if let Err(error) = staged {
        let _ = fs::remove_file(&temp);
        return Err(error);
    }
    observe(DurableStep::Renamed);
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()?;
        observe(DurableStep::DirectorySynced);
    }
    Ok(())
}

/// Temporary files left by a crashed write. Each graph has one owner
/// thread (§7.1), so no live write to this destination can own one.
fn remove_stale_temps(dir: &Path, prefix: &str) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_name().to_string_lossy().starts_with(prefix) {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// The rule of a per-commit write that failed after the rename: the file may
/// already hold the refused revision. The wire reports it as
/// `store_write_failed` with `effect: "unknown"`.
pub const STORE_WRITE_UNCERTAIN: &str = "store_write_uncertain";

fn persistence(rule: &'static str, message: String) -> Refusal {
    Refusal::Persistence { rule, message }
}

fn write_failed(path: &Path, error: io::Error) -> Refusal {
    persistence("store_write_failed", format!("{}: {error}", path.display()))
}

/// Parse a JSON layer with exact numbers. serde_json's default float parse is
/// best-effort (the workspace deliberately omits `float_roundtrip`),
/// and about one computed f64 in ten would change text on every load and
/// save. Do not replace this with `serde_json::from_str`: unavailable layers
/// must save verbatim (§8.2). Numbers go through std's correct parser.
fn exact(raw: &RawValue) -> Result<Value, serde_json::Error> {
    let text = raw.get();
    match text.as_bytes().first() {
        Some(b'{' | b'[') => serde_json::from_str::<Exact>(text).map(|exact| exact.0),
        Some(b'-' | b'0'..=b'9') => number(text),
        _ => serde_json::from_str(text),
    }
}

fn number(text: &str) -> Result<Value, serde_json::Error> {
    if !text.contains(['.', 'e', 'E']) {
        if let Ok(value) = text.parse::<u64>() {
            return Ok(value.into());
        }
        if let Ok(value) = text.parse::<i64>() {
            return Ok(value.into());
        }
    }
    text.parse::<f64>()
        .ok()
        .and_then(Number::from_f64)
        .map(Value::Number)
        .ok_or_else(|| de::Error::custom(format!("number out of range: {text}")))
}

/// A container whose members are read as raw text and parsed by `exact`.
struct Exact(Value);

impl<'de> Deserialize<'de> for Exact {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(ExactVisitor).map(Exact)
    }
}

struct ExactVisitor;

struct ExactMember;

impl<'de> DeserializeSeed<'de> for ExactMember {
    type Value = Value;
    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        exact(&raw).map_err(de::Error::custom)
    }
}

impl<'de> Visitor<'de> for ExactVisitor {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON object or array")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut object = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            object.insert(key, map.next_value_seed(ExactMember)?);
        }
        Ok(Value::Object(object))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut array = Vec::new();
        while let Some(value) = seq.next_element_seed(ExactMember)? {
            array.push(value);
        }
        Ok(Value::Array(array))
    }
}

/// A cooperating open/move lock outside the saved file (which is replaced
/// atomically on every save). Hold the returned file for the whole use.
/// `locks` is the directory of lock files, the user's shared one by default:
/// two callers exclude each other only when they use the same directory.
pub fn lock_graph_file(path: &Path, locks: Option<&Path>) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    lock_path(path, locks)
}

/// `lock_graph_file` for a save destination: its directory must exist,
/// as the write would need it to, and is never created.
pub fn lock_destination(path: &Path, locks: Option<&Path>) -> io::Result<File> {
    let parent = normalize_path(path)
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_default();
    if !parent.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{}: no such directory", parent.display()),
        ));
    }
    lock_path(path, locks)
}

/// The lock for a graph file is `<lock dir>/<fnv-1a 64 of its normalized
/// path>.lock`. The default directory is the user's, so every process of the
/// user (any kernel, any root, the CLI) finds the same lock for the same file
/// and nothing is left beside it. The lock file outlives the lock, and [`sweep_locks`] removes ones
/// nobody holds once they are a week old. A lock is taken only when the path
/// still names the file that was locked: a sweep may unlink a file between
/// another process's open and its lock, and that process then retries on a
/// fresh file rather than holding an orphaned inode. Without HOME the lock
/// falls back to `<path>.lock`; a process with HOME and one without do not
/// exclude each other (unsupported).
fn lock_path(path: &Path, locks: Option<&Path>) -> io::Result<File> {
    let identity = normalize_path(path);
    let dir = match locks {
        Some(dir) => Some(dir.to_path_buf()),
        #[cfg(unix)]
        None => crate::platform::user_dir()
            .ok()
            .map(|dir| dir.join("locks")),
        #[cfg(windows)]
        None => Some(crate::platform::user_dir()?.join("locks")),
    };
    let lock = match dir {
        Some(dir) => {
            fs::create_dir_all(&dir)?;
            sweep_locks_daily(&dir);
            dir.join(format!(
                "{:016x}.lock",
                fnv1a64(identity.as_os_str().as_encoded_bytes())
            ))
        }
        None => {
            let mut name = identity.into_os_string();
            name.push(".lock");
            PathBuf::from(name)
        }
    };
    loop {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock)?;
        file.try_lock().map_err(io::Error::other)?;
        if same_file(&file, &lock)? {
            return Ok(file);
        }
    }
}

/// Whether `path` still names the open `file`.
fn same_file(file: &File, path: &Path) -> io::Result<bool> {
    let held = crate::platform::file_identity(file)?;
    match crate::platform::path_identity(path) {
        Ok(named) => Ok(held == named),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Removes the `.lock` files in `dir` that nobody holds and that were last
/// modified more than `older_than` ago, and returns how many it removed. Each
/// is unlinked while this process holds it, so a holder never loses its
/// lock. A process that opened it just before finds that the path no longer
/// names its file, and locks a fresh one.
pub fn sweep_locks(dir: &Path, older_than: std::time::Duration) -> usize {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let now = std::time::SystemTime::now();
    let mut removed = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "lock") {
            continue;
        }
        let old = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|at| now.duration_since(at).ok())
            .is_some_and(|age| age > older_than);
        if !old {
            continue;
        }
        let Ok(file) = OpenOptions::new().read(true).write(true).open(&path) else {
            continue;
        };
        if file.try_lock().is_ok()
            && same_file(&file, &path).unwrap_or(false)
            && fs::remove_file(&path).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

/// At most once a day per user, on a thread of its own so no start waits
/// for it: a week-old lock nobody holds is removed. `.swept`'s mtime marks
/// the last sweep.
fn sweep_locks_daily(dir: &Path) {
    const DAY: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);
    static STARTED: std::sync::Once = std::sync::Once::new();
    let marker = dir.join(".swept");
    let due = fs::metadata(&marker)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|at| std::time::SystemTime::now().duration_since(at).ok())
        .is_none_or(|age| age > DAY);
    if !due {
        return;
    }
    STARTED.call_once(|| {
        let dir = dir.to_path_buf();
        let _ = File::create(&marker);
        let _ = std::thread::Builder::new()
            .name("cardo-lock-sweep".into())
            .spawn(move || sweep_locks(&dir, 7 * DAY));
    });
}

/// A defined hash, so builds on any Rust version name the same lock.
fn fnv1a64(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// An absolute path with symlinks resolved through its deepest existing
/// ancestor, so a graph has one identity however it is spelled (a /tmp
/// alias, a symlinked folder) even before its file exists.
pub fn normalize_path(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|dir| dir.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    let mut missing = Vec::new();
    let mut existing = absolute.as_path();
    loop {
        if let Ok(resolved) = existing.canonicalize() {
            return missing.iter().rev().fold(resolved, |p, name| p.join(name));
        }
        match (existing.parent(), existing.file_name()) {
            (Some(parent), Some(name)) => {
                missing.push(name);
                existing = parent;
            }
            _ => return absolute,
        }
    }
}
