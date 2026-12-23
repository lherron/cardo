//! The standard arguments and the paths they give
//! (`docs/cardo-lattice-v1.md` §9.1): `--socket`, `--root`, `--logs`,
//! `--instance`, `--started-by` and `--stop-on-stdin-eof`.

use crate::Failure;
use crate::record::{StartedBy, lock_path, record_path};
use cardo_core::platform;
use sha2::{Digest, Sha256};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// What a start was told by its standard arguments.
#[derive(Clone, Debug, Default)]
pub struct Args {
    /// Where the wire listens; `<root>/run/<app>/kernel.sock` by default.
    pub socket: Option<PathBuf>,
    /// The root every path hangs from; [`default_root`] when absent.
    pub root: Option<PathBuf>,
    /// The folder the log goes in; `<root>/logs/<app>` by default. Give each
    /// app its own: the file is named for the instance only.
    pub logs: Option<PathBuf>,
    /// The instance name, for an app that runs several (`<app>:<instance>`).
    pub instance: Option<String>,
    /// What `--started-by` said; `foreground` by default.
    pub started_by: StartedBy,
    /// Stop the process in order when its launcher closes stdin.
    pub stop_on_stdin_eof: bool,
}

/// The usage line for the standard arguments.
pub const STANDARD_USAGE: &str = "[--socket PATH] [--root DIR] [--logs DIR] [--instance NAME] [--started-by start|foreground] [--stop-on-stdin-eof]";

impl Args {
    /// Takes the standard arguments out of `argv` and answers the rest, in
    /// order, for the product's own parser.
    pub fn parse(argv: &[String]) -> Result<(Args, Vec<String>), String> {
        let mut args = Args::default();
        let mut rest = Vec::new();
        let mut words = argv.iter();
        while let Some(word) = words.next() {
            let mut value = |flag: &str| {
                words
                    .next()
                    .cloned()
                    .ok_or_else(|| format!("{flag} takes a value"))
            };
            match word.as_str() {
                "--socket" => args.socket = Some(PathBuf::from(value("--socket")?)),
                "--root" => args.root = Some(PathBuf::from(value("--root")?)),
                "--logs" => args.logs = Some(PathBuf::from(value("--logs")?)),
                "--instance" => {
                    let name = value("--instance")?;
                    check_instance(&name)?;
                    args.instance = Some(name);
                }
                "--started-by" => {
                    args.started_by = match value("--started-by")?.as_str() {
                        "start" => StartedBy::Start,
                        "foreground" => StartedBy::Foreground,
                        other => {
                            return Err(format!(
                                "--started-by is start or foreground, not {other:?}"
                            ));
                        }
                    }
                }
                "--stop-on-stdin-eof" => args.stop_on_stdin_eof = true,
                _ => rest.push(word.clone()),
            }
        }
        Ok((args, rest))
    }
}

/// An instance name is lowercase letters, digits, `-`, `_` and `.`, and
/// starts with a letter or digit. `default` names the unnamed instance's
/// state directory, so it is refused.
fn check_instance(name: &str) -> Result<(), String> {
    let mut chars = name.chars();
    let first_ok = chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    let rest_ok = chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "-_.".contains(c));
    if !first_ok || !rest_ok {
        return Err(format!(
            "--instance {name:?}: use lowercase letters, digits, '-', '_' and '.', starting with a letter or digit"
        ));
    }
    if name == "default" {
        return Err("--instance default is the unnamed instance; leave --instance out".into());
    }
    Ok(())
}

/// The instance name a path's file stem gives: lowercase ASCII, each run of
/// characters outside `[a-z0-9-_.]` one `-`, leading characters that are
/// not a letter or digit dropped and trailing `-` trimmed, so
/// `My Board.json` is `my-board`. A product that runs one instance per file
/// can name the instance with it: `--instance` accepts what it returns. A stem
/// that leaves nothing, or `default`, which names the unnamed instance, is an
/// error that says to pass `--instance`.
pub fn instance_from_path(path: &Path) -> Result<String, String> {
    let stem = path
        .file_stem()
        .map(|stem| stem.to_string_lossy())
        .unwrap_or_default();
    let mut name = String::with_capacity(stem.len());
    let mut replaced = false;
    for c in stem.chars().map(|c| c.to_ascii_lowercase()) {
        if c.is_ascii_lowercase() || c.is_ascii_digit() || "-_.".contains(c) {
            name.push(c);
            replaced = false;
        } else if !replaced {
            name.push('-');
            replaced = true;
        }
    }
    let name = name
        .trim_start_matches(|c: char| !c.is_ascii_alphanumeric())
        .trim_end_matches('-');
    if name.is_empty() {
        return Err(format!(
            "{:?} gives no instance name: its file stem has no letter or digit; pass --instance NAME",
            path.display().to_string()
        ));
    }
    if name == "default" {
        return Err(format!(
            "{:?} gives the instance name \"default\", which the unnamed instance has; pass --instance NAME",
            path.display().to_string()
        ));
    }
    Ok(name.to_owned())
}

/// Every path an instance uses, from one root (`docs/cardo-lattice-v1.md`
/// §9.1).
#[derive(Clone, Debug)]
pub struct Paths {
    /// The absolute directory every other default path is under.
    pub root: PathBuf,
    /// The root-relative socket, a short fallback, or an explicit `--socket`.
    pub socket: PathBuf,
    /// The single-instance lock beside the socket.
    pub lock: PathBuf,
    /// `run/cardo/kernels/<mount>.json`.
    pub record: PathBuf,
    /// `run/<app>/`.
    pub run: PathBuf,
    /// `state/<app>/<instance>/`, with `default` for the unnamed instance.
    pub state: PathBuf,
    /// `state/<app>/<instance>.db` (default for the unnamed instance).
    pub database: PathBuf,
    /// `state/<app>/<instance>/graphs/`: saved graphs.
    pub graphs: PathBuf,
    /// `logs/<app>/`, or an explicit `--logs`.
    pub logs: PathBuf,
    /// `kernel.log` in [`logs`](Self::logs), or `<instance>.log`.
    pub log: PathBuf,
}

impl Paths {
    /// Computes paths without creating directories. A long default socket
    /// gets its final name once the root exists.
    pub fn new(app: &str, args: &Args) -> Paths {
        let mut paths = Self::derive(app, args);
        if paths.needs_short_socket(args)
            && let Ok(root) = paths.root.canonicalize()
            && let Ok((_, socket)) = short_socket(&root, &mount(app, args.instance.as_deref()))
        {
            paths.set_socket(socket);
        }
        paths
    }

    pub(crate) fn for_start(app: &str, args: &Args) -> Result<Paths, Failure> {
        let mut paths = Self::derive(app, args);
        if paths.needs_short_socket(args) {
            let root = fs::create_dir_all(&paths.root)
                .and_then(|()| paths.root.canonicalize())
                .map_err(|error| {
                    Failure::new(
                        "bind_failed",
                        format!("resolve root {}: {error}", paths.root.display()),
                        "use a root that can be created and resolved",
                    )
                })?;
            let (dir, socket) = short_socket(&root, &mount(app, args.instance.as_deref()))
                .map_err(|e| Failure::new("bind_failed", e.to_string(), "pass --socket PATH"))?;
            prepare_short_dir(&dir).map_err(|error| {
                Failure::new(
                    "bind_failed",
                    format!(
                        "use short socket {} for {}: {error}",
                        socket.display(),
                        paths.socket.display()
                    ),
                    "pass --socket PATH",
                )
            })?;
            paths.set_socket(socket);
        }
        Ok(paths)
    }

    fn needs_short_socket(&self, args: &Args) -> bool {
        args.socket.is_none() && !socket_path_fits(&self.socket)
    }

    fn set_socket(&mut self, socket: PathBuf) {
        self.lock = lock_path(&socket);
        self.socket = socket;
    }

    fn derive(app: &str, args: &Args) -> Paths {
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
        let absolute = |path: &Path| {
            if path.is_absolute() {
                path.to_path_buf()
            } else {
                cwd.join(path)
            }
        };
        let root = args
            .root
            .as_deref()
            .map(absolute)
            .unwrap_or_else(default_root);
        let instance = args.instance.as_deref();
        let run = root.join("run").join(app);
        let socket = args.socket.as_deref().map(absolute).unwrap_or_else(|| {
            run.join(instance.map_or("kernel.sock".into(), |name| format!("{name}.sock")))
        });
        let state = root
            .join("state")
            .join(app)
            .join(instance.unwrap_or("default"));
        let logs = args
            .logs
            .as_deref()
            .map(absolute)
            .unwrap_or_else(|| root.join("logs").join(app));
        Paths {
            record: record_path(&root, &mount(app, instance)),
            lock: lock_path(&socket),
            log: logs.join(instance.map_or("kernel.log".into(), |name| format!("{name}.log"))),
            graphs: state.join("graphs"),
            database: root
                .join("state")
                .join(app)
                .join(format!("{}.db", instance.unwrap_or("default"))),
            root,
            socket,
            run,
            state,
            logs,
        }
    }
}

#[cfg(unix)]
fn uid() -> u32 {
    // SAFETY: geteuid takes no arguments and cannot fail.
    unsafe { libc::geteuid() }
}

/// Whether an AF_UNIX address holds `path`.
pub(crate) fn socket_path_fits(path: &Path) -> bool {
    path.as_os_str().as_encoded_bytes().len() < if cfg!(windows) { 108 } else { 104 }
}

pub(crate) fn short_socket(root: &Path, mount: &str) -> io::Result<(PathBuf, PathBuf)> {
    let mut hash = Sha256::new();
    hash.update(root.as_os_str().as_encoded_bytes());
    hash.update([0]);
    hash.update(mount.as_bytes());
    let hash = format!("{:x}", hash.finalize());
    #[cfg(windows)]
    let dir = platform::user_dir()?.join("sock");
    #[cfg(unix)]
    let dir = PathBuf::from(format!("/tmp/cardo-{}", uid()));
    let socket = dir.join(format!("{}.sock", &hash[..16]));
    Ok((dir, socket))
}

pub(crate) fn prepare_short_dir(dir: &Path) -> io::Result<()> {
    if let Some(parent) = dir.parent() {
        fs::create_dir_all(parent)?;
    }
    match platform::create_private_dir(dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let metadata = fs::symlink_metadata(dir)?;
            if metadata.is_dir() && platform::owned_by_me(dir)? {
                platform::restrict_to_owner(dir)
            } else {
                Err(io::Error::other(format!(
                    "{} must be a directory owned by the current user",
                    dir.display()
                )))
            }
        }
        Err(error) => Err(error),
    }
}

/// The root a start uses when it is given no `--root`: the `CARDO_ROOT`
/// environment variable, else [`platform_root`]. A product that declares
/// its own default with [`App::default_root`](crate::App::default_root)
/// puts it between the two.
pub fn default_root() -> PathBuf {
    env_root().unwrap_or_else(platform_root)
}

/// `CARDO_ROOT`, when it is set and not empty.
pub(crate) fn env_root() -> Option<PathBuf> {
    std::env::var_os("CARDO_ROOT")
        .filter(|root| !root.is_empty())
        .map(PathBuf::from)
}

/// The platform's per-user data directory for cardo: `$XDG_DATA_HOME/cardo`,
/// else `~/.local/share/cardo` on unix, and `%LOCALAPPDATA%\cardo` on Windows.
pub fn platform_root() -> PathBuf {
    #[cfg(windows)]
    {
        platform::user_dir().unwrap_or_else(|_| PathBuf::from("cardo"))
    }
    #[cfg(not(windows))]
    {
        if let Some(data) = std::env::var_os("XDG_DATA_HOME").filter(|d| !d.is_empty()) {
            return PathBuf::from(data).join("cardo");
        }
        let home = platform::home_dir().unwrap_or_else(|| PathBuf::from("/"));
        home.join(".local").join("share").join("cardo")
    }
}

/// The mount name: `<app>` for the unnamed instance, else `<app>:<instance>`.
pub fn mount(app: &str, instance: Option<&str>) -> String {
    match instance {
        Some(instance) => format!("{app}:{instance}"),
        None => app.to_string(),
    }
}
