use crate::failure::{Failure as Fail, refusal};
use crate::registry::{self, Entry};
use crate::wire::{self, Conn, Reply};
use crate::{Address, Fence, Session};
use cardo_core::{NodeScopedFence, ReadPredicate};
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// One row of [`mounts`]: an owner of a running kernel, or a registry record
/// that has no owner to list.
#[derive(Debug, Serialize)]
pub struct Mount {
    /// The address to call: `<mount>@<owner>`, or the mount alone when no
    /// owner is listed.
    pub address: String,
    /// The registry record's name.
    pub mount: String,
    /// The kernel's name, as recorded.
    pub app: Value,
    /// Whether the kernel is running.
    pub live: bool,
    /// The recorded state, such as `serving` or `failed`.
    pub state: String,
    /// The wire protocol it speaks, `MAJOR.MINOR`.
    pub protocol: String,
    /// Its process id.
    pub pid: u32,
    /// Seconds since it started. Absent for a kernel that isn't running; the
    /// inner `None` is a start time that can't be read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uptime_s: Option<Option<u64>>,
    #[serde(flatten)]
    /// The owner this row is for.
    pub owner: Option<MountOwner>,
    /// Why the owners could not be listed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Value>,
}

/// The owner and its open graphs at a live address.
#[derive(Debug, Serialize)]
pub struct MountOwner {
    /// The owner's name.
    pub owner: String,
    /// Whether requests that name no owner go to it.
    pub default: bool,
    /// The graphs it has open.
    pub graphs: Vec<String>,
}

impl Mount {
    fn from_entry(entry: &Entry, uptime_s: Option<Option<u64>>) -> Self {
        Self {
            address: entry.mount.clone(),
            mount: entry.mount.clone(),
            app: entry.raw["app"].clone(),
            live: entry.live,
            state: entry.state.clone(),
            protocol: entry.protocol_text(),
            pid: entry.pid,
            uptime_s,
            owner: None,
            error: None,
        }
    }
}

/// Lists the kernels running under `root`, one row per owner. `all` adds the
/// records of kernels that are not running.
pub fn mounts(root: &Path, all: bool) -> Vec<Mount> {
    let mut rows = Vec::new();
    for entry in registry::list(root) {
        if !entry.live {
            if all {
                rows.push(Mount::from_entry(&entry, None));
            }
            continue;
        }
        let uptime = Some(uptime(&entry));
        if let Err(Fail::Refused(error)) = entry.check_protocol() {
            let mut row = Mount::from_entry(&entry, uptime);
            row.error = Some(error.into_json());
            rows.push(row);
            continue;
        }
        match owners(&entry) {
            Ok((owners, default)) => {
                for (owner, graphs) in owners {
                    let mut row = Mount::from_entry(&entry, uptime);
                    row.address = format!("{}@{owner}", entry.mount);
                    row.owner = Some(MountOwner {
                        default: default.as_deref() == Some(owner.as_str()),
                        owner,
                        graphs,
                    });
                    rows.push(row);
                }
            }
            Err(error) => {
                let mut row = Mount::from_entry(&entry, uptime);
                row.error = Some(json!(error));
                rows.push(row);
            }
        }
    }
    rows
}

/// Each owner and the graphs it has open, and the kernel's default.
fn owners(entry: &Entry) -> Result<(Vec<(String, Vec<String>)>, Option<String>), String> {
    let mut conn = Conn::open(&entry.socket).map_err(|e| e.to_string())?;
    let mut ask = |op: &str, args: Value, owner: Option<&str>| -> Result<Value, String> {
        let reply = conn.call(op, args, owner).map_err(|lost| match lost {
            wire::Lost::NotSent(e) | wire::Lost::Unanswered(e) => e.to_string(),
        })?;
        wire::split(reply)
            .map(|reply| reply.result)
            .map_err(|error| error["code"].as_str().unwrap_or("refused").to_string())
    };
    let listed = ask("owner.list", json!({}), None)?;
    let default = listed["default"].as_str().map(str::to_string);
    let mut owners = Vec::new();
    for name in listed["owners"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|o| o["name"].as_str())
    {
        let graphs = ask("resync", entry.resync_args(), Some(name))
            .ok()
            .and_then(|r| r["graphs"].as_object().map(|g| g.keys().cloned().collect()))
            .unwrap_or_default();
        owners.push((name.to_string(), graphs));
    }
    Ok((owners, default))
}

fn uptime(entry: &Entry) -> Option<u64> {
    let started = parse_time(entry.raw["started_at"].as_str()?)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    Some(now.saturating_sub(started))
}

/// Seconds since the epoch of `YYYY-MM-DDTHH:MM:SS[.fff]Z`.
fn parse_time(text: &str) -> Option<u64> {
    let (date, time) = text.trim_end_matches('Z').split_once('T')?;
    let mut d = date.split('-').map(|p| p.parse::<i64>().ok());
    let (y, m, day) = (d.next()??, d.next()??, d.next()??);
    let mut t = time.split(':');
    let (h, min) = (
        t.next()?.parse::<i64>().ok()?,
        t.next()?.parse::<i64>().ok()?,
    );
    let s = t.next()?.split('.').next()?.parse::<i64>().ok()?;
    // Days from the civil date (Howard Hinnant's algorithm).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    u64::try_from(days * 86400 + h * 3600 + min * 60 + s).ok()
}

/// What [`card`] answers.
#[derive(Debug)]
pub enum Card {
    /// The `registry.discover` answer whose `card` member is the card.
    Discovery(Value),
    /// The kernel has several owners and the address names none: each owner,
    /// with the address to ask instead.
    Owners(Value),
}

impl Card {
    /// The card as text; `None` for a list of owners.
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Discovery(result) => result["card"]["text"].as_str(),
            Self::Owners(_) => None,
        }
    }

    /// The `registry.discover` result, or the list of owners.
    pub fn into_json(self) -> Value {
        match self {
            Self::Discovery(result) | Self::Owners(result) => result,
        }
    }
}

/// Reads a kernel's card: a short description of what it offers. `module`
/// limits it to one module.
pub fn card(root: &Path, address: &Address, module: Option<&str>) -> Result<Card, Fail> {
    session_card(&mut Session::open(root, address)?, module)
}

/// [`card`] on an open session.
pub fn session_card(s: &mut Session, module: Option<&str>) -> Result<Card, Fail> {
    // An unqualified multi-owner card enumerates destinations, even when
    // the kernel declares a default owner (`docs/cardo-lattice-v1.md` §5.4).
    if s.addr.owner.is_none() && module.is_none() {
        let listed = s.read("owner.list", json!({}), None)?.result;
        if listed["owners"].as_array().is_some_and(|o| o.len() > 1) {
            let rows: Vec<Value> = listed["owners"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|owner| {
                    let mut row = owner.clone();
                    row["address"] = json!(s.at(owner["name"].as_str()));
                    row
                })
                .collect();
            return Ok(Card::Owners(json!({"mount": s.addr.mount, "owners": rows})));
        }
    }
    let owner = s.addr.owner.clone();
    let args = match module {
        Some(module) => json!({"card": true, "module": module}),
        None => json!({"card": true}),
    };
    let result = s.read("registry.discover", args, owner.as_deref())?.result;
    Ok(Card::Discovery(result))
}

/// What [`describe`] answers: the whole `registry.discover` result.
#[derive(Debug)]
pub enum Declaration {
    /// The name is an operation.
    Operation(Value),
    /// The name is a node type.
    Type(Value),
}

impl Declaration {
    /// The whole `registry.discover` result.
    pub fn into_json(self) -> Value {
        match self {
            Self::Operation(result) | Self::Type(result) => result,
        }
    }
}

/// Looks up an operation or node type by name.
pub fn describe(root: &Path, address: &Address, name: &str) -> Result<Declaration, Fail> {
    session_describe(&mut Session::open(root, address)?, name)
}

/// [`describe`] on an open session.
pub fn session_describe(s: &mut Session, name: &str) -> Result<Declaration, Fail> {
    let owner = s.addr.owner.clone();
    let first = s.read(
        "registry.discover",
        json!({"operation": name}),
        owner.as_deref(),
    );
    match first {
        Ok(reply) => Ok(Declaration::Operation(reply.result)),
        Err(Fail::Refused(error)) if error.code() == "unknown_declaration" => {
            match s.read("registry.discover", json!({"type": name}), owner.as_deref()) {
                Ok(reply) => Ok(Declaration::Type(reply.result)),
                Err(Fail::Refused(type_error)) if type_error.code() == "unknown_declaration" => {
                    let message = format!(
                        "{name:?} is neither an operation nor a type of {}",
                        s.at(owner.as_deref())
                    );
                    let fixes: Vec<&str> = [&error, &type_error]
                        .iter()
                        .filter_map(|e| e.as_json()["details"]["violations"][0]["fix"].as_str())
                        .collect();
                    Err(Fail::refused(
                        json!({"code": "unknown_declaration", "message": message,
                        "details": {"violations": [{"path": "NAME", "rule": "unknown_declaration",
                            "message": message, "fix": fixes.join("; ")}]}}),
                    ))
                }
                Err(other) => Err(other),
            }
        }
        Err(other) => Err(other),
    }
}

/// What a graph read answers.
#[derive(Debug)]
pub struct GraphRead {
    /// The rows of a query, or the node of a get.
    pub result: Value,
    /// The fence to pass to a write that depends on this read.
    pub fence: Option<Fence>,
    /// The snapshot it read: `{owner, graph, session, revision}`.
    pub at: Value,
}

/// Runs `graph.query` on the addressed graph. `args` are its other arguments
/// (`type`, `where`, `fields`, `order`, `limit`, `after`).
pub fn query(root: &Path, address: &Address, args: Map<String, Value>) -> Result<GraphRead, Fail> {
    session_query(&mut Session::open(root, address)?, args)
}

/// [`query`] on an open session.
pub fn session_query(s: &mut Session, mut args: Map<String, Value>) -> Result<GraphRead, Fail> {
    let owner = s.owner()?;
    let graph = s.graph()?;
    args.insert("graph".into(), json!(graph));
    let result = s
        .read("graph.query", Value::Object(args), owner.as_deref())?
        .result;
    let wire = &result["fence"];
    let fence = Fence::whole(&s.addr.mount, owner.as_deref(), wire);
    let at = at_of(owner.as_deref(), wire);
    Ok(GraphRead { result, fence, at })
}

/// What a fence names, readable: `{owner, graph, session, revision}`.
fn at_of(owner: Option<&str>, wire: &Value) -> Value {
    json!({"owner": owner, "graph": wire["graph"], "session": wire["session"], "revision": wire["revision"]})
}

/// Reads one node by id. Its fence covers that node alone.
pub fn get(root: &Path, address: &Address, id: &str) -> Result<GraphRead, Fail> {
    session_get(&mut Session::open(root, address)?, id)
}

/// [`get`] on an open session.
pub fn session_get(s: &mut Session, id: &str) -> Result<GraphRead, Fail> {
    let owner = s.owner()?;
    let graph = s.graph()?;
    let inspect = s
        .read("graph.inspect", json!({"graph": graph}), owner.as_deref())?
        .result;
    let node = inspect["nodes"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|node| node["id"] == json!(id))
        .cloned();
    let Some(node) = node else {
        let message = format!("graph {graph} has no node {id}");
        return Err(Fail::refused(refusal(
            "node_missing",
            "ID",
            &message,
            &format!(
                "query the graph for the id you meant: `cardo {} query`",
                s.at(owner.as_deref())
            ),
        )));
    };
    let session = inspect["session"].as_str().unwrap_or_default().to_owned();
    let fence = match node["updated_revision"].as_u64() {
        Some(revision) => Fence::from_node(
            &s.addr.mount,
            owner.as_deref(),
            NodeScopedFence {
                graph_id: graph,
                session,
                reads: vec![ReadPredicate::Node {
                    id: id.into(),
                    revision,
                }],
            },
        ),
        // Preserve the lenient CLI form for a peer that omits the revision.
        None => Fence {
            mount: s.addr.mount.clone(),
            owner: owner.clone(),
            graph,
            session,
            revision: None,
            reads: Some(vec![
                json!({"kind": "node", "id": id, "revision": node["updated_revision"]}),
            ]),
        },
    };
    Ok(GraphRead {
        result: node,
        fence: Some(fence),
        at: at_of(owner.as_deref(), &inspect),
    })
}

/// Reads `kernel.status`. A kernel that isn't running is
/// [`Failure::NotLive`](crate::Failure::NotLive), with its recorded failure.
pub fn status(root: &Path, addr: &Address) -> Result<Value, Fail> {
    let entry = match registry::read(root, &addr.mount) {
        None => return Err(registry::not_live(&addr.mount, None)),
        Some(entry) => entry,
    };
    if !entry.live {
        let failure = &entry.raw["failure"];
        let error = if failure.is_object() {
            let message = format!(
                "{} is not live; its last start {} at {}: {}",
                addr.mount,
                entry.state,
                failure["at"].as_str().unwrap_or("?"),
                failure["message"].as_str().unwrap_or("")
            );
            json!({"code": failure["code"], "message": message, "details": {"violations": [{
                "path": "mount", "rule": failure["code"], "message": message,
                "fix": failure["fix"]}]}})
        } else {
            let message = match entry.state.as_str() {
                "starting" => format!(
                    "{} is not live: its record still reads starting and pid {} is gone, so the start died without reporting",
                    addr.mount, entry.pid
                ),
                state => format!("{} is not live: its record reads {state}", addr.mount),
            };
            refusal(
                "mount_not_live",
                "mount",
                &message,
                &format!(
                    "read its stderr in {}, then start {} again",
                    failure_log(&entry),
                    addr.mount
                ),
            )
        };
        return Err(Fail::not_live(
            json!({"mount": addr.mount, "live": false, "state": entry.state,
                "failure": entry.raw["failure"], "record": entry.raw}),
            error,
        ));
    }
    let mut s = Session::open(root, addr)?;
    let mut result = s.read("kernel.status", json!({}), None)?.result;
    result["live"] = json!(true);
    Ok(result)
}

fn failure_log(entry: &Entry) -> String {
    entry.raw["failure"]["log"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| log_path(&entry_root(entry), entry).display().to_string())
}

/// The root a record lives under: `<root>/run/cardo/kernels/<mount>.json`.
fn entry_root(entry: &Entry) -> std::path::PathBuf {
    entry
        .path
        .ancestors()
        .nth(4)
        .map(Path::to_path_buf)
        .unwrap_or_default()
}

const POLL: Duration = Duration::from_millis(100);

/// The kernel log a record names. A record with no `log` gives the default
/// place under `root`, as `cardo_app::Paths` has it.
pub fn log_path(root: &Path, entry: &Entry) -> PathBuf {
    if let Some(log) = entry.raw["log"].as_str() {
        return PathBuf::from(log);
    }
    paths(
        root,
        entry.raw["app"].as_str().unwrap_or(&entry.mount),
        entry.raw["instance"].as_str(),
    )
    .log
}

/// The paths a kernel uses under `root`.
pub fn paths(root: &Path, app: &str, instance: Option<&str>) -> cardo_app::Paths {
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
pub fn stop_kernel(root: &Path, addr: &Address, deadline: Instant) -> Result<Entry, Fail> {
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

/// A kernel that [`stop`] stopped.
#[derive(Debug, Serialize)]
pub struct Stopped {
    /// The mount it held.
    pub mount: String,
    /// Always true: a kernel that did not stop in time is a timeout.
    pub stopped: bool,
    /// The process id it had.
    pub pid: u32,
    /// The owner's incarnation, as the registry record gave it.
    pub incarnation: Value,
}

/// Asks a kernel to stop and waits for it to release its lock.
pub fn stop(root: &Path, address: &Address, timeout: Duration) -> Result<Stopped, Fail> {
    let entry = stop_kernel(root, address, Instant::now() + timeout)?;
    Ok(Stopped {
        mount: address.mount.clone(),
        stopped: true,
        pid: entry.pid,
        incarnation: entry.raw["incarnation"].clone(),
    })
}

/// What [`call`] answers.
#[derive(Debug)]
pub struct CallResult {
    /// The owner the call was sent to.
    pub owner: Option<String>,
    /// The kernel's reply.
    pub reply: Reply,
}

/// Calls any operation the kernel declares, by name. A graph operation that
/// writes needs `fence`, from a read of that graph; the graph comes from
/// `args`, the address or the fence.
pub fn call(
    root: &Path,
    address: &Address,
    name: &str,
    args: Map<String, Value>,
    fence: Option<&Fence>,
) -> Result<CallResult, Fail> {
    let mut session = Session::open(root, address)?;
    let call = prepare_call(&mut session, name, &args, fence.is_some())?;
    execute_call(&mut session, args, fence, call)
}

/// A call checked against the operation's declaration, ready to send.
pub struct PreparedCall<'a> {
    name: &'a str,
    owner: Option<String>,
    declaration: Value,
}

impl PreparedCall<'_> {
    /// The declared output schema.
    pub fn output(&self) -> &Value {
        &self.declaration["output"]
    }
}

/// Reads the operation's declaration and checks the call against it, sending
/// nothing else. The CLI decodes its fence token between this and
/// [`execute_call`].
pub fn prepare_call<'a>(
    s: &mut Session,
    name: &'a str,
    args: &Map<String, Value>,
    fenced: bool,
) -> Result<PreparedCall<'a>, Fail> {
    let owner = s.owner()?;
    let declaration = s
        .read(
            "registry.discover",
            json!({"operation": name}),
            owner.as_deref(),
        )?
        .result;
    let declaration = declaration["operation"].clone();
    if let Some(wait) = wire::hold_wait(&declaration) {
        s.conn.set_wait(wait);
    }
    s.check_target_input(&declaration)?;
    s.check_lifecycle(
        name,
        args,
        fenced
            || args.contains_key("fence")
            || (!Session::target_input(&declaration) && args.contains_key("target")),
    )?;
    Ok(PreparedCall {
        name,
        owner,
        declaration,
    })
}

/// Sends a prepared call.
pub fn execute_call(
    s: &mut Session,
    mut args: Map<String, Value>,
    fence: Option<&Fence>,
    call: PreparedCall<'_>,
) -> Result<CallResult, Fail> {
    let PreparedCall {
        name,
        owner,
        declaration,
    } = call;
    let mut target = None;
    let graph_op = declaration["fences_on"] == "graph";
    if graph_op {
        let graph = args
            .get("graph")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| s.addr.graph.clone())
            .or_else(|| fence.map(|f| f.graph.clone()))
            .or_else(|| {
                args.get("target")
                    .filter(|_| !Session::target_input(&declaration))
                    .and_then(|target| target["fence"]["graph"].as_str())
                    .map(str::to_owned)
            });
        let graph = match graph {
            Some(g) => g,
            None => s.graph()?,
        };
        if let Some(fence) = fence {
            fence.check(&s.addr.mount, owner.as_deref(), &graph)?;
            if s.envelope_fence() {
                target = Some(fence.target());
            } else {
                args.insert("target".into(), fence.target());
            }
        }
        args.insert("graph".into(), json!(graph));
    } else if fence.is_some() {
        return Err(Fail::Usage(format!("{name} does not take a graph fence")));
    }
    let reply = s.call_target(
        name,
        Value::Object(args),
        owner.as_deref(),
        declaration["effect"] != "read",
        target,
    )?;
    Ok(CallResult { owner, reply })
}
