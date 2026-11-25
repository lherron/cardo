//! Protocol 3 of the cardo wire (`docs/cardo-wire-v3.md`).
//!
//! Binds a JSON Lines Unix socket over a single owner or a routed inventory.
//! Each request names its owner independently. The transport dispatches to
//! the runtime owner and renders its result in the protocol's vocabulary.

pub mod card;
mod names;
pub(crate) mod transport;

pub use transport::{
    ConnectionId, OwnerInfo, OwnerRouter, Refusal, RoutedHandle, WireServer, WireStop,
    in_process_built_in,
};

use crate::ledger;
use crate::perf;
use crate::service::KernelClient;
use cardo_core::OperationDeclaration;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use transport::{
    Endpoint, HeldCall, HeldCalls, RequestLog, Socket, lock, refusal, refused, write_line,
};

/// The protocol this module speaks, as discovery reports it.
pub const PROTOCOL: (u64, u64) = (3, 11);

/// Identity assigned by the host that started a module process.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct ModuleIdentity {
    #[serde(rename = "module")]
    pub name: String,
    pub metadata: Map<String, Value>,
}

pub type CredentialResolver = Arc<dyn Fn(&str) -> Option<ModuleIdentity> + Send + Sync>;

/// The protocol 3 envelope without its credential, before admission.
pub struct CallerRequest<'a> {
    pub envelope: &'a Value,
    pub connection: ConnectionId,
    pub module: Option<&'a ModuleIdentity>,
}

/// Host-owned admission, with no interpretation of the returned JSON.
pub type Caller = Arc<dyn Fn(&CallerRequest<'_>) -> Option<Value> + Send + Sync>;

/// The owners one protocol 3 socket serves.
pub struct Owners {
    kind: Kind,
    credentials: Option<CredentialResolver>,
    /// Names retired by the host and not yet listed again.
    retired: Mutex<BTreeSet<String>>,
    /// Retirements per name: a stream bound to an owner ends when its count moves.
    retirements: Mutex<BTreeMap<String, u64>>,
    /// The discoveries this wire has answered, per owner and retirement
    /// epoch, by generation: what `registry.discover {since}` diffs against.
    seen: Mutex<BTreeMap<(Option<String>, u64), BTreeMap<u64, Value>>>,
    admission: Mutex<BTreeMap<String, Arc<Mutex<Option<AdmissionVersion>>>>>,
    next: AtomicU64,
}

/// How many past generations `{since}` can diff against, per owner.
const SEEN_GENERATIONS: usize = 16;

enum Kind {
    One(String),
    Routed {
        router: Box<dyn OwnerRouter>,
        operations: Vec<OperationDeclaration>,
    },
}

/// Serves one owner, addressed as `owner`, on protocol 3. A request with no
/// `owner` reaches it.
pub fn bind(client: KernelClient, owner: &str, socket: &Path) -> io::Result<WireServer> {
    bind_with_credentials(client, owner, socket, None)
}

/// Binds a single owner with a resolver for credentials it issues locally.
pub fn bind_with_credentials(
    client: KernelClient,
    owner: &str,
    socket: &Path,
    credentials: Option<CredentialResolver>,
) -> io::Result<WireServer> {
    if owner.is_empty() {
        return Err(io::Error::other("an owner name is non-empty"));
    }
    transport::socket_server(
        Some(client),
        Arc::new(Owners::new(Kind::One(owner.into()), credentials)),
        socket,
    )
}

/// The first name part of every operation the base provider serves, in
/// its wire spelling, and `owner` (`owner.list`): interface names a module
/// may not define (lattice §3.5.1).
pub fn built_in_interfaces() -> BTreeSet<String> {
    let names = crate::core_adapter::discovery::built_in_names();
    names
        .iter()
        .map(|name| names::op_out(name).into_owned())
        .chain(names.iter().cloned())
        .chain(["owner.list".to_owned()])
        .filter_map(|name| name.split('.').next().map(str::to_owned))
        .collect()
}

/// Serves a router's owners on protocol 3. Host operations that collide
/// with a built-in or with each other, or that hold, refuse at bind.
pub fn bind_routed(router: impl OwnerRouter + 'static, socket: &Path) -> io::Result<WireServer> {
    bind_routed_with_credentials(router, socket, None)
}

/// Binds routed owners with a resolver for credentials issued by the host.
pub fn bind_routed_with_credentials(
    router: impl OwnerRouter + 'static,
    socket: &Path,
    credentials: Option<CredentialResolver>,
) -> io::Result<WireServer> {
    let operations = router.host_operations();
    let mut names: BTreeSet<String> = crate::core_adapter::discovery::built_in_names()
        .iter()
        .map(|name| names::op_out(name).into_owned())
        .collect();
    names.insert("owner.list".into());
    for op in &operations {
        if op.holds {
            return Err(io::Error::other(format!("holds_host: {}", op.name)));
        }
        if !names.insert(op.name.clone()) {
            return Err(io::Error::other(format!(
                "duplicate_operation: {}",
                op.name
            )));
        }
    }
    transport::socket_server(
        None,
        Arc::new(Owners::new(
            Kind::Routed {
                router: Box::new(router),
                operations,
            },
            credentials,
        )),
        socket,
    )
}

/// A protocol 3 write-at-current route sees the graph named by this request.
pub type Current = Arc<dyn Fn(&str, Option<&str>) -> Option<String> + Send + Sync>;

impl Owners {
    fn new(kind: Kind, credentials: Option<CredentialResolver>) -> Self {
        Self {
            kind,
            credentials,
            retired: Mutex::default(),
            retirements: Mutex::default(),
            seen: Mutex::default(),
            admission: Mutex::default(),
            next: AtomicU64::new(1),
        }
    }

    pub(crate) fn routed(&self) -> bool {
        matches!(self.kind, Kind::Routed { .. })
    }

    /// Ends the streams bound to `name`; requests naming it refuse
    /// `owner_unknown` until the router lists it again.
    pub(crate) fn retire(&self, name: &str) {
        lock(&self.retired).insert(name.into());
        *lock(&self.retirements).entry(name.into()).or_default() += 1;
        lock(&self.admission).remove(name);
    }

    fn epoch(&self, name: &str) -> u64 {
        lock(&self.retirements).get(name).copied().unwrap_or(0)
    }

    /// Every listed owner. Listing a retired name again announces a new owner.
    fn inventory(&self) -> Vec<OwnerInfo> {
        match &self.kind {
            Kind::One(name) => vec![OwnerInfo {
                name: name.clone(),
                started: true,
                attached: None,
            }],
            Kind::Routed { router, .. } => {
                let owners = router.list();
                lock(&self.retired).retain(|name| !owners.iter().any(|o| &o.name == name));
                owners
            }
        }
    }

    fn live(&self) -> Vec<String> {
        self.inventory()
            .into_iter()
            .map(|owner| owner.name)
            .collect()
    }

    fn default(&self) -> Option<String> {
        match &self.kind {
            Kind::One(name) => Some(name.clone()),
            Kind::Routed { router, .. } => {
                self.inventory();
                router
                    .default()
                    .filter(|name| !lock(&self.retired).contains(name))
            }
        }
    }

    /// The owner a request reaches: the one it names, else the default.
    fn resolve(
        &self,
        owner: Option<&str>,
        conn: ConnectionId,
        single: Option<&Endpoint>,
    ) -> Result<(String, Endpoint), Refusal> {
        let live = self.live();
        let Some(name) = owner.map(str::to_owned).or_else(|| self.default()) else {
            return Err(owner_refusal("owner_required", &live));
        };
        if !live.contains(&name) {
            return Err(owner_refusal("owner_unknown", &live));
        }
        match (&self.kind, single) {
            (Kind::One(_), Some(endpoint)) => Ok((name, endpoint.clone())),
            (Kind::Routed { router, .. }, _) => {
                let client = router.select(&name, None, conn)?;
                Ok((
                    name.clone(),
                    Endpoint {
                        client,
                        current: None,
                        ledger: router.ledger_sources(&name),
                    },
                ))
            }
            (Kind::One(_), None) => Err(refusal(
                "owner_unavailable",
                "the kernel's owner is not accepting work",
                json!({}),
            )),
        }
    }

    fn host_op(&self, op: &str) -> bool {
        match &self.kind {
            Kind::Routed { operations, .. } => operations.iter().any(|d| d.name == op),
            Kind::One(_) => false,
        }
    }

    fn admission(
        &self,
        name: &str,
        endpoint: &Endpoint,
        op: Option<&str>,
    ) -> Result<Arc<AdmissionIndex>, Refusal> {
        let slot = lock(&self.admission)
            .entry(name.into())
            .or_default()
            .clone();
        let mut slot = lock(&slot);
        let client = &endpoint.client;
        let incarnation = client.host_incarnation();
        // Read the registry on the same owner loop that serves discovery.
        // Adapters without an inspectable registry keep the discovery path.
        let generation = client
            .inspect_registry()
            .ok()
            .flatten()
            .map(|registry| registry.generation());
        if let Some(cached) = slot.as_ref()
            && cached.incarnation == incarnation
            && Some(cached.generation) == generation
        {
            if let Some(op) = op
                && !cached.index.wire.contains_key(op)
                && cached.index.has_pending_programs
            {
                // A host can change its pending programs outside the registry
                // transaction. Read the current refusal on this cold path.
                let catalog = self.catalog(endpoint)?;
                if catalog["generation"].as_u64() == generation {
                    return Err(cached.index.missing(op, &catalog));
                }
                let index = Arc::new(AdmissionIndex::new(&catalog));
                index.admit(Some(op), &catalog)?;
                return Ok(index);
            }
            cached.index.admit(op, &Value::Null)?;
            return Ok(cached.index.clone());
        }

        let catalog = self.catalog(endpoint)?;
        let index = Arc::new(AdmissionIndex::new(&catalog));
        if let Some(generation) = generation
            && catalog["generation"].as_u64() == Some(generation)
        {
            *slot = Some(AdmissionVersion {
                incarnation,
                generation,
                index: index.clone(),
            });
        }
        index.admit(op, &catalog)?;
        Ok(index)
    }

    /// The owner's discovery with the router's host operations merged in,
    /// in the owner's protocol 2 names, with the card's inputs (`guides`,
    /// `graphs`) where the owner gives them.
    fn catalog(&self, endpoint: &Endpoint) -> Result<Value, Refusal> {
        let discover = |args: Value| {
            transport::dispatch(
                &endpoint.client,
                None,
                Value::Null,
                "registry.discover",
                args,
                None,
            )
        };
        let mut reply = match endpoint.client.inspect_discovery() {
            Ok(Some(catalog)) => json!({"ok": true, "result": catalog}),
            Ok(None) => discover(json!({"protocol": 3})),
            Err(failure) => return Err(refusal(&failure.code, &failure.message, failure.details)),
        };
        if reply["ok"] != true && reply["error"]["code"] == "invalid_input" {
            // An owner that is not cardo's own adapter has no card inputs.
            reply = discover(json!({}));
        }
        if reply["ok"] != true {
            return Err(
                serde_json::from_value(reply["error"].clone()).unwrap_or_else(|_| {
                    refusal("owner_unavailable", "discovery unavailable", json!({}))
                }),
            );
        }
        let catalog = reply["result"].clone();
        let Kind::Routed { router, operations } = &self.kind else {
            return Ok(catalog);
        };
        self.merge_host(catalog, router.as_ref(), operations)
    }
    fn app_catalog(&self) -> Result<Option<Value>, Refusal> {
        let Kind::Routed { router, operations } = &self.kind else {
            return Ok(None);
        };
        router
            .app_catalog()?
            .map(|catalog| self.merge_host(catalog, router.as_ref(), operations))
            .transpose()
    }
    fn merge_host(
        &self,
        mut catalog: Value,
        router: &dyn OwnerRouter,
        operations: &[OperationDeclaration],
    ) -> Result<Value, Refusal> {
        let entries = catalog["operations"]
            .as_array_mut()
            .expect("discovery operations");
        for declaration in operations {
            let collides = entries.iter().any(|op| {
                op["name"].as_str().map(names::op_out).as_deref() == Some(&declaration.name)
            });
            if collides {
                return Err(refusal(
                    "duplicate_operation",
                    &declaration.name,
                    json!({"name": declaration.name}),
                ));
            }
            let mut entry = crate::core_adapter::discovery::operation(
                &router.host_provider(&declaration.name),
                declaration,
            );
            entry["replaces"] = json!(declaration.replaces);
            entries.push(entry);
        }
        let hosts: BTreeSet<String> = operations
            .iter()
            .map(|declaration| router.host_provider(&declaration.name))
            .collect();
        if !hosts.is_empty() {
            let providers = catalog["providers"].as_array_mut().expect("providers");
            for name in hosts {
                if !providers.iter().any(|provider| provider["name"] == name) {
                    providers.push(json!({"name": name, "version": "1"}));
                }
            }
            providers.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        }
        Ok(catalog)
    }

    /// Keeps `catalog` as `name`'s discovery at `generation`, and answers a
    /// lookup of the ones kept before it.
    fn remember(
        &self,
        name: Option<&str>,
        generation: u64,
        catalog: &Value,
        since: Option<u64>,
    ) -> Option<Value> {
        let key = (
            name.map(str::to_owned),
            name.map_or(0, |name| self.epoch(name)),
        );
        let mut seen = lock(&self.seen);
        let kept = seen.entry(key).or_default();
        let before = since.and_then(|since| kept.get(&since).cloned());
        kept.insert(generation, catalog.clone());
        while kept.len() > SEEN_GENERATIONS {
            kept.pop_first();
        }
        before
    }

    fn release(&self, conn: ConnectionId) {
        if let Kind::Routed { router, .. } = &self.kind {
            router.release(conn);
        }
    }

    fn answered(&self, conn: ConnectionId, op: &str) {
        if let Kind::Routed { router, .. } = &self.kind {
            router.host_answered(conn, op);
        }
    }
}

struct AdmissionVersion {
    incarnation: u64,
    generation: u64,
    index: Arc<AdmissionIndex>,
}

#[derive(Default)]
struct OwnerRoute {
    writes: bool,
    fenced_write: bool,
    graph_read: bool,
}

struct AdmissionIndex {
    wire: BTreeMap<String, bool>,
    owner: BTreeMap<String, OwnerRoute>,
    successors: BTreeMap<String, String>,
    has_pending_programs: bool,
}

impl AdmissionIndex {
    fn new(catalog: &Value) -> Self {
        let mut index = Self {
            wire: BTreeMap::new(),
            owner: BTreeMap::new(),
            successors: BTreeMap::new(),
            has_pending_programs: catalog["__pending_programs"].is_array(),
        };
        for entry in catalog["operations"].as_array().into_iter().flatten() {
            let name = entry["name"].as_str().unwrap_or("");
            let from_provider = entry["provider"] != "cardo";
            if entry["name"].is_string() {
                let target_input = index
                    .wire
                    .entry(names::op_out(name).into_owned())
                    .or_default();
                *target_input |= from_provider && entry["input"]["fields"].get("target").is_some();
                let route = index.owner.entry(name.to_owned()).or_default();
                let writes = entry["effect"] == "write";
                route.writes |= writes;
                route.fenced_write |= writes && entry["fences"] != "none";
                route.graph_read |=
                    from_provider && entry["effect"] == "read" && entry["fences_on"] == "document";
            }
            for replaced in entry["replaces"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                index
                    .successors
                    .entry(replaced.to_owned())
                    .or_insert_with(|| name.to_owned());
            }
        }
        index
    }

    fn admit(&self, op: Option<&str>, catalog: &Value) -> Result<(), Refusal> {
        if let Some(op) = op
            && !self.wire.contains_key(op)
        {
            return Err(self.missing(op, catalog));
        }
        Ok(())
    }

    fn missing(&self, op: &str, catalog: &Value) -> Refusal {
        if catalog["__pending_programs"]
            .as_array()
            .is_some_and(|pending| pending.iter().any(|entry| entry == op))
        {
            return program_unavailable();
        }
        names::unknown_operation(op, self.successors.get(op).map(String::as_str))
    }
}

/// `owner_required` or `owner_unknown`, naming the live owners and how to
/// address one.
pub(crate) fn program_unavailable() -> Refusal {
    refusal(
        "program_unavailable",
        "the program has not contributed this operation",
        json!({"effect":"none"}),
    )
}

fn owner_refusal(code: &str, live: &[String]) -> Refusal {
    let (message, fix) = match (code, live.first()) {
        (_, None) => (
            "no owner is live on this kernel".to_string(),
            "wait for the kernel to list an owner in owner.list, then name it in owner".to_string(),
        ),
        ("owner_required", Some(first)) => (
            "this kernel serves several owners and none is the default".to_string(),
            format!(
                "name one of {} in the request's top-level owner, for example \"owner\": \"{first}\"",
                live.join(", ")
            ),
        ),
        (_, Some(first)) => (
            "the request's owner is not one this kernel serves".to_string(),
            format!(
                "send owner as one of {}, for example \"owner\": \"{first}\"",
                live.join(", ")
            ),
        ),
    };
    refusal(
        code,
        &message,
        json!({"owners": live, "violations": [
            {"path": "owner", "rule": code, "message": message, "fix": fix}]}),
    )
}

/// One protocol 3 request line, strictly shaped.
struct Request {
    id: Value,
    op: String,
    args: Value,
    cause: Option<Value>,
    target: Option<Value>,
    owner: Option<String>,
    client: Option<Value>,
    caller: Option<Value>,
    envelope: Value,
    module: Option<ModuleIdentity>,
}

impl Request {
    fn parse(line: &str, owners: &Owners, log: &mut RequestLog) -> Result<Request, Value> {
        let mut request: Map<String, Value> = match serde_json::from_str(line) {
            Ok(Value::Object(request)) => request,
            _ => {
                return Err(transport::error(
                    Value::Null,
                    "malformed_request",
                    "not a JSON object",
                ));
            }
        };
        let id = request.get("id").cloned().unwrap_or(Value::Null);
        let malformed = |message: &str| transport::error(id.clone(), "malformed_request", message);
        if let Some(key) = request.keys().find(|key| {
            !matches!(
                key.as_str(),
                "id" | "op"
                    | "args"
                    | "cause"
                    | "client"
                    | "caller"
                    | "owner"
                    | "target"
                    | "credential"
            )
        }) {
            return Err(malformed(&format!(
                "unknown request field {key:?}; a request has id, op, args, cause, client, \
                 caller, owner, target and credential"
            )));
        }
        let cause = match request.get("cause") {
            None => None,
            Some(cause @ Value::Object(_)) => Some(cause.clone()),
            Some(_) => return Err(malformed("a request's cause is a JSON object")),
        };
        let owner = match request.get("owner") {
            None => None,
            Some(Value::String(owner)) if !owner.is_empty() => Some(owner.clone()),
            Some(_) => return Err(malformed("a request's owner is a non-empty string")),
        };
        let module = match request.remove("credential") {
            None => None,
            Some(Value::String(credential)) => {
                let Some(module) = owners
                    .credentials
                    .as_ref()
                    .and_then(|resolve| resolve(&credential))
                else {
                    return Err(transport::error(
                        id,
                        "credential_unknown",
                        "no running module matches the credential",
                    ));
                };
                log.module(&module.name);
                Some(module)
            }
            Some(_) => return Err(malformed("a request's credential is a string")),
        };
        let Some(op) = request.get("op").and_then(Value::as_str) else {
            return Err(malformed("the request names no op"));
        };
        Ok(Request {
            id,
            op: op.into(),
            args: request.get("args").cloned().unwrap_or_else(|| json!({})),
            cause,
            target: request.get("target").cloned(),
            owner,
            client: request.get("client").cloned(),
            caller: request.get("caller").cloned(),
            envelope: Value::Object(request),
            module,
        })
    }

    /// The protocol 2 line the shared subscribe code reads: no owner, owner
    /// names in args. `cause` stays so a subscribe still refuses it.
    fn owner_line(&self, op: &str, args: Value) -> String {
        let mut line = json!({"id": self.id, "op": op, "args": args});
        for (key, value) in [
            ("cause", &self.cause),
            ("client", &self.client),
            ("caller", &self.caller),
        ] {
            if let Some(value) = value {
                line[key] = value.clone();
            }
        }
        line.to_string()
    }
}

struct Release<'a> {
    owners: &'a Owners,
    conn: ConnectionId,
}
impl Drop for Release<'_> {
    fn drop(&mut self) {
        self.owners.release(self.conn);
    }
}

/// How a subscribed connection's stream ended.
enum Ended {
    /// The client left or the socket failed.
    Gone,
    /// The stream's owner was retired: the connection takes requests again.
    Retired,
}

pub(crate) fn connection(stream: Socket, single: Option<Endpoint>, owners: &Owners) {
    let conn = ConnectionId(owners.next.fetch_add(1, Ordering::Relaxed));
    let connection = crate::service::ConnectionContext {
        protocol3: true,
        ..Default::default()
    };
    let _release = Release { owners, conn };
    let mut reader = BufReader::new(stream.clone());
    let writer = Arc::new(Mutex::new(stream));
    let held = HeldCalls::new(writer.clone());
    let mut first = true;
    loop {
        held.capacity();
        let Some(line) = transport::read_line(&mut reader) else {
            break;
        };
        let started = perf::Timer::start();
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let mut log = RequestLog::new(&String::from_utf8_lossy(&line));
        let send = |log: &mut RequestLog, reply: &Value, op: Option<&str>| {
            if op == Some("graph.batch") && reply["ok"] == false {
                *connection.state.lock().expect("connection state") = None;
            }
            let completed = (reply.get("error").is_some()
                || matches!(op, Some("kernel.health" | "kernel.status")))
            .then(|| {
                let mut reply = reply.clone();
                names::complete_reply(&mut reply, op);
                reply
            });
            let reply = completed.as_ref().unwrap_or(reply);
            log.reply(reply);
            let sent = write_line(&mut lock(&writer), reply);
            if let Some(op) = op {
                perf::record_measurement(&format!("op.{op}"), started.elapsed());
            }
            sent
        };
        let Ok(line) = String::from_utf8(line) else {
            first = false;
            let answer =
                transport::error(Value::Null, "malformed_request", "the line is not UTF-8");
            if send(&mut log, &answer, None).is_err() {
                break;
            }
            continue;
        };
        let mut request = match Request::parse(&line, owners, &mut log) {
            Ok(request) => request,
            Err(answer) => {
                first = false;
                if send(&mut log, &answer, None).is_err() {
                    break;
                }
                continue;
            }
        };
        if !crate::redproof::broken("caller_admission")
            && let Kind::Routed { router, .. } = &owners.kind
        {
            request.caller = router.caller(&CallerRequest {
                envelope: &request.envelope,
                connection: conn,
                module: request.module.as_ref(),
            });
        } else if let Some(module) = &request.module {
            request.caller = Some(json!(module));
        }
        let context = crate::service::ConnectionContext {
            module: request.module.clone(),
            ..connection.clone()
        };
        let op = request.op.clone();
        // These base routes run before catalog admission. Apply the same
        // placement rule before their existing argument checks.
        if matches!(
            op.as_str(),
            "owner.list" | "registry.discover" | "events.subscribe" | "query.subscribe"
        ) && let Some(target) = &request.target
        {
            if request.args.get("target").is_some() {
                let answer = transport::error(
                    request.id,
                    "invalid_argument",
                    "give the fence once, at the top level or in args.target",
                );
                if send(&mut log, &answer, Some(&op)).is_err() {
                    break;
                }
                continue;
            }
            if let Some(args) = request.args.as_object_mut() {
                args.insert("target".into(), target.clone());
            }
        }
        // Neither of these consumes the first-request slot.
        if op == "owner.list" {
            let answer = owner_list(owners, &request);
            if send(&mut log, &answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        if owners.host_op(&op) {
            let answer = host(owners, conn, single.as_ref(), &request);
            if send(&mut log, &answer, Some(&op)).is_err() {
                break;
            }
            if answer["ok"] == true {
                owners.answered(conn, &op);
            }
            continue;
        }
        // A detach names only this connection, so it needs no owner.
        if op == "session.shutdown" {
            held.stop();
            let answer = json!({"id": request.id, "ok": true, "result": {"detached": true}});
            let _ = send(&mut log, &answer, Some(&op));
            break;
        }
        if op == "registry.discover" && request.owner.is_none() && owners.default().is_none() {
            match owners.app_catalog() {
                Ok(Some(catalog)) => {
                    first = false;
                    let generation = catalog["generation"].clone();
                    let mut answer = match Narrow::parse(&request.args) {
                        Ok(narrow) => discovery_projection(owners, None, catalog, narrow, &request),
                        Err(failure) => refused(request.id.clone(), failure),
                    };
                    answer["generation"] = generation;
                    if send(&mut log, &answer, Some(&op)).is_err() {
                        break;
                    }
                    continue;
                }
                Ok(None) => {}
                Err(failure) => {
                    if send(&mut log, &refused(request.id, failure), Some(&op)).is_err() {
                        break;
                    }
                    continue;
                }
            }
        }
        let (name, endpoint) = match owners.resolve(request.owner.as_deref(), conn, single.as_ref())
        {
            Ok(resolved) => resolved,
            Err(failure) => {
                if send(&mut log, &refused(request.id, failure), Some(&op)).is_err() {
                    break;
                }
                continue;
            }
        };
        let send = |log: &mut RequestLog, reply: &Value, op: Option<&str>| {
            send(log, &with_generation(reply.clone(), &endpoint.client), op)
        };
        if op == "registry.discover" {
            first = false;
            let answer = discover(owners, &name, &endpoint, &request);
            if send(&mut log, &answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        if first && matches!(op.as_str(), "events.subscribe" | "query.subscribe") {
            let line = match names::request_in(&op, request.args.clone(), false) {
                Ok((op2, args)) => request.owner_line(&op2, args),
                Err(failure) => {
                    first = false;
                    if send(&mut log, &refused(request.id, failure), Some(&op)).is_err() {
                        break;
                    }
                    continue;
                }
            };
            let epoch = owners.epoch(&name);
            let ended = || owners.epoch(&name) != epoch;
            match subscribe(
                owners,
                &endpoint,
                &op,
                &line,
                &mut reader,
                &writer,
                &mut log,
                &ended,
            ) {
                Subscribe::Refused(answer) => {
                    first = transport::reusable(&answer);
                    let answer = names::reply_out(&op, answer);
                    if send(&mut log, &answer, Some(&op)).is_err() {
                        break;
                    }
                    continue;
                }
                Subscribe::Streamed(Ended::Retired) => {
                    if write_line(&mut lock(&writer), &json!({"event": {"kind": "closed"}}))
                        .is_err()
                    {
                        break;
                    }
                    first = true;
                    continue;
                }
                Subscribe::Streamed(Ended::Gone) => break,
            }
        }
        first = false;
        if op == "graph.batch"
            && let Some(failure) = host_call(owners, &request.args)
        {
            if send(&mut log, &refused(request.id, failure), Some(&op)).is_err() {
                break;
            }
            continue;
        }
        // Check the operation name at admission, independently of arguments
        // or later type/guide lookup refusals. Protocol 2 keeps its old code.
        let admission = match owners.admission(&name, &endpoint, Some(&op)) {
            Ok(admission) => admission,
            Err(failure) => {
                if send(&mut log, &refused(request.id, failure), Some(&op)).is_err() {
                    break;
                }
                continue;
            }
        };
        // Only a non-base declaration can own args.target as operation input.
        let target_input = admission.wire[&op];
        if !target_input && request.target.is_some() && request.args.get("target").is_some() {
            let answer = transport::error(
                request.id,
                "invalid_argument",
                "give the fence once, at the top level or in args.target",
            );
            if send(&mut log, &answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        if !target_input
            && let Some(target) = &request.target
            && let Some(args) = request.args.as_object_mut()
        {
            args.insert("target".into(), target.clone());
        }
        let (op2, args) = match names::request_in(&op, request.args, target_input) {
            Ok(translated) => translated,
            Err(failure) => {
                if send(&mut log, &refused(request.id, failure), Some(&op)).is_err() {
                    break;
                }
                continue;
            }
        };
        let route = admission.owner.get(&op2);
        if target_input && request.target.is_none() && route.is_some_and(|route| route.fenced_write)
        {
            let mut answer = transport::error(
                request.id,
                "target_required",
                "a write to a graph presents the fence returned by a read of that graph",
            );
            names::error_out(&mut answer["error"]);
            answer["error"]["details"]["violations"][0]["fix"] = json!(
                "read the graph, then put its fence in the request’s top-level target.fence; args.target is operation input"
            );
            if send(&mut log, &answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        let mut envelope_target = request.target.clone();
        if target_input
            && let Some(target) = &mut envelope_target
            && let Err(failure) = names::fence_in(target)
        {
            if send(&mut log, &refused(request.id, failure), Some(&op)).is_err() {
                break;
            }
            continue;
        }
        let request_graph = args["document_id"].as_str().map(str::to_owned);
        let current_map: Option<Current> = match &owners.kind {
            Kind::Routed { router, .. } => router.current_graph(&name),
            Kind::One(_) => endpoint
                .current
                .clone()
                .map(|map| Arc::new(move |op: &str, _: Option<&str>| map(op)) as Current),
        };
        let writes = route.is_some_and(|route| route.writes)
            || matches!(op2.as_str(), "document.undo" | "document.redo");
        if op2 == "resync" {
            let answer = names::reply_out(
                &op2,
                transport::resync_jobs(&endpoint.client, request.id, &args),
            );
            if send(&mut log, &answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        // Discovery authorizes the trusted in-process current route for graph
        // reads. The shared wire fence parser still rejects a client-sent
        // "current" and honours any explicit fence before calling this hook.
        let read_graph = if (target_input || args.get("target").is_none())
            && route.is_some_and(|route| route.graph_read)
        {
            request_graph.clone()
        } else {
            None
        };
        let current = |name: &str| {
            read_graph.clone().or_else(|| {
                current_map
                    .as_deref()
                    .and_then(|f| f(name, request_graph.as_deref()))
            })
        };
        let mut pending = None;
        let admit = |graph: &str| {
            if writes && let Kind::Routed { router, .. } = &owners.kind {
                router.admit_graph_write(&name, graph)
            } else {
                Ok(())
            }
        };
        let (answer, _) = transport::dispatch_connected(
            &endpoint.client,
            Some(&current),
            request.id,
            &op2,
            args,
            request.cause,
            request.caller,
            Some(&mut pending),
            Some(&admit),
            Some(context),
            envelope_target.as_ref().filter(|_| target_input),
            target_input,
        );
        if let Some((id, submitted)) = pending {
            held.submit(HeldCall {
                id,
                client: endpoint.client.clone(),
                command_id: submitted.command_id,
                reply: submitted.reply.into_receiver(),
                request_log: log,
                started: std::time::Instant::now() - started.elapsed().wall,
                operation: op,
                finish: {
                    let client = endpoint.client.clone();
                    Box::new(move |answer| with_generation(names::reply_out(&op2, answer), &client))
                },
            });
            continue;
        }
        if answer.is_null() {
            break;
        }
        let mut answer = names::reply_out(&op2, answer);
        if target_input && answer["error"]["code"] == "target_required" {
            answer["error"]["details"]["violations"][0]["fix"] = json!(
                "read the graph, then put its fence in the request’s top-level target.fence; args.target is operation input"
            );
        }
        if send(&mut log, &answer, Some(&op)).is_err() {
            break;
        }
    }
}

/// A `graph.batch` call naming one of the router's host operations, which
/// are unfenced and served off the owner, so no batch runs them (design
/// §5.7). The owner judges every other call.
fn host_call(owners: &Owners, args: &Value) -> Option<Refusal> {
    let calls = args.get("calls")?.as_array()?;
    let (index, op) = calls.iter().enumerate().find_map(|(index, call)| {
        let op = call.get("op")?.as_str()?;
        owners.host_op(op).then_some((index, op))
    })?;
    let message =
        format!("call {index}, {op}, cannot run in a batch: it is unfenced (fences: none)");
    Some(refusal(
        "batch_call_unsupported",
        &message,
        json!({"call": {"index": index, "op": op}, "violations": [{
            "path": format!("calls[{index}].op"), "rule": "batch_call_unsupported",
            "message": message, "fix": format!("send {op} on its own, outside the batch")}]}),
    ))
}

fn owner_list(owners: &Owners, request: &Request) -> Value {
    if request.args.as_object().is_none_or(|args| !args.is_empty()) {
        return transport::error(
            request.id.clone(),
            "invalid_argument",
            "owner.list takes no arguments",
        );
    }
    let list = owners.inventory();
    let default = owners.default();
    json!({"id": request.id, "ok": true, "result": {"owners": list, "default": default}})
}

/// A router host operation. It needs no owner; when the request names one,
/// or there is a default, that owner's catalog is checked for a collision.
fn host(
    owners: &Owners,
    conn: ConnectionId,
    single: Option<&Endpoint>,
    request: &Request,
) -> Value {
    let Kind::Routed { router, .. } = &owners.kind else {
        unreachable!("host operations are routed");
    };
    let Some(args) = request.args.as_object() else {
        return transport::error(
            request.id.clone(),
            "invalid_argument",
            "args must be an object",
        );
    };
    if args.contains_key("target") || request.target.is_some() {
        return transport::error(
            request.id.clone(),
            "invalid_argument",
            "host operations take no fence",
        );
    }
    let endpoint = match (request.owner.as_deref(), owners.default()) {
        (None, None) => None,
        (owner, _) => match owners.resolve(owner, conn, single) {
            Ok((name, endpoint)) => Some((name, endpoint)),
            Err(failure) => return names::reply_out("", refused(request.id.clone(), failure)),
        },
    };
    let result = endpoint
        .as_ref()
        .map_or(Ok(()), |(name, endpoint)| {
            owners.admission(name, endpoint, None).map(|_| ())
        })
        .and_then(|()| {
            router.host_op_for_owner(
                conn,
                endpoint.as_ref().map(|(name, _)| name.as_str()),
                &request.op,
                &request.args,
                request.caller.as_ref(),
            )
        });
    let answer = match result {
        Ok(value) => json!({"id": request.id, "ok": true, "result": value}),
        Err(failure) => refused(request.id.clone(), failure),
    };
    let answer = names::reply_out("", answer);
    match endpoint {
        Some((_, endpoint)) => with_generation(answer, &endpoint.client),
        None => answer,
    }
}

/// The generation observed after answering: clients refresh their catalogue
/// before their next call when this moves (lattice v1 §7).
fn with_generation(mut reply: Value, client: &KernelClient) -> Value {
    if let Ok(snapshot) = client.snapshot_for_graph(None) {
        reply["generation"] = json!(snapshot.registry_generation);
    }
    reply
}

fn discover(owners: &Owners, name: &str, endpoint: &Endpoint, request: &Request) -> Value {
    let id = request.id.clone();
    let narrow = match Narrow::parse(&request.args) {
        Ok(narrow) => narrow,
        Err(failure) => return refused(id, failure),
    };
    let catalog = match owners.catalog(endpoint) {
        Ok(catalog) => catalog,
        Err(failure) => return names::reply_out("", refused(id, failure)),
    };
    discovery_projection(owners, Some(name), catalog, narrow, request)
}
fn discovery_projection(
    owners: &Owners,
    owner: Option<&str>,
    mut catalog: Value,
    narrow: Narrow,
    request: &Request,
) -> Value {
    let id = request.id.clone();
    let name = owner.unwrap_or("");
    let guides: Vec<Value> = catalog["guides"].as_array().cloned().unwrap_or_default();
    let mut graphs: Vec<String> = catalog["graphs"]
        .as_array()
        .map(|graphs| {
            graphs
                .iter()
                .filter_map(|g| g.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    if let Kind::Routed { router, .. } = &owners.kind {
        let metadata = router.graph_metadata(name);
        for graph in &mut graphs {
            if metadata[graph.as_str()]["app_written"] == true {
                graph.push_str(" (app-written)");
            }
        }
    }
    catalog = names::discovery_out(catalog);
    if crate::redproof::broken("caller_schema")
        && let Some(operations) = catalog["operations"].as_array_mut()
    {
        for operation in operations {
            operation["input"]["fields"]["ctx"] =
                json!({"kind":"json", "description":"broken context input"});
        }
    }
    let generation = catalog["generation"].as_u64().unwrap_or(0);
    let since = match narrow {
        Narrow::Since(since) => Some(since),
        _ => None,
    };
    let previous = owners.remember(owner, generation, &catalog, since);
    let result = match narrow {
        Narrow::Whole => Ok(catalog),
        Narrow::Operation(wanted) => entry(&catalog, "operations", "name", &wanted, "operation")
            .map(|found| json!({"generation": generation, "operation": found})),
        Narrow::Type(wanted) => entry(&catalog, "node_types", "name", &wanted, "type")
            .map(|found| json!({"generation": generation, "node_type": found})),
        Narrow::Guide(wanted) => match guides.iter().find(|guide| guide["name"] == wanted) {
            Some(guide) => Ok(json!({"generation": generation, "guide": guide})),
            None => Err(unknown(
                "guide",
                &wanted,
                guides.iter().filter_map(|g| g["name"].as_str()).collect(),
            )),
        },
        Narrow::Since(since) => Ok(match previous {
            Some(old) => {
                let mut diff = since_diff(&old, &catalog);
                diff["generation"] = json!(generation);
                diff["since"] = json!(since);
                diff["whole"] = json!(false);
                diff
            }
            None => json!({"generation": generation, "since": since, "whole": true,
                           "discovery": catalog}),
        }),
        Narrow::Card(None) => {
            let card = card::owner(name, &catalog, &graphs, &guides);
            let mut body = card.to_json();
            if let Some(owner) = owner {
                body["owner"] = json!(owner);
            }
            let guides: Vec<Value> = guides
                .iter()
                .map(|guide| json!({"name": guide["name"], "provider": guide["provider"]}))
                .collect();
            Ok(json!({"generation": generation, "card": body, "guides": guides}))
        }
        Narrow::Card(Some(module)) => {
            let guides: Vec<Value> = guides
                .into_iter()
                .filter(|guide| {
                    catalog["providers"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|provider| {
                            provider["name"] == guide["provider"]
                                && provider["module"] == module.as_str()
                        })
                })
                .collect();
            match card::module(name, &catalog, &graphs, &guides, &module) {
                Some(card) => {
                    let mut body = card.to_json();
                    if let Some(owner) = owner {
                        body["owner"] = json!(owner);
                    }
                    body["module"] = json!(module);
                    let guides: Vec<Value> = guides
                        .iter()
                        .map(|guide| json!({"name": guide["name"], "provider": guide["provider"]}))
                        .collect();
                    Ok(json!({"generation": generation, "card": body, "guides": guides}))
                }
                None => Err(unknown_module(&module, &card::modules(&catalog))),
            }
        }
        Narrow::BaseCard => Ok(json!({"generation": generation, "card": card::base().to_json()})),
    };
    match result {
        Ok(result) => json!({"id": id, "ok": true, "result": result}),
        Err(failure) => refused(id, failure),
    }
}

/// A `registry.discover` argument (wire v3 §4.1): the whole, or one narrow read.
enum Narrow {
    Whole,
    Operation(String),
    Type(String),
    Guide(String),
    Since(u64),
    /// The owner card, or one module's (`{card: true, module}`, 3.11).
    Card(Option<String>),
    BaseCard,
}

impl Narrow {
    fn parse(args: &Value) -> Result<Self, Refusal> {
        const FIX: &str = "send {} for the whole, or exactly one of operation, type, guide (a \
                           name), since (a generation) or card (true, or \"base\"); card: true \
                           takes module (a module name) beside it";
        let invalid = |path: &str, message: &str| {
            refusal(
                "invalid_argument",
                message,
                json!({"violations": [{"path": path, "rule": "invalid_argument",
                                       "message": message, "fix": FIX}]}),
            )
        };
        let Some(map) = args.as_object() else {
            return Err(invalid("", "discovery takes an object of arguments"));
        };
        if map.len() == 2 && map.contains_key("module") {
            if map.get("card") != Some(&json!(true)) {
                return Err(invalid("module", "module goes beside card: true"));
            }
            return match map["module"].as_str().filter(|name| !name.is_empty()) {
                Some(module) => Ok(Self::Card(Some(module.to_owned()))),
                None => Err(invalid("module", "module is a non-empty name")),
            };
        }
        let mut entries = map.iter();
        let Some((key, value)) = entries.next() else {
            return Ok(Self::Whole);
        };
        if entries.next().is_some() {
            return Err(invalid("", "discovery takes at most one narrow read"));
        }
        let name = || {
            value
                .as_str()
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| invalid(key, &format!("{key} is a non-empty name")))
        };
        match key.as_str() {
            "operation" => name().map(Self::Operation),
            "type" => name().map(Self::Type),
            "guide" => name().map(Self::Guide),
            "since" => value
                .as_u64()
                .map(Self::Since)
                .ok_or_else(|| invalid(key, "since is a registry generation")),
            "card" if *value == json!(true) => Ok(Self::Card(None)),
            "card" if *value == json!("base") => Ok(Self::BaseCard),
            "card" => Err(invalid(key, "card is true or \"base\"")),
            "target" => Err(invalid(key, "discovery takes no fence")),
            "module" => Err(invalid(key, "module goes beside card: true")),
            _ => Err(invalid(key, &format!("discovery has no argument {key}"))),
        }
    }
}

/// The one entry of `family` whose `key` is `wanted`, or `unknown_declaration`.
fn entry(
    catalog: &Value,
    family: &str,
    key: &str,
    wanted: &str,
    argument: &str,
) -> Result<Value, Refusal> {
    let entries = catalog[family].as_array().map(Vec::as_slice).unwrap_or(&[]);
    match entries.iter().find(|entry| entry[key] == wanted) {
        Some(found) => Ok(found.clone()),
        None => Err(unknown(
            argument,
            wanted,
            entries.iter().filter_map(|e| e[key].as_str()).collect(),
        )),
    }
}

fn unknown(argument: &str, wanted: &str, known: Vec<&str>) -> Refusal {
    let message = format!("no {argument} {wanted} is declared");
    let fix = match known.first() {
        Some(first) => format!("name a {argument} listed by registry.discover, such as {first}"),
        None => format!("this owner declares no {argument}; read registry.discover"),
    };
    refusal(
        "unknown_declaration",
        &message,
        json!({"violations": [{"path": argument, "rule": "unknown_declaration",
                               "message": message, "fix": fix}]}),
    )
}

/// `{card: true, module}` for a module the owner does not load: the fix
/// lists the modules it does.
fn unknown_module(wanted: &str, known: &[String]) -> Refusal {
    let message = format!("no module {wanted} is loaded");
    let fix = if known.is_empty() {
        "this owner loads no module; read its card with card: true".to_owned()
    } else {
        format!("name a loaded module: {}", known.join(", "))
    };
    refusal(
        "unknown_declaration",
        &message,
        json!({"violations": [{"path": "module", "rule": "unknown_declaration",
                               "message": message, "fix": fix}]}),
    )
}

/// The families `{since}` diffs, each with the key that names an entry.
const DIFFED: &[(&str, &str)] = &[
    ("providers", "name"),
    ("operations", "name"),
    ("node_types", "name"),
    ("node_families", "name"),
    ("hierarchies", "name"),
    ("edit_kinds", "name"),
    ("errors", "code"),
];

/// `{added, changed, removed}` from `old` to `new`, each a map from family
/// to its entries (removed: their names), listing only families that moved.
fn since_diff(old: &Value, new: &Value) -> Value {
    let (mut added, mut changed, mut removed) = (Map::new(), Map::new(), Map::new());
    let keyed = |catalog: &Value, family: &str, key: &str| -> BTreeMap<String, Value> {
        catalog[family]
            .as_array()
            .into_iter()
            .flatten()
            .map(|entry| (entry[key].as_str().unwrap_or("").to_owned(), entry.clone()))
            .collect()
    };
    for (family, key) in DIFFED {
        let (before, after) = (keyed(old, family, key), keyed(new, family, key));
        let fresh: Vec<Value> = after
            .iter()
            .filter(|(name, _)| !before.contains_key(*name))
            .map(|(_, entry)| entry.clone())
            .collect();
        let moved: Vec<Value> = after
            .iter()
            .filter(|(name, entry)| before.get(*name).is_some_and(|old| old != *entry))
            .map(|(_, entry)| entry.clone())
            .collect();
        let gone: Vec<Value> = before
            .keys()
            .filter(|name| !after.contains_key(*name))
            .map(|name| json!(name))
            .collect();
        for (into, list) in [
            (&mut added, fresh),
            (&mut changed, moved),
            (&mut removed, gone),
        ] {
            if !list.is_empty() {
                into.insert((*family).to_owned(), Value::Array(list));
            }
        }
    }
    json!({"added": added, "changed": changed, "removed": removed})
}

/// The base provider's discovery, in protocol 3's names, composed in process.
pub(crate) fn base_discovery() -> Value {
    names::discovery_out(crate::core_adapter::discovery::base_catalog())
}

enum Subscribe {
    Refused(Value),
    Streamed(Ended),
}

/// A first-request subscribe on `endpoint`: a kernel event stream, a ledger
/// source or a query stream, translated line by line.
#[allow(clippy::too_many_arguments)]
fn subscribe<R: Read + AsRawFd>(
    owners: &Owners,
    endpoint: &Endpoint,
    op: &str,
    line: &str,
    reader: &mut BufReader<R>,
    writer: &Arc<Mutex<Socket>>,
    log: &mut RequestLog,
    ended: &dyn Fn() -> bool,
) -> Subscribe {
    let client = &endpoint.client;
    let requests = |reader: &mut BufReader<R>, writer: &Mutex<Socket>| {
        subscribed_requests(reader, writer, owners, client, ended)
    };
    if op == "events.subscribe" && ledger::named(line).is_some() {
        return match ledger::admit(&endpoint.ledger, line, client.host_incarnation()) {
            Ok((reply, admitted)) => {
                let reply = with_generation(reply, client);
                log.reply(&reply);
                if write_line(&mut lock(writer), &reply).is_err() {
                    return Subscribe::Streamed(Ended::Gone);
                }
                log.open(&reply);
                let stream = lock(writer).clone();
                Subscribe::Streamed(ledger::stream_until(reader, stream, admitted, requests))
            }
            Err(answer) => Subscribe::Refused(answer),
        };
    }
    let accepted = if op == "query.subscribe" {
        transport::query_subscribe_request(client, line)
    } else {
        transport::subscribe_request(client, line)
    };
    let (reply, subscription, mut render, replay) = match accepted {
        Ok(accepted) => accepted,
        Err(answer) => return Subscribe::Refused(answer),
    };
    let reply = with_generation(names::reply_out(op, reply), client);
    log.reply(&reply);
    let mut sent = write_line(&mut lock(writer), &reply);
    for ring in &replay {
        let line = serde_json::from_str::<Value>(&ring.line)
            .map(names::line_out)
            .unwrap_or(Value::Null);
        sent = sent.and_then(|()| {
            if line.is_null() {
                lock(writer).write_all(format!("{}\n", ring.line).as_bytes())
            } else {
                write_line(&mut lock(writer), &line)
            }
        });
    }
    if sent.is_err() {
        return Subscribe::Streamed(Ended::Gone);
    }
    log.open(&reply);
    let render: transport::Render =
        Box::new(move |change| render(change).into_iter().map(names::line_out).collect());
    let stream = lock(writer).clone();
    Subscribe::Streamed(transport::subscribed(
        reader,
        stream,
        subscription,
        render,
        requests,
    ))
}

/// A subscribed connection's other lines: `owner.list` is answered, every
/// other line refuses `connection_subscribed`. Ends when the client leaves
/// or the stream's owner is retired.
fn subscribed_requests(
    reader: &mut BufReader<impl Read + AsRawFd>,
    writer: &Mutex<Socket>,
    owners: &Owners,
    client: &KernelClient,
    ended: &dyn Fn() -> bool,
) -> Ended {
    loop {
        let line = match transport::polled_line(reader, ended) {
            Err(()) => return Ended::Retired,
            Ok(Some(line)) => line,
            Ok(None) => return Ended::Gone,
        };
        let line = String::from_utf8_lossy(&line);
        if line.trim().is_empty() {
            continue;
        }
        let mut log = RequestLog::new(&line);
        let reply = match Request::parse(&line, owners, &mut log) {
            Ok(request) if request.op == "owner.list" => owner_list(owners, &request),
            Ok(request) => transport::error(
                request.id,
                "connection_subscribed",
                "connection is subscribed",
            ),
            Err(answer) if answer["error"]["code"] == "credential_unknown" => answer,
            Err(_) => {
                let id = serde_json::from_str::<Value>(&line)
                    .ok()
                    .and_then(|value| value.get("id").cloned())
                    .unwrap_or(Value::Null);
                transport::error(id, "connection_subscribed", "connection is subscribed")
            }
        };
        let mut reply = with_generation(reply, client);
        names::complete_reply(&mut reply, None);
        log.reply(&reply);
        if write_line(&mut lock(writer), &reply).is_err() {
            return Ended::Gone;
        }
    }
}
