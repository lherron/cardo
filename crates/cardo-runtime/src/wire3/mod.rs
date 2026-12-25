//! Protocol 3 of the cardo wire (`docs/cardo-wire-v3.md`).
//!
//! Binds a JSON Lines socket over one owner ([`bind`]) or a router's owners
//! ([`bind_routed`]). Each request names its owner independently. The transport
//! dispatches to the runtime owner and renders its result in the protocol's
//! vocabulary.

pub mod card;
mod catalogue;
mod connection;
mod names;
pub(crate) mod transport;

pub(crate) use catalogue::base_discovery;
pub(crate) use connection::connection;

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
use std::io::{self, BufReader, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use transport::{
    Endpoint, HeldCall, HeldCalls, RequestLog, Socket, lock, refusal, refused, write_line,
};

/// The protocol this module speaks, as discovery reports it.
pub const PROTOCOL: (u64, u64) = (3, 14);

/// The identity a kernel gives a module process it starts.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct ModuleIdentity {
    #[serde(rename = "module")]
    /// The module's name.
    pub name: String,
    /// The `metadata` of its manifest; empty when it declares none.
    pub metadata: Map<String, Value>,
}

/// Finds the running module a request's `credential` was issued to. `None`
/// refuses the request as `credential_unknown`.
pub type CredentialResolver = Arc<dyn Fn(&str) -> Option<ModuleIdentity> + Send + Sync>;

/// One request as [`OwnerRouter::caller`] sees it, before admission.
pub struct CallerRequest<'a> {
    /// The request object as the client sent it, without `credential`.
    pub envelope: &'a Value,
    /// The connection the request arrived on.
    pub connection: ConnectionId,
    /// The module the credential resolved to; `None` when none was sent.
    pub module: Option<&'a ModuleIdentity>,
}

/// Chooses the caller recorded for a request. cardo does not interpret the
/// returned JSON; `None` records no caller.
pub type Caller = Arc<dyn Fn(&CallerRequest<'_>) -> Option<Value> + Send + Sync>;

/// The owners one protocol 3 socket serves.
pub struct Owners {
    kind: Kind,
    credentials: Option<CredentialResolver>,
    /// Names retired through a [`RoutedHandle`] and not yet listed again.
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

/// [`bind`] with a resolver for the credentials the kernel issues.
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

/// [`bind_routed`] with a resolver for the credentials the kernel issues.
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

/// Answers the graph an operation runs on when its request has no fence, given
/// the operation and the graph the request names.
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
                // A kernel can change its pending programs outside the registry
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

        let catalog = match self.catalog(endpoint) {
            // A provider that took a host operation's name leaves the owner no
            // catalogue. The operations that repair it are still admitted.
            Err(failure)
                if failure.code == "duplicate_operation"
                    && matches!(op, Some("registry.disable" | "registry.reload")) =>
            {
                let index = Arc::new(AdmissionIndex::new(&self.owner_catalog(endpoint)?));
                index.admit(op, &Value::Null)?;
                return Ok(index);
            }
            catalog => catalog?,
        };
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

    /// The owner's discovery with the router's host operations merged in.
    fn catalog(&self, endpoint: &Endpoint) -> Result<Value, Refusal> {
        let catalog = self.owner_catalog(endpoint)?;
        let Kind::Routed { router, operations } = &self.kind else {
            return Ok(catalog);
        };
        self.merge_host(catalog, router.as_ref(), operations)
    }

    /// The owner's own discovery, in its protocol 2 names, with the card's
    /// inputs (`guides`, `graphs`) where the owner gives them.
    fn owner_catalog(&self, endpoint: &Endpoint) -> Result<Value, Refusal> {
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
            // An owner without cardo's own adapter has no card inputs.
            reply = discover(json!({}));
        }
        if reply["ok"] != true {
            return Err(
                serde_json::from_value(reply["error"].clone()).unwrap_or_else(|_| {
                    refusal("owner_unavailable", "discovery unavailable", json!({}))
                }),
            );
        }
        Ok(reply["result"].take())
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
                let provider_graph = from_provider && entry["fences_on"] == "document";
                route.fenced_write |= provider_graph && writes && entry["kind"] != "ingest";
                route.graph_read |= provider_graph && entry["effect"] == "read";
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
        names::unknown_operation(
            op,
            self.successors.get(op).map(String::as_str),
            self.wire.keys().map(String::as_str),
        )
    }
}

/// The refusal for an operation whose program has not declared it yet.
pub(crate) fn program_unavailable() -> Refusal {
    refusal(
        "program_unavailable",
        "the program has not contributed this operation",
        json!({"effect":"none"}),
    )
}

/// `owner_required` or `owner_unknown`, naming the live owners and how to
/// address one.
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
