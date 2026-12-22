//! Directory ledgers use the managed store and its existing LedgerSource.
//! Python gets a narrow local append/read door, never SQL or its own app client.
use super::{Refused, lock, violation};
use cardo_core::schema::Schema;
use cardo_runtime::ledger::LedgerSources;
use cardo_runtime::local::{LocalListener, LocalStream};
use cardo_store::{
    Store,
    ledger::{Ledger, LedgerSource},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    thread::JoinHandle,
};

type Open = Arc<dyn Fn() -> Option<Store> + Send + Sync>;
struct State {
    open: Open,
    sources: LedgerSources,
    active: Mutex<BTreeMap<String, Value>>,
}
/// A module's ledgers, ready to serve, and the row schema each had before.
#[derive(Default)]
pub(super) struct Prepared {
    readers: Vec<(Value, Arc<dyn LedgerSource>)>,
    previous: Vec<(String, Option<String>)>,
}
pub(crate) struct Ledgers {
    state: Arc<State>,
    path: std::io::Result<PathBuf>,
    /// The path is in the per-user directory of short sockets.
    short: bool,
    thread: Mutex<Option<JoinHandle<()>>>,
}

fn failed(message: impl ToString) -> Value {
    json!({"code":"ledger_unavailable", "message":message.to_string(), "fix":"check the managed store and kernel log, then retry"})
}
/// The refusal of a load or reload whose ledgers cannot be served.
pub(super) fn ledger_unavailable(dir: &Path, error: &Value, fix: &str) -> Refused {
    Refused::one(
        dir,
        "ledgers",
        "ledger_unavailable",
        error["message"].as_str().unwrap_or_default().to_owned(),
        fix.into(),
    )
}
fn incompatible(old: &Value, new: &Value) -> bool {
    if old == new {
        return false;
    }
    if old["kind"] != "object" || new["kind"] != "object" {
        return true;
    }
    let (Some(a), Some(b)) = (old["fields"].as_object(), new["fields"].as_object()) else {
        return true;
    };
    // Only adding optional fields is free, including at nested object fields.
    let mut before = old.clone();
    let mut after = new.clone();
    before.as_object_mut().unwrap().remove("fields");
    after.as_object_mut().unwrap().remove("fields");
    if before != after
        || a.iter()
            .any(|(key, val)| b.get(key).is_none_or(|n| incompatible(val, n)))
    {
        return true;
    }
    b.keys().any(|key| {
        !a.contains_key(key)
            && new["required"]
                .as_array()
                .is_some_and(|r| r.contains(&json!(key)))
    })
}

pub(super) fn declarations(dir: &Path, directory: &str) -> Result<Vec<Value>, Refused> {
    let mut bad = Vec::new();
    let mut rows = Vec::new();
    for file in super::sorted_files(&dir.join("ledgers"), "json") {
        let at = format!(
            "ledgers/{}",
            file.file_name().unwrap_or_default().to_string_lossy()
        );
        let parsed = std::fs::read(&file)
            .map_err(|e| e.to_string())
            .and_then(|b| serde_json::from_slice::<Value>(&b).map_err(|e| e.to_string()));
        let value = match parsed {
            Ok(v) => v,
            Err(e) => {
                bad.push(violation(
                    &at,
                    "ledger_invalid",
                    &e,
                    "write one JSON object with name and row",
                ));
                continue;
            }
        };
        let name = value["name"].as_str().unwrap_or("");
        if !name.starts_with(&format!("{directory}.")) || name.len() <= directory.len() + 1 {
            bad.push(violation(
                &at,
                "foreign_prefix",
                "a ledger name must be <module>.<ledger>",
                "prefix the ledger name with the module's name",
            ));
        }
        if !value
            .as_object()
            .is_some_and(|o| o.keys().all(|k| matches!(k.as_str(), "name" | "row")))
        {
            bad.push(violation(
                &at,
                "ledger_invalid",
                "a ledger takes name and row",
                "remove unknown fields",
            ));
        }
        match serde_json::from_value::<Schema>(value["row"].clone()) {
            Ok(schema) => {
                bad.extend(schema.check_declaration(&at).into_iter().map(|v| {
                    violation(
                        &v.path,
                        &v.rule,
                        &v.message,
                        "fix the row schema declaration",
                    )
                }));
                describe(&value["row"], &format!("{at}.row"), &mut bad, true);
            }
            Err(e) => bad.push(violation(
                &at,
                "ledger_invalid",
                &e.to_string(),
                "declare row as a cardo schema",
            )),
        }
        if rows.iter().any(|v: &Value| v["name"] == value["name"]) {
            bad.push(violation(
                &at,
                "duplicate_ledger",
                "the ledger is declared twice",
                "give each ledger one declaration",
            ));
        }
        rows.push(value);
    }
    if bad.is_empty() {
        Ok(rows)
    } else {
        Err(Refused::new(dir, bad))
    }
}
fn describe(schema: &Value, path: &str, bad: &mut Vec<Value>, root: bool) {
    if !root
        && schema["description"]
            .as_str()
            .is_none_or(|s| s.trim().is_empty())
    {
        bad.push(violation(
            path,
            "undescribed_field",
            "a row field has no description",
            "describe what the row field means",
        ));
    }
    if let Some(fields) = schema["fields"].as_object() {
        for (key, val) in fields {
            describe(val, &format!("{path}.{key}"), bad, false);
        }
    }
    for key in ["items", "values"] {
        if let Some(val) = schema.get(key) {
            describe(val, &format!("{path}.{key}"), bad, true);
        }
    }
}
impl Ledgers {
    /// The service listens at `<kernel socket>.ledger`. Whoever holds the
    /// kernel socket's instance lock owns that path too, so a socket left by
    /// a killed process is replaced at the next start, not added to. The
    /// short directory serves a path too long for a socket address, and a
    /// host that serves no socket.
    pub(crate) fn new(open: Open, sources: LedgerSources, kernel: Option<&Path>) -> Self {
        let beside = kernel.map(|socket| {
            let mut path = socket.as_os_str().to_owned();
            path.push(".ledger");
            PathBuf::from(path)
        });
        // Workers capture this endpoint before activation. Only a module
        // declaring ledgers needs a usable directory or a listener.
        let (path, short) = match beside {
            Some(path) if crate::args::socket_path_fits(&path) => (Ok(path), false),
            long => {
                let seed = long.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string().into());
                let path = crate::args::short_socket(&seed, "ledger").map(|(_, path)| path);
                (path, true)
            }
        };
        let state = Arc::new(State {
            open,
            sources,
            active: Mutex::default(),
        });
        Self {
            path,
            short,
            state,
            thread: Mutex::default(),
        }
    }
    fn bind(&self) -> std::io::Result<()> {
        let mut slot = lock(&self.thread);
        if slot.is_some() {
            return Ok(());
        }
        let path = self
            .path
            .as_ref()
            .map_err(|e| std::io::Error::new(e.kind(), e.to_string()))?;
        let dir = path.parent().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "ledger socket has no parent",
            )
        })?;
        if self.short {
            crate::args::prepare_short_dir(dir)?;
        } else {
            std::fs::create_dir_all(dir)?;
        }
        match std::fs::remove_file(path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
        let listener = LocalListener::bind(path)?;
        let cleanup = |_: &std::io::Error| {
            let _ = std::fs::remove_file(path);
        };
        cardo_core::platform::restrict_to_owner(path).inspect_err(cleanup)?;
        let serving = self.state.clone();
        let thread = std::thread::Builder::new()
            .name("cardo-directory-ledgers".into())
            .spawn(move || {
                let mut retry = cardo_runtime::local::AcceptRetry::default();
                for stream in listener.incoming() {
                    let mut stream = match stream {
                        Ok(stream) => stream,
                        Err(failure) => {
                            let log = |event: &str, failure: &std::io::Error| {
                                cardo_runtime::perf::emit_log(json!({
                                    "ts": crate::log::now(), "level": "warn",
                                    "component": "modules", "event": event,
                                    "data": {"message": failure.to_string()}
                                }));
                            };
                            if retry.after(&listener, &failure, |failure| {
                                log("ledger.accept_waiting", failure)
                            }) {
                                continue;
                            }
                            log("ledger.accept_failed", &failure);
                            break;
                        }
                    };
                    let mut line = String::new();
                    if BufReader::new(&mut stream).read_line(&mut line).is_err() {
                        continue;
                    }
                    if line.is_empty() {
                        break;
                    }
                    let answer = serde_json::from_str::<Value>(&line)
                        .map_err(failed)
                        .and_then(|v| serving.request(&v));
                    let reply = match answer {
                        Ok(v) => json!({"ok":true,"result":v}),
                        Err(e) => json!({"ok":false,"error":e}),
                    };
                    let _ = writeln!(stream, "{reply}");
                }
            })
            .inspect_err(cleanup)?;
        *slot = Some(thread);
        Ok(())
    }
    /// Ends the service and removes its socket. Later calls do nothing.
    pub(super) fn close(&self) {
        let Some(thread) = lock(&self.thread).take() else {
            return;
        };
        let Ok(path) = &self.path else { return };
        // Wake the blocking listener without a timer; an empty request ends it.
        // A listener this cannot reach is left to end with the process.
        if let Ok(stream) = LocalStream::connect(path) {
            let _ = stream.shutdown(std::net::Shutdown::Write);
            let _ = thread.join();
        }
        let _ = std::fs::remove_file(path);
    }
    pub(super) fn config(&self, name: &str) -> Value {
        json!({"socket":self.path.as_ref().ok(),"directory":name})
    }
    pub(super) fn check(&self, dir: &Path, declarations: &[Value]) -> Result<(), Refused> {
        if declarations.is_empty() {
            return Ok(());
        }
        let active = lock(&self.state.active);
        let collisions = declarations
            .iter()
            .filter(|d| {
                let name = d["name"].as_str().unwrap();
                self.state.sources.contains(name) && !active.contains_key(name)
            })
            .map(|d| {
                violation(
                    d["name"].as_str().unwrap(),
                    "duplicate_ledger",
                    "this source is already declared by the kernel",
                    "choose a new ledger name",
                )
            })
            .collect::<Vec<_>>();
        drop(active);
        if !collisions.is_empty() {
            return Err(Refused::new(dir, collisions));
        }
        let store = (self.state.open)().ok_or_else(|| {
            Refused::one(
                dir,
                "ledgers",
                "ledger_unavailable",
                "the managed store did not open".into(),
                "check the kernel log and store permissions".into(),
            )
        })?;
        let schemas: BTreeMap<String, String> = store
            .read(|conn| {
                let mut statement =
                    conn.prepare("SELECT ledger, row_schema FROM cardo_ledger_schemas")?;
                Ok(statement
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<Result<_, _>>()?)
            })
            .map_err(|e| {
                Refused::one(
                    dir,
                    "ledgers",
                    "ledger_unavailable",
                    e.to_string(),
                    "check the managed store schema".into(),
                )
            })?;
        let bad = declarations
            .iter()
            .filter(|d| {
                schemas
                    .get(d["name"].as_str().unwrap_or(""))
                    .is_some_and(|s| {
                        serde_json::from_str::<Value>(s)
                            .is_ok_and(|old| incompatible(&old, &d["row"]))
                    })
            })
            .map(|d| {
                violation(
                    d["name"].as_str().unwrap_or(""),
                    "ledger_schema_changed",
                    "only adding optional row fields is compatible",
                    "declare a new ledger name; existing rows are never rewritten",
                )
            })
            .collect::<Vec<_>>();
        if bad.is_empty() {
            Ok(())
        } else {
            Err(Refused::new(dir, bad))
        }
    }
    /// Every step of declaring a module's ledgers that can fail for an
    /// outside reason, before anything is served. The caller then either
    /// passes the result to [`activate`](Self::activate) or, when a later
    /// step refuses, to [`undo`](Self::undo).
    pub(super) fn prepare(&self, declarations: Vec<Value>) -> Result<Prepared, Value> {
        if declarations.is_empty() {
            return Ok(Prepared::default());
        }
        let store = (self.state.open)().ok_or_else(|| failed("managed store did not open"))?;
        self.bind().map_err(failed)?;
        let mut previous = Vec::new();
        store.write(|tx| {
            for d in &declarations {
                let name = d["name"].as_str().unwrap();
                let old: Option<String> = tx
                    .prepare("SELECT row_schema FROM cardo_ledger_schemas WHERE ledger=?1")?
                    .query_map([name], |row| row.get(0))?
                    .next()
                    .transpose()?;
                previous.push((name.to_owned(), old));
                tx.execute("INSERT INTO cardo_ledger_schemas (ledger,row_schema) VALUES (?1,?2) ON CONFLICT(ledger) DO UPDATE SET row_schema=excluded.row_schema",[name,&d["row"].to_string()])?;
                Ledger::new(name).open(tx)?;
            } Ok(())
        }).map_err(failed)?;
        let mut prepared = Prepared {
            readers: Vec::new(),
            previous,
        };
        for d in declarations {
            match store.ledger(d["name"].as_str().unwrap()) {
                Ok(reader) => prepared.readers.push((d, Arc::new(reader))),
                Err(error) => {
                    self.undo(prepared);
                    return Err(failed(error));
                }
            }
        }
        Ok(prepared)
    }
    /// Puts back the row schemas that `prepared` replaced, so a refused
    /// module does not decide what its next version must be compatible with.
    pub(super) fn undo(&self, prepared: Prepared) {
        if prepared.previous.is_empty() {
            return;
        }
        let Some(store) = (self.state.open)() else {
            return;
        };
        let restored = store.write(|tx| {
            for (name, old) in &prepared.previous {
                match old {
                    Some(schema) => tx.execute(
                        "UPDATE cardo_ledger_schemas SET row_schema=?2 WHERE ledger=?1",
                        [name, schema],
                    )?,
                    None => {
                        tx.execute("DELETE FROM cardo_ledger_schemas WHERE ledger=?1", [name])?
                    }
                };
            }
            Ok(())
        });
        if let Err(error) = restored {
            cardo_runtime::perf::emit_log(json!({
                "ts": crate::log::now(), "level": "warn",
                "component": "modules", "event": "ledger.schema_not_restored",
                "data": {"message": error.to_string()}
            }));
        }
    }
    /// Serves what `prepared` holds in place of the module's ledgers so far.
    pub(super) fn activate(&self, directory: &str, prepared: Prepared) -> Result<(), Value> {
        if prepared.readers.is_empty() {
            self.remove(directory);
            return Ok(());
        }
        let mut active = lock(&self.state.active);
        let removed = active
            .keys()
            .filter(|name| name.starts_with(&format!("{directory}.")))
            .cloned()
            .collect::<Vec<_>>();
        let added = prepared.readers.iter().map(|(_,reader)| (
            reader.clone(),
            json!({"kind":"object","fields":{"kinds":{"kind":"array","items":{"kind":"string"}}}}),
            "append-only; rows retained after unload".to_string(),
        )).collect();
        if let Err(error) = self.state.sources.replace(&removed, added) {
            drop(active);
            self.undo(prepared);
            return Err(failed(error));
        }
        for name in removed {
            active.remove(&name);
        }
        for (d, _) in prepared.readers {
            active.insert(d["name"].as_str().unwrap().into(), d["row"].clone());
        }
        Ok(())
    }
    pub(super) fn remove(&self, directory: &str) {
        lock(&self.state.active).retain(|name, _| {
            if name.starts_with(&format!("{directory}.")) {
                self.state.sources.unregister(name);
                false
            } else {
                true
            }
        });
    }
}
impl Drop for Ledgers {
    fn drop(&mut self) {
        self.close();
    }
}
impl State {
    fn request(&self, request: &Value) -> Result<Value, Value> {
        let name = request["name"].as_str().unwrap_or("");
        let directory = request["directory"].as_str().unwrap_or("");
        let active = lock(&self.active);
        let schema=active.get(name).filter(|_|name.starts_with(&format!("{directory}."))).ok_or_else(||json!({"code":"source_unknown","message":format!("no declared ledger {name}"),"fix":"load the module declaring this ledger"}))?;
        let store = (self.open)().ok_or_else(|| failed("managed store did not open"))?;
        let ledger = Ledger::new(name);
        match request["op"].as_str() {
            Some("append") => {
                let row = &request["row"];
                let schema: Schema = serde_json::from_value(schema.clone()).map_err(failed)?;
                if !cardo_runtime::redproof::broken("ledger_invalid_row")
                    && let Err(bad) = schema.check(row, name)
                {
                    return Err(
                        json!({"code":"ledger_row_invalid","message":"the row fails its declared schema","fix":"append a row matching the declared ledger schema","violations":bad.iter().map(|v|violation(&v.path,&v.rule,&v.message,"append a value matching the ledger schema")).collect::<Vec<_>>()}),
                    );
                }
                let seq = store
                    .write(|tx| ledger.append(tx, name, &Default::default(), row))
                    .map_err(failed)?;
                let incarnation = store
                    .read(|conn| Ok(ledger.position(conn)?.incarnation))
                    .map_err(failed)?;
                Ok(json!({"incarnation":incarnation,"seq":seq}))
            }
            Some("read") => {
                let limit=request["limit"].as_u64().filter(|n|*n>0 && *n<=10000).ok_or_else(||json!({"code":"invalid_argument","message":"limit must be between 1 and 10000","fix":"pass limit=256 or another positive limit up to 10000"}))?;
                let after = &request["after"];
                let cursor = if after.is_null() {
                    0
                } else {
                    after["seq"].as_i64().filter(|n|*n>=0).ok_or_else(||json!({"code":"invalid_argument","message":"after needs an incarnation and nonnegative seq","fix":"pass the cursor returned by append or read"}))?
                };
                let reader = store.ledger(name).map_err(failed)?;
                let batch = reader
                    .read_after(cursor, &json!({}), limit as usize)
                    .map_err(failed)?;
                if !after.is_null() && after["incarnation"] != batch.incarnation {
                    return Err(
                        json!({"code":"lag","message":"cursor belongs to a different ledger incarnation","fix":"read without after to start again"}),
                    );
                }
                // No cursor starts at the oldest retained row.
                if !after.is_null()
                    && (cursor < batch.floor
                        || (batch.rows.is_empty() && cursor > batch.scanned_through))
                {
                    return Err(
                        json!({"code":"lag","message":"cursor lies outside the ledger's retained range","fix":"read without after to start again"}),
                    );
                }
                let rows:Vec<Value>=batch.rows.iter().map(|r|json!({"cursor":{"incarnation":batch.incarnation,"seq":r.seq},"row":r.payload})).collect();
                Ok(
                    json!({"rows":rows,"cursor":{"incarnation":batch.incarnation,"seq":batch.scanned_through}}),
                )
            }
            _ => Err(
                json!({"code":"invalid_argument","message":"unknown ledger operation","fix":"use append or read"}),
            ),
        }
    }
}
