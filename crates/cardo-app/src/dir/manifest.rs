use super::{
    Refused, Taken, feeds, interfaces, ledger, reload, sorted_files, valid_graph, valid_name,
    violation,
};
use crate::authoring::{self, GRAPH_FIELDS, LIMIT_FIELDS, MODULE_FIELDS};
use cardo_runtime::wire3::ModuleIdentity;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// A directory, read and checked.
#[derive(Clone)]
pub(super) struct Checked {
    pub(super) name: String,
    pub(super) identity: String,
    metadata: Option<Map<String, Value>>,
    pub(super) manifest: Value,
    pub(super) entry: Option<String>,
    pub(super) has_programs: bool,
    pub(super) checks: Vec<Value>,
    pub(super) version: Option<String>,
    pub(super) types: Vec<Value>,
    hierarchies: Vec<Value>,
    pub(super) families: Vec<Value>,
    pub(super) graphs: Vec<Value>,
    guides: Vec<Value>,
    pub(super) operations: Vec<Value>,
    pub(super) ledgers: Vec<Value>,
    pub(super) feeds: Vec<Value>,
    pub(super) interfaces: interfaces::Interfaces,
}

impl Checked {
    pub(super) fn module_identity(&self) -> ModuleIdentity {
        ModuleIdentity {
            name: self.name.clone(),
            metadata: self.metadata.clone().unwrap_or_default(),
        }
    }

    pub(super) fn check_ordered(&self, dir: &Path) -> Result<(), Refused> {
        let violations: Vec<_> = [
            (!self.graphs.is_empty(), "module.json.graphs", "graphs"),
            (!self.ledgers.is_empty(), "ledgers", "module ledgers"),
            (!self.feeds.is_empty(), "module.json.feeds", "feeds"),
            (
                self.has_programs || !sorted_files(&dir.join("programs"), "py").is_empty(),
                if self.entry.is_some() {
                    "module.json.entry"
                } else {
                    "programs"
                },
                "supervised programs",
            ),
        ]
        .into_iter()
        .filter(|(present, _, _)| *present)
        .map(|(_, path, contribution)| {
            violation(
                path,
                "ordered_module_ineligible",
                &format!("a module in ordered watched roots cannot declare {contribution}"),
                "move the module out of discovery and load it explicitly",
            )
        })
        .collect();
        if violations.is_empty() {
            Ok(())
        } else {
            Err(Refused::new(dir, violations))
        }
    }

    /// Every interface definition, by name, for the handler process: an
    /// `@operation` of a defined name takes its declaration from here.
    pub(super) fn definitions(&self) -> Value {
        json!(self.interfaces.definitions)
    }

    /// Adds the command-bound operations to what the handlers declared, and
    /// returns a violation for each definition nothing implements and each
    /// bound operation the app already serves.
    pub(super) fn bind_operations(&mut self, taken: &Taken) -> Vec<Value> {
        let mut violations = self
            .interfaces
            .unimplemented(&self.operations, self.has_programs);
        let bound = self.interfaces.bound_operations();
        violations.extend(taken.operations(&bound));
        self.operations.extend(bound);
        #[cfg(not(feature = "store"))]
        for op in &self.operations {
            if !op["idempotency"].is_null() {
                violations.push(violation(
                    op["name"].as_str().unwrap_or("operations"),
                    "store_unavailable",
                    "declared idempotency requires a durable store",
                    "enable the cardo-app store feature",
                ));
            }
        }
        violations
    }

    pub(super) fn check_checks(&self, dir: &Path) -> Result<(), Refused> {
        let missing: Vec<Value> = self
            .types
            .iter()
            .filter(|t| t["validate"] == true)
            .filter(|t| !self.checks.iter().any(|c| c["name"] == t["name"]))
            .map(|t| {
                violation(
                    &format!("type:{}", t["name"].as_str().unwrap_or("")),
                    "check_missing",
                    "validate: true requires a check of the type's own name",
                    "declare that check in checks/*.py, or remove validate: true",
                )
            })
            .collect();
        if missing.is_empty() {
            Ok(())
        } else {
            Err(Refused::new(dir, missing))
        }
    }

    /// The provider as the owner's `registry.enable` takes it, in the
    /// owner's own spelling (`fences: document`).
    pub(super) fn provider(&self) -> Value {
        let operations: Vec<Value> = self
            .operations
            .iter()
            .map(|op| {
                let mut op = op.clone();
                if op["fences"] == "graph" {
                    op["fences"] = json!("document");
                }
                op
            })
            .collect();
        let mut provider = json!({"provider": self.identity, "version": self.version.as_deref().unwrap_or("0.0.0"),
            "module": self.name, "node_types": self.types, "operations": operations});
        if let Some(metadata) = &self.metadata {
            provider["metadata"] = json!(metadata);
        }
        if !self.checks.is_empty() {
            provider["checks"] = json!(self.checks);
        }
        if !self.hierarchies.is_empty() {
            provider["hierarchies"] = json!(self.hierarchies);
        }
        if !self.families.is_empty() {
            provider["node_families"] = json!(self.families);
        }
        if !self.guides.is_empty() {
            provider["guides"] = json!(self.guides);
        }
        provider
    }
}

/// The module's manifest file: `module.json` when it exists, otherwise
/// `app.json`, its earlier name. A directory is a module when the path this
/// returns exists.
pub fn manifest_path(dir: &Path) -> PathBuf {
    let preferred = dir.join("module.json");
    if preferred.exists() {
        preferred
    } else {
        dir.join("app.json")
    }
}

/// The manifest a message names: `app.json` only when that is the one file
/// the module has, and `module.json` otherwise.
pub(crate) fn manifest_name(dir: &Path) -> &'static str {
    if !dir.join("module.json").exists() && dir.join("app.json").exists() {
        "app.json"
    } else {
        "module.json"
    }
}

/// The manifest's `limits.long_calls`: the tracked calls a module may run at
/// once.
pub(super) fn long_calls(dir: &Path) -> usize {
    std::fs::read(manifest_path(dir))
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|app| app["limits"]["long_calls"].as_u64())
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(8)
}

/// Reads `dir` with the same admission for live and offline own directories.
pub(super) fn check_for(
    dir: &Path,
    own_app: Option<&str>,
    vars: &interfaces::Vars,
    reserved: &BTreeSet<String>,
) -> Result<Checked, Refused> {
    let mut bad = Vec::new();
    let mut push = |path: &str, rule: &str, message: String, fix: &str| {
        bad.push(violation(path, rule, &message, fix))
    };
    let manifest_file = manifest_path(dir);
    if own_app.is_some() && !manifest_file.exists() {
        return Err(Refused::one(
            dir,
            "module.json",
            "app_json_missing",
            "module.json is missing".into(),
            "add module.json with a name matching the directory".into(),
        ));
    }
    let manifest_name = manifest_name(dir);
    if dir.join("module.json").exists() && dir.join("app.json").exists() {
        return Err(Refused::one(
            dir,
            "module.json",
            "app_json_invalid",
            "both module.json and app.json are present".into(),
            "keep one module manifest".into(),
        ));
    }
    let app = std::fs::read(&manifest_file).map_err(|error| {
        Refused::one(
            dir,
            manifest_name,
            "app_json_missing",
            format!("{manifest_name}: {error}"),
            "add a module.json with at least {\"name\": \"<module name>\"}".into(),
        )
    })?;
    let app: Map<String, Value> = serde_json::from_slice(&app).map_err(|error| {
        Refused::one(
            dir,
            manifest_name,
            "app_json_invalid",
            format!("{manifest_name}: {error}"),
            "write module.json as one JSON object with at least {\"name\": \"<module name>\"}"
                .into(),
        )
    })?;
    let entry = app
        .get("entry")
        .and_then(Value::as_str)
        .filter(|entry| {
            entry.split('.').all(|part| {
                part.as_bytes()
                    .first()
                    .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
                    && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            })
        })
        .map(str::to_owned);
    if app.contains_key("entry") && entry.is_none() {
        push(
            "module.json.entry",
            "invalid_field",
            "entry must be a dotted Python import path".into(),
            "name an importable Python file by its dotted import path, for example package.main",
        );
    }
    for key in app.keys() {
        if authoring::find(MODULE_FIELDS, key).is_none() {
            push(
                &format!("module.json.{key}"),
                "unknown_field",
                format!("module.json has no field {key:?}"),
                &format!(
                    "remove it; module.json takes {} (cardo help modules)",
                    authoring::names(MODULE_FIELDS)
                ),
            );
        }
    }
    let name = app
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if name.is_empty() {
        push(
            "module.json.name",
            "name_missing",
            "module.json names no module".into(),
            "add \"name\": \"<module name>\"",
        );
    } else if crate::RESERVED_NAMES.contains(&name.as_str()) {
        push(
            "module.json.name",
            "name_reserved",
            format!("{name:?} is a cardo command or base verb, so it cannot name a module"),
            "rename the module, for example by adding a word: \"my-notes\"",
        );
    } else if !valid_name(&name) && name.contains('.') {
        // A dotted name is the common case when a provider moves over from a
        // product namespace, so say why '.' is refused and what to use.
        let hyphenated = name.replace('.', "-");
        push(
            "module.json.name",
            "name_invalid",
            format!(
                "{name:?} is not a module name: '.' joins a module's name to its \
                 declarations (\"{hyphenated}.<type>\"), so it cannot appear in the name itself"
            ),
            &format!(
                "name it {hyphenated:?} (lowercase letters, digits, '-' and '_', starting with a letter) \
                 and prefix its declarations with \"{hyphenated}.\""
            ),
        );
    } else if !valid_name(&name) {
        push(
            "module.json.name",
            "name_invalid",
            format!("{name:?} is not a module name"),
            "name it with lowercase letters, digits, '-' and '_', starting with a letter",
        );
    }
    let metadata = match app.get("metadata") {
        None => None,
        Some(Value::Object(object)) => Some(object.clone()),
        Some(_) => {
            push(
                "module.json.metadata",
                "invalid_field",
                "metadata is not an object".into(),
                "write metadata as a JSON object",
            );
            None
        }
    };
    // An own module may name its declarations under any interface that is
    // not reserved (`docs/cardo-lattice-v1.md` §3.5.1); any other module only
    // under its own name.
    let allowed = |n: &str| {
        n.starts_with(&format!("{name}."))
            || own_app.is_some_and(|_| {
                n.split_once('.')
                    .is_some_and(|(first, rest)| !rest.is_empty() && !reserved.contains(first))
            })
    };
    let version = match app.get("version") {
        None => None,
        Some(Value::String(v)) => Some(v.clone()),
        Some(_) => {
            push(
                "module.json.version",
                "invalid_field",
                "version is not a string".into(),
                "write the version as a string, \"0.1.0\"",
            );
            None
        }
    };
    if let Some(protocol) = app.get("protocol")
        && protocol != &json!(3)
    {
        push(
            "module.json.protocol",
            "protocol_mismatch",
            format!("protocol {protocol} is not 3"),
            "write \"protocol\": 3, the protocol this cardo serves",
        );
    }
    let mut graphs = Vec::new();
    match app.get("graphs") {
        None => {}
        Some(Value::Array(list)) => {
            for (i, graph) in list.iter().enumerate() {
                let at = format!("module.json.graphs[{i}]");
                let Some(fields) = graph.as_object() else {
                    push(
                        &at,
                        "invalid_field",
                        "a graph is an object".into(),
                        "write {\"graph\": \"<name>\"}",
                    );
                    continue;
                };
                for key in fields.keys() {
                    if authoring::find(GRAPH_FIELDS, key).is_none() {
                        push(
                            &format!("{at}.{key}"),
                            "unknown_field",
                            format!("a graph has no field {key:?}"),
                            &format!("a graph takes {}", authoring::names(GRAPH_FIELDS)),
                        );
                    }
                }
                match fields.get("graph").and_then(Value::as_str) {
                    Some(g) if valid_graph(g) => {}
                    _ => push(
                        &format!("{at}.graph"),
                        "invalid_field",
                        "graph names no valid graph".into(),
                        "name it with letters, digits, '-', '_' and '.'",
                    ),
                }
                match fields.get("durability").and_then(Value::as_str) {
                    None | Some("per_commit") | Some("explicit_save") => {}
                    Some(other) => push(
                        &format!("{at}.durability"),
                        "invalid_field",
                        format!("durability {other:?}"),
                        "write per_commit or explicit_save",
                    ),
                }
                graphs.push(graph.clone());
            }
        }
        Some(_) => push(
            "module.json.graphs",
            "invalid_field",
            "graphs is not a list".into(),
            "write graphs as a list of {\"graph\": \"<name>\"}",
        ),
    }
    let feeds = match feeds::declarations(&Value::Object(app.clone())) {
        Ok(feeds) => feeds,
        Err(violations) => {
            bad.extend(violations);
            Vec::new()
        }
    };
    let mut push = |path: &str, rule: &str, message: String, fix: &str| {
        bad.push(violation(path, rule, &message, fix))
    };
    match app.get("limits") {
        None => {}
        Some(Value::Object(limits)) => {
            for (key, value) in limits {
                let at = format!("module.json.limits.{key}");
                match key.as_str() {
                    "batch_seconds" => {
                        if !value.as_u64().is_some_and(|n| n > 0) {
                            push(
                                &at,
                                "invalid_field",
                                format!("batch_seconds {value} is not a positive whole number"),
                                "write the deadline of one graph.batch in whole seconds, for example 30",
                            );
                        }
                    }
                    "long_calls" => {
                        if !value
                            .as_u64()
                            .is_some_and(|n| n > 0 && usize::try_from(n).is_ok())
                        {
                            push(
                                &at,
                                "invalid_field",
                                "long_calls is not a positive whole number".into(),
                                "write a positive whole number, for example 8",
                            );
                        }
                    }
                    _ => push(
                        &at,
                        "unknown_field",
                        format!("limits has no field {key:?}"),
                        &format!("limits takes {}", authoring::names(LIMIT_FIELDS)),
                    ),
                }
            }
        }
        Some(_) => push(
            "module.json.limits",
            "invalid_field",
            "limits is not an object".into(),
            "write limits as {\"batch_seconds\": 30}",
        ),
    }
    if let Some(python) = app.get("python")
        && !python
            .as_object()
            .is_some_and(|p| p.keys().all(|k| k == "minimum"))
    {
        push(
            "module.json.python",
            "invalid_field",
            "python takes only minimum".into(),
            "write \"python\": {\"minimum\": \"3.11\"}",
        );
    }
    let ledgers = match ledger::declarations(dir, &name) {
        Ok(ledgers) => ledgers,
        Err(refused) => {
            for v in refused.violations {
                push(
                    v["path"].as_str().unwrap_or(""),
                    v["rule"].as_str().unwrap_or(""),
                    v["message"].as_str().unwrap_or("").into(),
                    v["fix"].as_str().unwrap_or("fix the ledger declaration"),
                );
            }
            Vec::new()
        }
    };
    // types/*.json: one type, or {node_types, node_families, hierarchies}.
    let mut types = Vec::new();
    let mut hierarchies = Vec::new();
    let mut families = Vec::new();
    for file in sorted_files(&dir.join("types"), "json") {
        let at = format!(
            "types/{}",
            file.file_name().unwrap_or_default().to_string_lossy()
        );
        let parsed: Value = match std::fs::read(&file)
            .map_err(|e| e.to_string())
            .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
        {
            Ok(value) => value,
            Err(error) => {
                push(
                    &at,
                    "type_invalid",
                    format!("{at}: {error}"),
                    "make the file one JSON object: a type, or {node_types, node_families, hierarchies}",
                );
                continue;
            }
        };
        let (file_types, file_hierarchies, file_families) = if parsed.get("payload").is_some() {
            (vec![parsed], vec![], vec![])
        } else {
            let list = |key: &str| parsed[key].as_array().cloned().unwrap_or_default();
            (
                list("node_types"),
                list("hierarchies"),
                list("node_families"),
            )
        };
        for mut t in file_types {
            let type_name = t["name"].as_str().unwrap_or("").to_string();
            if !allowed(&type_name) {
                push(
                    &format!("{at}.name"),
                    "foreign_prefix",
                    format!("type {type_name:?} is not named {name}.<type>"),
                    &format!(
                        "name it {name}.{}: only the kernel's own modules may use the kernel's name",
                        type_name.rsplit('.').next().unwrap_or("thing")
                    ),
                );
            }
            if t.get("schema_version").is_none() {
                t["schema_version"] = json!(1);
            }
            // A directory's types admit the generic node.* verbs unless
            // they say `handlers_only` (§3.2).
            match t.get("edits").and_then(Value::as_str) {
                None | Some("generic") => t["edits"] = json!("generic"),
                Some("handlers_only") => {
                    t.as_object_mut().map(|m| m.remove("edits"));
                }
                Some(other) => push(
                    &format!("{at}.edits"),
                    "invalid_field",
                    format!("edits {other:?}"),
                    "write generic (the default) or handlers_only",
                ),
            }
            types.push(t);
        }
        for h in file_hierarchies.iter().chain(&file_families) {
            let n = h["name"].as_str().unwrap_or("");
            if !allowed(n) {
                push(
                    &at,
                    "foreign_prefix",
                    format!("{n:?} is not named {name}.<name>"),
                    "prefix it with the module's name; only the kernel's own modules may use the kernel's name",
                );
            }
        }
        hierarchies.extend(file_hierarchies);
        families.extend(file_families);
    }
    let mut guides = Vec::new();
    for file in sorted_files(&dir.join("guides"), "md") {
        let stem = file
            .file_stem()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        match std::fs::read_to_string(&file) {
            Ok(text) => guides.push(json!({"name": stem, "text": text})),
            Err(error) => push(
                &format!("guides/{stem}.md"),
                "guide_unreadable",
                error.to_string(),
                "make the guide readable UTF-8",
            ),
        }
    }
    let interfaces = {
        let mut push = |path: &str, rule: &str, message: String, fix: &str| {
            bad.push(violation(path, rule, &message, fix))
        };
        interfaces::read(
            dir,
            &name,
            own_app,
            interfaces::implements(&app),
            vars,
            &mut push,
            reserved,
        )
    };
    if !bad.is_empty() {
        return Err(Refused::new(dir, bad).with_version(version));
    }
    Ok(Checked {
        has_programs: entry.is_some() || !reload::program_files(dir).is_empty(),
        entry,
        manifest: Value::Object(app),
        interfaces,
        identity: own_app.map_or_else(|| name.clone(), |app| format!("{app}.{name}")),
        metadata,
        checks: Vec::new(),
        name,
        version,
        types,
        hierarchies,
        families,
        graphs,
        guides,
        operations: Vec::new(),
        ledgers,
        feeds,
    })
}
