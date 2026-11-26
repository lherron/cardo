//! Operations projected into command words from live discovery (§5.5).

use crate::{
    Globals,
    args::Words,
    globals,
    out::{self, Fail},
    write,
};
use cardo_client::{Address, cli::Session};
use serde_json::{Map, Value, json};
use std::path::PathBuf;

/// Top-level-only commands do not occupy a verb under an addressed mount.
pub fn is_base_verb(word: &str) -> bool {
    cardo_app::RESERVED_NAMES.contains(&word)
        && !matches!(
            word,
            "ls" | "graphs"
                | "map"
                | "apps"
                | "new"
                | "serve"
                | "check"
                | "deps"
                | "run"
                | "python"
                | "stubs"
        )
}

pub fn command(app: &str, name: &str) -> Vec<String> {
    let mut words: Vec<String> = name.split('.').map(|s| s.replace('_', "-")).collect();
    if name.split('.').next() == Some(app) && words.len() > 1 && !is_base_verb(&words[1]) {
        words.remove(0);
    }
    words
}

fn flag(field: &str) -> String {
    format!("--{}", field.replace('_', "-"))
}

pub fn overview(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = std::iter::once("--help".into())
        .chain(words.iter().cloned())
        .collect::<Vec<_>>();
    resolved(s, &Globals::default(), &words, false)
}

pub fn run(options: &Globals, address: &Address, words: &[String]) -> Result<(), Fail> {
    let root = options.root();
    match Session::open(&root, address) {
        Ok(mut session) => resolved(&mut session, options, words, false),
        Err(error) => {
            // A trailing global root may be the only way to reach the catalogue.
            // Confirm its meaning against that catalogue before invoking anything.
            let suffix = words.iter().skip_while(|word| !word.starts_with('-'));
            let Ok((fallback, _)) = globals(suffix.cloned()) else {
                return Err(error.into());
            };
            if fallback.root.is_none() || fallback.root() == root {
                return Err(error.into());
            }
            let mut session = Session::open(&fallback.root(), address)?;
            resolved(&mut session, options, words, true)
        }
    }
}

fn resolved(
    s: &mut Session,
    options: &Globals,
    words: &[String],
    fallback: bool,
) -> Result<(), Fail> {
    let owner = s.owner()?;
    let catalog = s
        .read("registry.discover", json!({}), owner.as_deref())?
        .result;
    let prefix: Vec<String> = words
        .iter()
        .take_while(|w| !w.starts_with('-'))
        .cloned()
        .collect();
    let operations: Vec<_> = catalog["operations"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|op| Some((command(s.addr.app(), op["name"].as_str()?), op)))
        .collect();
    let matches: Vec<_> = operations
        .iter()
        .filter(|(cmd, _)| cmd.starts_with(&prefix))
        .collect();
    let help = words.iter().any(|w| w == "--help" || w == "-h");
    let exact: Vec<_> = matches.iter().filter(|(cmd, _)| cmd == &prefix).collect();
    if help || (exact.is_empty() && words.len() == prefix.len()) {
        let (suffix, _) = globals(words.iter().cloned())?;
        out::set_text(options.text || suffix.text);
        if matches.is_empty() {
            return Err(Fail::Usage(format!(
                "no declared command {}",
                prefix.join(" ")
            )));
        }
        let overview = prefix.is_empty();
        let base_provider =
            |entry: &Value| matches!(entry["provider"].as_str(), Some("cardo" | "kernel"));
        let commands: Vec<_> = matches.iter()
            .filter(|(_, op)| !overview || !base_provider(op))
            .map(|(cmd, op)| {
            let fields = op["input"]["fields"].as_object();
            let mut flags: Vec<_> = fields.into_iter().flatten().map(|(name, schema)| json!({
                "flag": flag(name), "kind": schema["kind"], "description": schema["description"],
                "required": op["input"]["required"].as_array().is_some_and(|a| a.contains(&json!(name))),
                "nullable": op["input"]["nullable"].as_array().is_some_and(|a| a.contains(&json!(name))),
                "repeats": schema["kind"] == "array"
            })).collect();
            if op["input"]["nullable"].as_array().is_some_and(|a| !a.is_empty()) {
                flags.push(json!({"flag":"--null", "kind":"field", "repeats":true, "description":"Pass explicit null for a nullable field by name."}));
            }
            if op["fences_on"] == "graph" {
                flags.push(json!({"flag":"--fence", "kind":"token", "description":"A fence returned by a read."}));
            }
            if has_file(&op["output"]) {
                flags.push(json!({"flag":"--out", "kind":"path", "description":"Copy the returned file to this local path."}));
            }
            let examples: Vec<_> = op["examples"].as_array().into_iter().flatten().map(|e| {
                    let mut command = example(s, cmd, &op["input"], &e["args"]);
                    if op["fences_on"] == "graph" {
                        command.push_str(" --fence TOKEN");
                    }
                    json!({"command": command, "note": e["note"]})
            }).collect();
            json!({"command": format!("cardo {} {}", s.at(owner.as_deref()), cmd.join(" ")),
                "operation": op["name"], "description": op["description"], "flags": flags,
                "fence": op["fences_on"], "out": has_file(&op["output"]), "examples": examples})
        }).collect();
        if overview {
            let address = s.at(s.addr.owner.as_deref());
            let types: Vec<_> = catalog["node_types"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|ty| !base_provider(ty))
                .collect();
            let base: Vec<_> = matches
                .iter()
                .filter(|(_, op)| base_provider(op))
                .map(|(cmd, _)| cmd.join(" "))
                .collect();
            #[derive(serde::Serialize)]
            struct MountHelp<'a> {
                read_first: String,
                commands: Vec<Value>,
                types: Vec<&'a Value>,
                base_verbs: Vec<String>,
            }
            out::print(&MountHelp {
                read_first: format!(
                    "Read cardo {address} card first, then cardo {address} describe NAME for one operation."
                ),
                commands,
                types,
                base_verbs: base,
            });
        } else {
            out::print(&json!({"commands": commands}));
        }
        return Ok(());
    }
    if exact.len() != 1 {
        return Err(Fail::Usage(format!(
            "{} is not one unambiguous declared command; use `op NAME JSON`",
            prefix.join(" ")
        )));
    }
    let (cmd, op) = exact[0];
    let fields = op["input"]["fields"].as_object();
    let global_root = fields.is_none_or(|fields| !fields.contains_key("root"));
    let global_text = fields.is_none_or(|fields| !fields.contains_key("text"));
    let mut valued = vec![
        "--fence".to_owned(),
        "--out".to_owned(),
        "--null".to_owned(),
    ];
    let mut switches = Vec::new();
    if global_root {
        valued.push("--root".into());
    }
    if global_text {
        switches.push("--text".into());
    }
    for (name, schema) in fields.into_iter().flatten() {
        if ["--fence", "--out", "--null", "--help"].contains(&flag(name).as_str()) {
            return Err(Fail::Usage(format!(
                "{} has a CLI control flag as a field; use `op NAME JSON`",
                op["name"]
            )));
        }
        if schema["kind"] == "boolean" {
            switches.push(flag(name));
        } else {
            valued.push(flag(name));
        }
    }
    let parsed = Words::parse(
        &cmd.join(" "),
        &words[cmd.len()..],
        &valued.iter().map(String::as_str).collect::<Vec<_>>(),
        &switches.iter().map(String::as_str).collect::<Vec<_>>(),
    )?;
    parsed.exactly(&cmd.join(" "), &[])?;
    let mut selected = options.clone();
    if global_root && let Some(root) = parsed.all("--root").last() {
        selected.root = Some((*root).into());
    }
    let root = selected.root();
    if root != s.root {
        if fallback {
            return Err(Fail::Usage("put the global --root before the mount to disambiguate it from the operation field".into()));
        }
        let address = s.addr.clone();
        *s = Session::open(&root, &address)?;
        return resolved(s, options, words, true);
    }
    out::set_text(selected.text || (global_text && parsed.has("--text")));
    let mut input = Map::new();
    for (name, schema) in fields.into_iter().flatten() {
        let flag = flag(name);
        if schema["kind"] == "boolean" {
            if parsed.has(&flag) {
                input.insert(name.clone(), json!(true));
            }
        } else if schema["kind"] == "array" {
            let values = parsed
                .all(&flag)
                .iter()
                .map(|raw| typed(&schema["items"], raw))
                .collect::<Result<Vec<_>, _>>()?;
            if !values.is_empty() {
                input.insert(name.clone(), json!(values));
            }
        } else if let Some(raw) = parsed.one(&flag)? {
            input.insert(name.clone(), typed(schema, raw)?);
        }
    }
    for name in parsed.all("--null") {
        if !op["input"]["nullable"]
            .as_array()
            .is_some_and(|a| a.contains(&json!(name)))
        {
            return Err(Fail::Usage(format!("{name:?} is not a nullable field")));
        }
        if input.insert(name.to_owned(), Value::Null).is_some() {
            return Err(Fail::Usage(format!("{name:?} was supplied more than once")));
        }
    }
    write::invoke(
        s,
        op["name"].as_str().unwrap(),
        input,
        parsed.one("--fence")?,
        parsed.one("--out")?,
    )
}

fn typed(schema: &Value, raw: &str) -> Result<Value, Fail> {
    let bad = || Fail::Usage(format!("{raw:?} is not a {}", schema["kind"]));
    Ok(match schema["kind"].as_str().unwrap_or("json") {
        "string" | "enum" | "reference" => json!(raw),
        "file_in" => {
            let path =
                std::fs::canonicalize(raw).map_err(|e| Fail::Usage(format!("{raw}: {e}")))?;
            json!({"path": path})
        }
        "integer" => json!(raw.parse::<i64>().map_err(|_| bad())?),
        "number" => {
            let n = raw.parse::<f64>().map_err(|_| bad())?;
            if !n.is_finite() {
                return Err(bad());
            }
            json!(n)
        }
        "boolean" => json!(raw.parse::<bool>().map_err(|_| bad())?),
        _ => serde_json::from_str(raw).map_err(|_| bad())?,
    })
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}
fn example(s: &Session, cmd: &[String], schema: &Value, args: &Value) -> String {
    let mut address = s.at(s.addr.owner.as_deref());
    if let Some(graph) = &s.addr.graph {
        address.push('/');
        address.push_str(graph);
    }
    let mut words = vec!["cardo".into(), quote(&address), cmd.join(" ")];
    for (name, value) in args.as_object().into_iter().flatten() {
        let field = &schema["fields"][name];
        if value.is_null()
            && schema["nullable"]
                .as_array()
                .is_some_and(|a| a.contains(&json!(name)))
        {
            words.push("--null".into());
            words.push(quote(name));
            continue;
        }
        let values = if field["kind"] == "array" {
            value.as_array().cloned().unwrap_or_default()
        } else {
            vec![value.clone()]
        };
        for v in values {
            if field["kind"] == "boolean" && v == false {
                continue;
            }
            words.push(flag(name));
            if field["kind"] != "boolean" {
                let text = if field["kind"] == "file_in" {
                    v["path"].as_str().unwrap_or("").to_owned()
                } else {
                    v.as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| v.to_string())
                };
                words.push(quote(&text));
            }
        }
    }
    words.join(" ")
}

pub fn has_file(schema: &Value) -> bool {
    schema["kind"] == "file_out"
        || schema["fields"]
            .as_object()
            .is_some_and(|f| f.values().any(has_file))
        || schema.get("items").is_some_and(has_file)
        || schema.get("values").is_some_and(has_file)
}

fn files<'a>(schema: &Value, result: &'a mut Value, found: &mut Vec<&'a mut Value>) {
    match schema["kind"].as_str() {
        Some("file_out") => found.push(result),
        Some("object") => {
            for (name, value) in result.as_object_mut().into_iter().flatten() {
                if let Some(field) = schema["fields"].get(name) {
                    files(field, value, found);
                }
            }
        }
        Some("array") => {
            for value in result.as_array_mut().into_iter().flatten() {
                files(&schema["items"], value, found);
            }
        }
        Some("map") => {
            // A nullable map's null entry holds no file.
            for value in result.as_object_mut().into_iter().flatten().map(|(_, v)| v) {
                if !value.is_null() {
                    files(&schema["values"], value, found);
                }
            }
        }
        _ => {}
    }
}

pub fn save_file(schema: &Value, result: &mut Value, output: &str) -> Result<(), Fail> {
    let mut found = Vec::new();
    files(schema, result, &mut found);
    if found.len() != 1 {
        return Err(Fail::Usage(format!(
            "--out needs exactly one returned file; got {}",
            found.len()
        )));
    }
    let file = &mut found[0];
    let source = file["path"]
        .as_str()
        .ok_or_else(|| Fail::Usage("file_out omitted path".into()))?;
    let destination = PathBuf::from(output);
    let destination = if destination.is_absolute() {
        destination
    } else {
        std::env::current_dir()
            .map_err(|e| Fail::Usage(e.to_string()))?
            .join(destination)
    };
    if std::fs::canonicalize(source).ok() != std::fs::canonicalize(&destination).ok()
        || !destination.exists()
    {
        std::fs::copy(source, &destination).map_err(|e| out::refused("file_copy_failed", "--out", &e.to_string(), "choose a writable output path; the result file remains at the kernel's returned path"))?;
    }
    **file = json!({"path": destination});
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A verb the CLI dispatches itself must be reserved, or an operation
    /// whose command words equal it is shadowed: `cardo read-aloud request`
    /// ran the CLI's `request` verb instead of `read-aloud.request`.
    #[test]
    fn every_dispatched_verb_is_reserved() {
        let source = include_str!("main.rs");
        let dispatched: Vec<&str> = source
            .lines()
            .filter_map(|line| line.trim_start().strip_prefix('"'))
            .filter_map(|rest| rest.split_once("\" =>").map(|(word, _)| word))
            .filter(|word| {
                word.starts_with(|c: char| c.is_ascii_lowercase())
                    && word.chars().all(|c| c.is_ascii_lowercase() || c == '-')
            })
            .collect();
        assert!(
            dispatched.contains(&"request") && dispatched.contains(&"watch"),
            "{dispatched:?}"
        );
        let unreserved: Vec<_> = dispatched
            .iter()
            .filter(|w| !cardo_app::RESERVED_NAMES.contains(w))
            .collect();
        assert!(
            unreserved.is_empty(),
            "dispatched but not in cardo_app::RESERVED_NAMES: {unreserved:?}"
        );
        assert_eq!(
            command("read-aloud", "read-aloud.request"),
            ["read-aloud", "request"]
        );
    }

    #[test]
    fn command_names_do_not_depend_on_other_declarations() {
        let names = ["notes.archive", "notes.status", "scenario.add_node"];
        let before: Vec<_> = names.iter().map(|n| command("notes", n)).collect();
        let mut expanded = names.to_vec();
        expanded.extend(["archive", "notes.archive.deep", "status"]);
        let after: Vec<_> = expanded.iter().map(|n| command("notes", n)).collect();
        assert_eq!(before, after[..names.len()]);
        assert_eq!(
            before,
            [
                vec!["archive"],
                vec!["notes", "status"],
                vec!["scenario", "add-node"]
            ]
        );
    }
}
