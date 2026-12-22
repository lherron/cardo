//! Declarative app sources, on the existing ingest and program mechanisms.
use super::{Dirs, Program, Refused, lock, programs, violation};
use crate::parts::send_to as send;
use cardo_execution::program::{ProgramProcess, ProgramSpec};
use serde_json::{Value, json};
use std::{collections::BTreeSet, io::Write, path::Path, process::Stdio, sync::Arc};

pub(super) fn declarations(app: &Value) -> Result<Vec<Value>, Vec<Value>> {
    let Some(feeds) = app.get("feeds") else {
        return Ok(vec![]);
    };
    let mut bad = Vec::new();
    let mut names = BTreeSet::new();
    let Some(feeds) = feeds.as_array() else {
        return Err(vec![violation(
            "module.json.feeds",
            "feed_invalid",
            "feeds must be a list",
            "declare feeds as [{name, into, operation, source}]",
        )]);
    };
    for (i, f) in feeds.iter().enumerate() {
        let valid = f.as_object().is_some_and(|m| {
            m.keys()
                .all(|k| crate::authoring::find(crate::authoring::FEED_FIELDS, k).is_some())
        }) && ["name", "into", "operation"]
            .iter()
            .all(|k| f[*k].as_str().is_some_and(|s| !s.trim().is_empty()))
            && super::valid_graph(f["name"].as_str().unwrap_or(""))
            && names.insert(f["name"].as_str().unwrap_or(""))
            && f["source"].as_object().is_some_and(|s| {
                s.keys()
                    .all(|k| ["app", "owner", "ledger", "query"].contains(&k.as_str()))
            })
            && f["source"]["app"]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty())
            && (f["source"]
                .get("owner")
                .is_none_or(|o| o.is_null() || o.as_str().is_some_and(|s| !s.is_empty())))
            && !(f["source"].get("ledger").is_some() && f["source"].get("query").is_some())
            && f["source"].get("query").is_none_or(|q| {
                q.as_object().is_some_and(|q| {
                    q.keys()
                        .all(|k| ["type", "where", "graph"].contains(&k.as_str()))
                        && q.get("type").is_some_and(Value::is_string)
                        && q.get("where").is_none_or(Value::is_object)
                        && q.get("graph").is_none_or(Value::is_string)
                })
            })
            && (f["source"]["ledger"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
                ^ f["source"]["query"].is_object())
            && f.get("interval_ms").is_none_or(|v| {
                v.as_u64()
                    .is_some_and(|n| n >= cardo_runtime::ingest::MIN_INTERVAL_MS)
            });
        if !valid {
            bad.push(violation(&format!("module.json.feeds[{i}]"),"feed_invalid","invalid or duplicate feed declaration","declare a unique name, into graph, operation, and source {app, owner?, ledger} or {app, owner?, query: {type, where?, graph?}}"));
        }
    }
    if bad.is_empty() {
        Ok(feeds.clone())
    } else {
        Err(bad)
    }
}
fn declaration(checked: &super::Checked, feed: &Value) -> Value {
    let writes = feed.get("writes").cloned().unwrap_or_else(|| {
        json!(
            checked
                .types
                .iter()
                .filter(|t| t["natural_key"].as_array().is_some_and(|k| !k.is_empty()))
                .map(|t| t["name"].clone())
                .collect::<Vec<_>>()
        )
    });
    json!({
        "name":format!("{}.feed_{}.step",checked.name,feed["name"].as_str().unwrap_or("")),
        "description":"Consume another kernel through its declared source.",
        "kind":"ingest", "effect":"write", "fences":"document",
        "input":{"kind":"json"}, "output":{"kind":"json"}, "writes":writes
    })
}

/// Check feed-local contracts before a load changes the registry.
pub(super) fn check_mappers(dir: &Path, checked: &super::Checked) -> Result<(), Refused> {
    for feed in &checked.feeds {
        let bad = |code: &str, message: &str, fix: &str| {
            Refused::one(dir, "module.json.feeds", code, message.into(), fix.into())
        };
        if !checked.graphs.iter().any(|g| g["graph"] == feed["into"]) {
            return Err(bad(
                "graph_unknown",
                "feed destination is not one of this module's graphs",
                "declare the into graph in module.json.graphs",
            ));
        }
        if !checked.operations.iter().any(|o| {
            o["name"] == feed["operation"]
                && o["fences"] == "none"
                && o["effect"] == "read"
                && o["input"]["fields"]["rows"]["kind"] == "array"
                && o["input"]["required"]
                    .as_array()
                    .is_some_and(|r| r.iter().all(|f| f == "rows"))
                && o["long"] != true
        }) {
            return Err(bad(
                "feed_operation",
                "feed mapper must be an unfenced read handler taking rows: list",
                "declare @operation(NAME, graph=None, effect=\"read\") def mapper(rows: list) returning ingest edits",
            ));
        }
        let declared = declaration(checked, feed);
        let Some(writes) = declared["writes"].as_array().filter(|w| !w.is_empty()) else {
            return Err(bad(
                "feed_writes",
                "a feed has no keyed destination types",
                "declare a natural key and a family with a string source domain attribute on each destination type",
            ));
        };
        for written in writes {
            let Some(t) = checked.types.iter().find(|t| &t["name"] == written) else {
                return Err(bad(
                    "feed_writes",
                    "feed writes names no type in this module",
                    "name a keyed type declared by this module",
                ));
            };
            let source = checked
                .families
                .iter()
                .find(|f| f["name"] == t["family"])
                .map(|f| &f["domain_attributes"]["fields"]["source"]);
            if !t["natural_key"].as_array().is_some_and(|k| !k.is_empty())
                || source.is_none_or(|s| s["kind"] != "string")
            {
                return Err(bad(
                    "feed_writes",
                    "ingest writes keyed types with a string source domain attribute",
                    "declare natural_key and a family with domain_attributes.fields.source of kind string",
                ));
            }
        }
    }
    Ok(())
}

impl Dirs {
    pub(super) fn check_feeds(&self, dir: &Path, checked: &super::Checked) -> Result<(), Refused> {
        check_mappers(dir, checked)?;
        for feed in &checked.feeds {
            let pin = self.interpreter(dir)?;
            let worker = pin.worker("cardo.sources.app", &[]);
            let mut command = cardo_runtime::component_command(&worker.executable);
            command
                .args(["-m", &worker.module])
                .env("PYTHONPATH", &worker.python_path);
            #[cfg(windows)]
            command.env("PYTHONIOENCODING", "utf-8");
            let mut child = cardo_execution::command::spawn(
                command
                    .arg("--check")
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped()),
            )
            .map_err(|e| {
                Refused::one(
                    dir,
                    "feeds",
                    if cardo_execution::command::containment_failed(&e) {
                        "containment_unavailable"
                    } else {
                        "source_check"
                    },
                    e.to_string(),
                    "check the module's interpreter".into(),
                )
            })?;
            let config = json!({"source":feed["source"],"root":self.root});
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(config.to_string().as_bytes());
            }
            let out = child.wait_with_output().map_err(|e| {
                Refused::one(
                    dir,
                    "feeds",
                    "source_check",
                    e.to_string(),
                    "check the source process".into(),
                )
            })?;
            let result:Value=serde_json::from_slice(&out.stdout).unwrap_or(json!({"error":{"code":"source_check","message":String::from_utf8_lossy(&out.stderr)}}));
            if let Some(error) = result.get("error") {
                return Err(Refused::one(
                    dir,
                    "feeds.source",
                    error["code"].as_str().unwrap_or("source_check"),
                    error["message"]
                        .as_str()
                        .unwrap_or("source check failed")
                        .into(),
                    "name a live source and set source.owner when it has several owners".into(),
                ));
            }
        }
        Ok(())
    }
    pub(super) fn start_feeds(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        dir: &Path,
        checked: &super::Checked,
    ) -> Vec<Program> {
        checked
            .feeds
            .iter()
            .filter_map(|feed| {
                let pin = self.interpreter(dir).ok()?;
                let name = checked.name.clone();
                let binding = format!("{}.{}", name, feed["name"].as_str()?);
                let provider = format!("{name}.feed_{}", feed["name"].as_str()?);
                let operation = format!("{provider}.step");
                let declaration = declaration(checked, feed);
                let config = json!({
                    "declaration": declaration, "operation": feed["operation"],
                    "source": feed["source"], "root": self.root, "dir": dir,
                    "directory": name, "sources": super::process::sources(dir).ok()?
                });
                // Only the stream definition identifies the durable checkpoint.
                // Interpreter paths, captured code and the consumer's mount do
                // not: a graph moved to another app resumes the same stream.
                let attach = json!({
                    "document_id": feed["into"], "binding": binding, "operation": operation,
                    "config": {"source":feed["source"], "operation":feed["operation"]},
                    "interval_ms": feed["interval_ms"].as_u64()
                        .unwrap_or(cardo_runtime::ingest::MIN_INTERVAL_MS)
                });
                let contribute = programs::contribute(
                    client.owner_client().expect("single-owner feeds"),
                    self.staged_feeds.clone(),
                    (provider, name.clone()),
                    Default::default(),
                    None,
                );
                let own = client.owner_client().expect("single-owner feeds");
                let process = ProgramProcess::start(ProgramSpec {
                    contributions: Some(Arc::new(move |ops, caller| {
                        contribute(ops, caller)?;
                        send(&own, "ingest.attach", attach.clone())
                            .map(|_| ())
                            .map_err(|e| {
                                cardo_execution::program::ContributionError::Unavailable(format!(
                                    "attach feed: {e:?}"
                                ))
                            })
                    })),
                    worker: pin.worker("cardo.sources.app", &[]),
                    entry: "cardo.sources.app".into(),
                    config: Arc::new(move |_| Ok(config.clone())),
                    initial_restarts: 0,
                    alive_within: None,
                    stop_grace: super::PROGRAM_GRACE,
                    updated: Arc::new(|| {}),
                });
                Some(Program {
                    name: binding,
                    process,
                    last: json!({"state":"starting"}),
                    refusal: None,
                    source: vec![],
                })
            })
            .collect()
    }
    pub(super) fn stop_feeds(&self, client: &dyn crate::parts::DirectoryCommands, name: &str) {
        let feeds = lock(&self.loaded)
            .get_mut(name)
            .map(|l| std::mem::take(&mut l.feeds))
            .unwrap_or_default();
        for mut feed in feeds {
            // Detach before disabling the provider, keeping its committed cursor.
            feed.process.stop();
            let graphs = lock(&self.loaded)
                .get(name)
                .map(|dir| dir.graphs.clone())
                .unwrap_or_default();
            for graph in graphs {
                let _ = send(
                    client,
                    "ingest.detach",
                    json!({"document_id":graph,"binding":feed.name}),
                );
            }
            let suffix = feed
                .name
                .strip_prefix(&format!("{name}."))
                .unwrap_or(&feed.name);
            let _ = send(
                client,
                "registry.disable",
                json!({"provider":format!("{name}.feed_{suffix}")}),
            );
        }
    }
}

/// A stopped source is unavailable until its supervisor declares it again.
pub(super) struct Call(pub(super) programs::Call);
impl cardo_runtime::core_adapter::WorkerCall for Call {
    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: std::time::Duration,
    ) -> Result<Value, cardo_runtime::service::DispatchFailure> {
        self.0.call(operation, input, timeout).map_err(|mut error| {
            if matches!(error.code.as_str(), "program_unavailable" | "call_timeout") {
                error.code = "source_unavailable".into();
                error.message = "the kernel source is unavailable while its supervisor restarts it".into();
                error.details = json!({"violations":[violation("source", "source_unavailable", &error.message, "start the source mount; the supervisor retries with backoff")]});
            }
            error
        })
    }
    fn shutdown(&mut self) {}
}
