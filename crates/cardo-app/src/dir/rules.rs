//! Directory rules use the same process as its handlers. Registry activation
//! swaps their process in the owner lane; each Graph resolves its rules at
//! validation time, including stages against a migration's proposed context.
use super::Dirs;
use cardo_core::graph::GraphValidator;
use cardo_core::{Refusal, Violation};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

impl Dirs {
    pub(crate) fn rules_from(
        select: Arc<
            dyn Fn(
                    &cardo_core::Context,
                )
                    -> std::collections::BTreeMap<String, Arc<super::process::HandlerProcess>>
                + Send
                + Sync,
        >,
        timeout: Duration,
    ) -> GraphValidator {
        Arc::new(move |graph, nodes, changes, context| {
            let selected = select(context);
            let process = selected
                .values()
                .find(|p| p.rule_graphs().iter().any(|g| g == &graph.graph_id))
                .cloned()?;
            let input = json!({"snapshot": {
                "fence": graph,
                "nodes": nodes.values().map(|n| n.as_ref()).collect::<Vec<_>>()},
                "changes": {"created": changes.created, "changed": changes.changed,
                    "deleted": changes.deleted}});
            Some(
                match process.validate(input, timeout, context.snapshot().clone()) {
                    Ok(value) => {
                        let violations: Vec<Violation> = value["violations"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .map(|v| {
                                Violation::new(
                                    v["path"].as_str().unwrap_or("rules.py"),
                                    v["rule"].as_str().unwrap_or("rules_refused"),
                                    v["message"]
                                        .as_str()
                                        .unwrap_or("rules.py refused the candidate"),
                                )
                                .with_fix(v["fix"].clone())
                            })
                            .collect();
                        match violations.first() {
                            None => Ok(()),
                            Some(first) => Err(Refusal::invalid_at(
                                first.rule.clone(),
                                first.message.clone(),
                                violations,
                            )),
                        }
                    }
                    Err(error) => {
                        let code = if error.code == "call_timeout" {
                            "rules_timeout"
                        } else {
                            &error.code
                        };
                        let mut violations: Vec<Violation> = error.details["violations"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .map(|v| {
                                Violation::new(
                                    "rules.py",
                                    code,
                                    v["message"].as_str().unwrap_or(&error.message),
                                )
                                .with_fix(v["fix"].clone())
                            })
                            .collect();
                        if violations.is_empty() {
                            violations.push(
                                Violation::new("rules.py", code, &error.message)
                                    .with_fix(json!("fix rules.py validate, then retry the call")),
                            );
                        }
                        Err(Refusal::invalid_at(
                            code,
                            format!("rules.py: {}", error.message),
                            violations,
                        ))
                    }
                },
            )
        })
    }
}
