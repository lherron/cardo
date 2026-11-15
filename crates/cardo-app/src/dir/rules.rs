//! Directory rules use the same process as its handlers. Registry activation
//! swaps their process in the owner lane; each Graph resolves its rules at
//! validation time, including stages against a migration's proposed context.
use super::{Dirs, lock};
use cardo_core::graph::GraphValidator;
use cardo_core::{Refusal, Violation};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

impl Dirs {
    pub(crate) fn rules_changed(&self) -> Arc<dyn Fn(&str, bool, u64) + Send + Sync> {
        let active = self.rule_processes.clone();
        let staged = self.staged_rules.clone();
        let current = self.rules_generation.clone();
        Arc::new(move |provider, enabled, generation| {
            current.store(generation, std::sync::atomic::Ordering::SeqCst);
            let next = lock(&staged).remove(provider);
            let mut active = lock(&active);
            active.remove(provider);
            if enabled
                && let Some(next) = next
                && !next.rule_graphs().is_empty()
            {
                active.insert(provider.into(), next);
            }
        })
    }

    pub(crate) fn rules(&self, timeout: Duration) -> GraphValidator {
        let processes = self.rule_processes.clone();
        let staged = self.staged_rules.clone();
        let generation = self.rules_generation.clone();
        Arc::new(move |graph, nodes, changes, context| {
            let mut selected = lock(&processes).clone();
            // Only a proposed registry is ahead of the serving generation.
            // Live stages keep the active process even during a reload check.
            if context.generation() > generation.load(std::sync::atomic::Ordering::SeqCst) {
                for (provider, process) in lock(&staged).iter() {
                    selected.insert(provider.clone(), process.clone());
                }
            }
            let process = selected
                .values()
                .find(|p| p.rule_graphs().iter().any(|g| g == &graph.graph_id))
                .cloned()?;
            let input = json!({"snapshot": {
                "fence": graph,
                "nodes": nodes.values().map(|n| n.as_ref()).collect::<Vec<_>>()},
                "changes": {"created": changes.created, "changed": changes.changed,
                    "deleted": changes.deleted}});
            Some(match process.validate(input, timeout) {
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
            })
        })
    }
}
