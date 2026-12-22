//! Validate provider answers and commit them at the binding cursor.

use super::edits::{
    Key, Quarantined, decode_ingest_edits, edit_key, expire, isolation_units, order_remove_runs,
    quarantine, stamped, stamped_node,
};
use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    cursor: Value,
    edits: Vec<Value>,
    more: bool,
    /// Why, as the provider says (`docs/cardo-wire-v3.md` §18): carried on the receipt and
    /// on ingest.settled.
    #[serde(default)]
    cause: Option<Value>,
    /// Required from an operation that declares `reports_catch_up`
    /// (projections v1 §5).
    #[serde(default)]
    caught_up: Option<bool>,
    /// The position a resumed binding catches up to, sampled once.
    #[serde(default)]
    catch_up_target: Option<Value>,
}

/// A resync page's answer (projections v1 §2.1): its edits, and the next
/// page's token or `null` after the last page.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PageBatch {
    edits: Vec<Value>,
    next: Value,
}

/// A step's or a page's answer, as the commit reads it.
struct Answer {
    cursor: Value,
    edits: Vec<Value>,
    more: bool,
    cause: Option<Value>,
    caught_up: Option<bool>,
    catch_up_target: Option<Value>,
    /// A page's next token; `None` after the last page, and for a step.
    next: Option<Value>,
}

impl Answer {
    fn parse(reply: Value, page: bool, reports: bool) -> Result<Self, DispatchFailure> {
        let invalid = |message: &str| failure("worker_result_invalid", message);
        if page {
            let batch: PageBatch =
                serde_json::from_value(reply).map_err(|e| invalid(&e.to_string()))?;
            return Ok(Self {
                cursor: Value::Null,
                edits: batch.edits,
                more: false,
                cause: None,
                caught_up: None,
                catch_up_target: None,
                next: (!batch.next.is_null()).then_some(batch.next),
            });
        }
        let batch: Batch = serde_json::from_value(reply).map_err(|e| invalid(&e.to_string()))?;
        if batch.cursor.is_null() {
            return Err(invalid("an ingest result has a cursor"));
        }
        let caught_up =
            if !reports {
                None
            } else if broken("more_means_caught_up") {
                Some(!batch.more)
            } else {
                Some(batch.caught_up.ok_or_else(|| {
                    invalid("an operation that reports catch-up answers caught_up")
                })?)
            };
        Ok(Self {
            cursor: batch.cursor,
            edits: batch.edits,
            more: batch.more,
            cause: batch.cause,
            caught_up,
            catch_up_target: batch.catch_up_target,
            next: None,
        })
    }
}

/// What a committed run changes in its binding's scheduling state.
struct Progress {
    caught_up: Option<bool>,
    upserted: Vec<Key>,
    added: u64,
    /// A page's next token (`null` after the last); `None` for a step.
    page: Option<Value>,
    last_page: bool,
    removed: usize,
}

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// §3.3 steps 3–6: stage the edits plus the cursor under the cursor
    /// fence and commit, inside the lane. Every commit also carries the
    /// binding's live-set sweep (projections v1 §4), and a resync pass's
    /// last page removes what the pass didn't record (§2.1).
    pub(super) fn commit_run(
        &mut self,
        run: RunResult,
        changes: &mut Vec<AdapterChange>,
    ) -> Settled {
        let error = |code: &str, message: &str| Settled::Error {
            code: code.into(),
            message: message.into(),
        };
        if self.registry.generation() != run.generation {
            return Settled::Discarded {
                reason: "the registry generation moved during the call".into(),
            };
        }
        let reply = match run.reply {
            Ok(reply) => reply,
            Err(failure) => return error(&failure.code, &failure.message),
        };
        match self.graphs.get(&run.key.0) {
            Some(graph) if graph.session() == run.session => {}
            _ => {
                return Settled::Discarded {
                    reason: "the document was closed or reopened during the call".into(),
                };
            }
        }
        let page = matches!(run.kind, RunKind::Page(_));
        if !page && let Some(reason) = reset_reason(&reply) {
            if self.ingest.reset_again(&run.key) {
                return error(
                    "ingest_reset_loop",
                    "the provider asked for a reset again right after one",
                );
            }
            self.ingest.reset_reason(&run.key, reason);
            self.ingest.bump_epoch(&run.key);
            return match self.reset_commit(&run.key, changes) {
                Ok(receipt_id) => Settled::Reset { receipt_id },
                Err(failure) => error(&failure.code, &failure.message),
            };
        }
        let answer = match Answer::parse(reply, page, run.reports) {
            Ok(answer) => answer,
            Err(failure) => return error(&failure.code, &failure.message),
        };
        if answer.catch_up_target.is_some() {
            self.ingest
                .report_catch_up(&run.key, answer.catch_up_target.clone(), false);
        }
        if answer.edits.len() > INGEST_LIMIT {
            return error(
                "ingest_edit_refused",
                &format!(
                    "{} edits exceed the limit {INGEST_LIMIT}",
                    answer.edits.len()
                ),
            );
        }
        let context = self.context();
        let now = crate::clock::millis((self.clock)());
        let sweep = !broken("skip_sweep");
        let mut edits =
            match decode_ingest_edits(answer.edits, &run.writes, &run.key.1).and_then(|edits| {
                if sweep {
                    expire(edits, now, &context)
                } else {
                    Ok(edits)
                }
            }) {
                Ok(edits) => edits,
                Err(failure) => return error(&failure.code, &failure.message),
            };
        // A binding removes only what it holds or what no binding holds. Two
        // bindings can project one natural key (one source holds a stale copy
        // of a record another source owns); either's remove, explicit or
        // expired, would delete the other's live node and refuse on its children.
        let foreign: BTreeSet<Key> = self
            .graphs
            .get(&run.key.0)
            .expect("checked document")
            .graph_data()
            .nodes()
            .values()
            .filter(|node| {
                node.domain_attributes
                    .get("source")
                    .and_then(Value::as_str)
                    .is_some_and(|source| source != run.key.1)
            })
            .filter_map(|node| stamped_node(node, &context).map(|stamped| stamped.key))
            .collect();
        edits.retain(|edit| {
            !matches!(edit, CoreEdit::RemoveByKey { .. })
                || edit_key(edit, &context).is_none_or(|key| !foreign.contains(&key))
        });
        let touched: BTreeSet<Key> = edits
            .iter()
            .filter_map(|edit| edit_key(edit, &context))
            .collect();
        let upserted: Vec<Key> = edits
            .iter()
            .filter(|edit| matches!(edit, CoreEdit::Upsert { .. }))
            .filter_map(|edit| edit_key(edit, &context))
            .collect();
        let graph = self.graphs.get(&run.key.0).expect("checked document");
        let stamped = stamped(graph, &run.key.1, &context);
        let previous_quarantine = quarantine(graph, &run.key.1, &context);
        let mut next_quarantine = previous_quarantine.clone();
        let held: BTreeSet<&Key> = stamped.iter().map(|node| &node.key).collect();
        let added = upserted.iter().filter(|key| !held.contains(key)).count() as u64;
        let mut removes = Vec::new();
        for node in &stamped {
            if touched.contains(&node.key) {
                continue;
            }
            if sweep && node.live_until.is_some_and(|at| at <= now) {
                removes.push(node.remove());
            }
        }
        // The last page: every stamped node the pass never saw is gone.
        let last_page = page && answer.next.is_none();
        let mut unrecorded = BTreeSet::new();
        if last_page && let Some(pass) = self.ingest.pass(&run.key) {
            for node in &stamped {
                let expired = sweep && node.live_until.is_some_and(|at| at <= now);
                if !touched.contains(&node.key)
                    && !expired
                    && !pass.recorded.contains(&node.key)
                    && !previous_quarantine.contains_key(&node.key)
                {
                    removes.push(node.remove());
                    unrecorded.insert(node.key.clone());
                }
            }
        }
        let cursor_changed =
            !page && run.read.as_ref().map(|(cursor, _)| cursor) != Some(&answer.cursor);
        let mut count = edits.len() + removes.len();
        edits.extend(removes);
        order_remove_runs(&mut edits, graph, &context);
        // Clear only nodes whose own edits commit. A pass can also retire
        // an absent key it never re-emitted, including on a metadata-only Page.
        if !next_quarantine.is_empty() {
            let edited: BTreeSet<Key> = edits
                .iter()
                .filter_map(|edit| edit_key(edit, &context))
                .collect();
            let existing: BTreeSet<Key> = if last_page {
                graph
                    .graph_data()
                    .nodes()
                    .values()
                    .filter_map(|node| stamped_node(node, &context).map(|node| node.key))
                    .collect()
            } else {
                BTreeSet::new()
            };
            next_quarantine.retain(|key, _| {
                !edited.contains(key)
                    && !(last_page
                        && !existing.contains(key)
                        && self
                            .ingest
                            .pass(&run.key)
                            .is_some_and(|pass| !pass.recorded.contains(key))
                        && !touched.contains(key))
            });
        }
        let quarantine_changed = next_quarantine != previous_quarantine;
        let mut progress = Progress {
            caught_up: answer.caught_up,
            upserted,
            added,
            page: page.then(|| answer.next.clone().unwrap_or(Value::Null)),
            last_page,
            removed: unrecorded.len(),
        };
        if edits.is_empty() && !cursor_changed && !quarantine_changed {
            self.progress(&run.key, progress);
            return Settled::Unchanged;
        }
        let id = cursor_id(&run.key.1);
        let cursor_value = if page {
            run.read
                .as_ref()
                .map_or(Value::Null, |(cursor, _)| cursor.clone())
        } else {
            answer.cursor.clone()
        };
        let cursor_put = |quarantine: &BTreeMap<Key, Quarantined>| {
            let mut payload = json!({"binding": run.key.1, "operation": run.operation,
                "cursor": cursor_value, "config": run.config});
            if !quarantine.is_empty() {
                payload["quarantine"] = json!(quarantine.values().collect::<Vec<_>>());
            }
            CoreEdit::PutById {
                id: id.clone(),
                type_name: INGEST_CURSOR_TYPE.into(),
                payload,
                domain: json!({}),
            }
        };
        if !page || quarantine_changed {
            edits.push(cursor_put(&next_quarantine));
        }
        let read = match &run.read {
            Some((_, revision)) => ReadPredicate::Node {
                id: id.clone(),
                revision: *revision,
            },
            None => ReadPredicate::Absent { id: id.clone() },
        };
        let target = Target::Fence(Fence::NodeScoped(NodeScopedFence {
            graph_id: run.key.0.clone(),
            session: run.session,
            reads: vec![read],
        }));
        let graph = self.graphs.get_mut(&run.key.0).expect("checked document");
        let origin = Origin::new(run.operation.clone(), "ingest").with_cause(answer.cause.clone());
        let initial = stage_ingest(graph, &target, edits, origin.clone(), &context);
        let mut quarantined = 0;
        let staged = match initial {
            Ok(stage) => Ok(stage),
            Err((refusal, mut edits)) if edit_refusal(&refusal) => {
                // The fast path did no partitioning or edit cloning. Only
                // after an edit refusal recover its original batch here.
                edits.retain(|edit| !matches!(edit, CoreEdit::PutById { .. }));
                let units = isolation_units(&edits, graph, &context);
                let mut passing = BTreeSet::new();
                let mut refused_keys = BTreeSet::new();
                let mut partial_quarantine = previous_quarantine.clone();
                for unit in units {
                    let batch = unit.iter().map(|index| edits[*index].clone()).collect();
                    match stage_ingest(graph, &target, batch, origin.clone(), &context) {
                        Ok(_) => passing.extend(unit),
                        Err((unit_refusal, _)) if edit_refusal(&unit_refusal) => {
                            let failed = refused(unit_refusal);
                            for index in unit {
                                let edit = &edits[index];
                                let Some(key) = edit_key(edit, &context) else {
                                    continue;
                                };
                                // Multiple edits to one node count as one attempt.
                                if !refused_keys.insert(key.clone()) {
                                    continue;
                                }
                                let (type_name, fields) = match edit {
                                    CoreEdit::Upsert { type_name, key, .. }
                                    | CoreEdit::RemoveByKey { type_name, key } => (type_name, key),
                                    _ => unreachable!("decoded ingest edit"),
                                };
                                let entry =
                                    partial_quarantine
                                        .entry(key)
                                        .or_insert_with(|| Quarantined {
                                            type_name: type_name.clone(),
                                            key: fields.clone(),
                                            error: json!({}),
                                            since_ms: now,
                                            last_ms: now,
                                            attempts: 0,
                                        });
                                entry.error =
                                    json!({"code": failed.code, "message": failed.message});
                                entry.last_ms = now;
                                entry.attempts = entry.attempts.saturating_add(1);
                            }
                        }
                        Err((failure, _)) => return error_from_refusal(failure),
                    }
                }
                // Keep successful-node and final-pass recovery decisions, but
                // never clear a node whose unit just refused.
                partial_quarantine.retain(|key, _| {
                    refused_keys.contains(key)
                        || (next_quarantine.contains_key(key)
                            && previous_quarantine.contains_key(key))
                });
                if passing.is_empty() || partial_quarantine.len() > 1_024 {
                    Err(refusal)
                } else {
                    quarantined = refused_keys.len();
                    count = passing.len();
                    progress.removed = passing
                        .iter()
                        .filter_map(|index| edit_key(&edits[*index], &context))
                        .filter(|key| unrecorded.contains(key))
                        .collect::<BTreeSet<_>>()
                        .len();
                    progress.added = passing
                        .iter()
                        .filter_map(|index| match &edits[*index] {
                            CoreEdit::Upsert { .. } => edit_key(&edits[*index], &context),
                            _ => None,
                        })
                        .filter(|key| !held.contains(key))
                        .collect::<BTreeSet<_>>()
                        .len() as u64;
                    let mut batch: Vec<CoreEdit> = edits
                        .into_iter()
                        .enumerate()
                        .filter_map(|(index, edit)| passing.contains(&index).then_some(edit))
                        .collect();
                    // Every partial Page changes durable quarantine. Its
                    // cursor value stays the same under the existing fence.
                    batch.push(cursor_put(&partial_quarantine));
                    stage_ingest(graph, &target, batch, origin, &context)
                        .map_err(|(refusal, _)| refusal)
                }
            }
            Err((refusal, _)) => Err(refusal),
        };
        let outcome =
            staged.and_then(|stage| crate::perf::span("commit", || graph.commit(stage, &context)));
        match outcome {
            Ok(receipt) => {
                let receipt_id = receipt.receipt_id.clone();
                let cause = receipt.cause.clone();
                changes.push(Self::change(
                    ChangeKind::Receipt,
                    Some(graph),
                    Some(json!(receipt)),
                    None,
                ));
                self.progress(&run.key, progress);
                Settled::Committed {
                    receipt_id,
                    cause,
                    edits: count,
                    quarantined,
                    cursor_changed,
                    more: answer.more,
                }
            }
            Err(refusal) => {
                let failure = refused(refusal);
                // The cursor moved or the binding was reset: run again
                // from the new cursor.
                if failure.code == "stale_read" {
                    Settled::Discarded {
                        reason: failure.message,
                    }
                } else {
                    error(&failure.code, &failure.message)
                }
            }
        }
    }

    /// A run committed (or had nothing to commit): its catch-up report, the
    /// keys it recorded in a pass in progress, and the pass's page.
    fn progress(&mut self, key: &BindingKey, progress: Progress) {
        if progress.caught_up == Some(true) {
            self.ingest.report_catch_up(key, None, true);
        }
        if let Some(pass) = self.ingest.pass_mut(key) {
            pass.recorded.extend(progress.upserted);
            pass.added += progress.added;
            if let Some(page) = progress.page {
                pass.pages += 1;
                pass.page = page;
            }
        }
        if progress.last_page {
            self.ingest.finish_pass(key, progress.removed);
        }
    }

    /// Reset a binding in one commit, inside the lane: remove its cursor node
    /// and every node its runs stamped with `source` (§3.2). Returns the
    /// receipt id, or none when there was nothing to remove.
    pub(super) fn reset_commit(
        &mut self,
        key: &BindingKey,
        changes: &mut Vec<AdapterChange>,
    ) -> Result<Option<String>, DispatchFailure> {
        let cursor = cursor_id(&key.1);
        let graph = self.graph(&key.0)?;
        let ids: Vec<String> = graph
            .graph_data()
            .nodes()
            .iter()
            .filter(|(id, node)| {
                **id == cursor
                    || node.domain_attributes.get("source").and_then(Value::as_str)
                        == Some(key.1.as_str())
            })
            .map(|(id, _)| id.clone())
            .collect();
        if ids.is_empty() {
            return Ok(None);
        }
        let target = Target::Fence(Fence::WholeGraph(graph.fence()));
        let context = self.context();
        let graph = self.graphs.get_mut(&key.0).expect("checked document");
        let stage = graph
            .stage_ingest(
                &target,
                vec![CoreEdit::Delete(ids)],
                Origin::new("ingest.reset", "ingest"),
                &context,
            )
            .map_err(|(error, _)| refused(error))?;
        let receipt =
            crate::perf::span("commit", || graph.commit(stage, &context)).map_err(refused)?;
        let receipt_id = receipt.receipt_id.clone();
        changes.push(Self::change(
            ChangeKind::Receipt,
            Some(graph),
            Some(json!(receipt)),
            None,
        ));
        Ok(Some(receipt_id))
    }
}

/// A reset answer, `{"reset": true}` or `{"reset": true, "reason": "…"}`
/// (projections v1 §3), and the reason to record for it.
fn reset_reason(reply: &Value) -> Option<&str> {
    let answer = reply.as_object()?;
    if answer.get("reset") != Some(&json!(true)) {
        return None;
    }
    match (answer.len(), answer.get("reason")) {
        (1, None) => Some("provider"),
        (2, Some(Value::String(reason))) => Some(reason),
        _ => None,
    }
}

fn error_from_refusal(refusal: cardo_core::Refusal) -> Settled {
    let failure = refused(refusal);
    if failure.code == "stale_read" {
        Settled::Discarded {
            reason: failure.message,
        }
    } else {
        Settled::Error {
            code: failure.code,
            message: failure.message,
        }
    }
}

fn edit_refusal(refusal: &cardo_core::Refusal) -> bool {
    matches!(
        refusal,
        cardo_core::Refusal::InvalidCandidate { .. }
            | cardo_core::Refusal::SchemaRefused { .. }
            | cardo_core::Refusal::UnknownDeclaration { .. }
    )
}

fn stage_ingest<D: Rules>(
    graph: &Graph<D>,
    target: &Target,
    edits: Vec<CoreEdit>,
    origin: Origin,
    context: &Context,
) -> Result<cardo_core::graph::Stage<D::Edit>, (cardo_core::Refusal, Vec<CoreEdit>)> {
    graph
        .stage_ingest(target, edits, origin, context)
        .and_then(|mut stage| {
            if !stage.extension_checks().is_empty() {
                return Err((
                    cardo_core::Refusal::invalid(
                        "ingest_edit_refused",
                        "an ingest type may not declare a provider validate",
                    ),
                    stage.core_edits().to_vec(),
                ));
            }
            stage.extension_checks_passed();
            Ok(stage)
        })
}
