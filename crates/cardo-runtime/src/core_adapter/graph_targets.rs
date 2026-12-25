//! Graph readback and validation of dispatch targets.

use super::*;

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    pub(super) fn readback(graph: &Graph<D>, extent: ReadbackExtent) -> GraphReadback {
        crate::perf::span("owner.readback", || {
            Self::readback_inner(graph, extent, None)
        })
    }
    fn readback_inner(
        graph: &Graph<D>,
        extent: ReadbackExtent,
        detail: Option<&Value>,
    ) -> GraphReadback {
        let authored = match extent {
            ReadbackExtent::Full => {
                let nodes: Vec<&Node> = graph
                    .graph_data()
                    .nodes()
                    .values()
                    .map(AsRef::as_ref)
                    .collect();
                json!({"nodes": nodes})
            }
            ReadbackExtent::Changed => {
                let ids: BTreeSet<&str> = detail
                    .into_iter()
                    .flat_map(|receipt| {
                        ["created", "touched"]
                            .into_iter()
                            .filter_map(|key| receipt.get(key).and_then(Value::as_array))
                            .flatten()
                            .filter_map(Value::as_str)
                    })
                    .collect();
                let changed: Vec<&Node> = ids
                    .into_iter()
                    .filter_map(|id| graph.graph_data().nodes().get(id).map(AsRef::as_ref))
                    .collect();
                json!({"changed": changed})
            }
        };
        GraphReadback {
            extent,
            graph_id: graph.graph_id().into(),
            session_token: graph.session().into(),
            revision: graph.revision(),
            authored: Ok(authored),
            current: true,
            persistence: None,
            history: Some(HistoryReadback::of(graph)),
        }
    }
    pub(super) fn change(
        kind: ChangeKind,
        graph: Option<&Graph<D>>,
        detail: Option<Value>,
        generation: Option<u64>,
    ) -> AdapterChange {
        AdapterChange {
            kind,
            graph: graph.map(|graph| {
                let extent = match kind {
                    ChangeKind::Receipt
                    | ChangeKind::GraphClosed
                    | ChangeKind::IngestSource
                    | ChangeKind::PersistenceChanged => ReadbackExtent::Changed,
                    _ => ReadbackExtent::Full,
                };
                let receipt = (kind == ChangeKind::Receipt)
                    .then_some(detail.as_ref())
                    .flatten();
                let mut readback = crate::perf::span("owner.readback", || {
                    Self::readback_inner(graph, extent, receipt)
                });
                // A closed graph has no current history to observe
                // (wire v3 §6.1).
                if kind == ChangeKind::GraphClosed {
                    readback.history = None;
                }
                readback
            }),
            registry_generation: generation,
            job: None,
            detail,
            graph_id: None,
        }
    }
    pub(super) fn graph(&self, id: &str) -> Result<&Graph<D>, DispatchFailure> {
        self.graphs
            .get(id)
            .ok_or_else(|| failure("document_unknown", id))
    }
    pub(super) fn check_target(&self, id: &str, target: &Target) -> Result<(), DispatchFailure> {
        if let Target::Fence(Fence::NodeScoped(_)) = target {
            return self
                .graph(id)?
                .check_target(target)
                .map(|_| ())
                .map_err(refused);
        }
        let current = self.graph(id)?.fence();
        if let Target::Fence(Fence::WholeGraph(expected)) = target {
            if expected.graph_id != current.graph_id {
                return Err(failure("document_id_mismatch", id));
            }
            if expected.session != current.session {
                return Err(stale(
                    "stale_session",
                    id,
                    "session",
                    format!("the document's session is {}", current.session),
                    json!(current.session),
                ));
            }
            if expected.revision != current.revision {
                return Err(stale(
                    "stale_revision",
                    id,
                    "revision",
                    format!(
                        "the fence names revision {}; the document is at {}",
                        expected.revision, current.revision
                    ),
                    json!(current.revision),
                ));
            }
        }
        Ok(())
    }
    pub(super) fn target(
        fence: Option<&TargetFence>,
        arguments: &mut Value,
    ) -> Result<(String, Target), DispatchFailure> {
        if let Some(fence) = fence {
            let id = fence
                .graph_id
                .clone()
                .ok_or_else(|| failure("document_id_required", "guarded command"))?;
            let session = fence
                .session_token
                .clone()
                .ok_or_else(|| failure("session_required", "guarded command"))?;
            if let Some(reads) = &fence.reads {
                if fence.expected_revision.is_some() {
                    return Err(failure(
                        "invalid_target",
                        "a node-scoped fence has reads, not a revision",
                    ));
                }
                if arguments
                    .get("document_id")
                    .is_some_and(|v| v.as_str() != Some(&id))
                {
                    return Err(failure(
                        "cross_document_batch",
                        "argument and fence document differ",
                    ));
                }
                if let Some(map) = arguments.as_object_mut() {
                    map.remove("document_id");
                }
                return Ok((
                    id.clone(),
                    Target::Fence(Fence::NodeScoped(cardo_core::NodeScopedFence {
                        graph_id: id,
                        session,
                        reads: reads.clone(),
                    })),
                ));
            }
            let revision = fence
                .expected_revision
                .ok_or_else(|| failure("revision_required", "guarded command"))?;
            if arguments
                .get("document_id")
                .is_some_and(|v| v.as_str() != Some(&id))
            {
                return Err(failure(
                    "cross_document_batch",
                    "argument and fence document differ",
                ));
            }
            if let Some(map) = arguments.as_object_mut() {
                map.remove("document_id");
            }
            return Ok((
                id.clone(),
                Target::Fence(Fence::WholeGraph(cardo_core::WholeGraphFence {
                    graph_id: id,
                    session,
                    revision,
                })),
            ));
        }
        let map = arguments
            .as_object_mut()
            .ok_or_else(|| failure("invalid_input", "arguments must be an object"))?;
        let id = map
            .remove("document_id")
            .and_then(|v| v.as_str().map(str::to_owned))
            .ok_or_else(|| failure("document_id_required", "current target needs document_id"))?;
        let target = map
            .remove("target")
            .ok_or_else(|| failure("target_required", "current must be explicit"))?;
        if target != Value::String("current".into()) {
            return Err(failure("invalid_target", "use a guarded fence or current"));
        }
        Ok((id, Target::Current))
    }

    /// Only ingest writes an `ingest_only` graph (projections v1 §5).
    pub(super) fn writable(&self, id: &str) -> Result<(), DispatchFailure> {
        if self.ingest_only.contains(id) {
            return Err(failure(
                "projection_read_only",
                &format!("{id} is ingest_only: only its ingest bindings write it"),
            ));
        }
        Ok(())
    }
}
