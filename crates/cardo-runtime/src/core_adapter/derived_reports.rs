//! Derived owner frames and post-dispatch change reporting.

use super::*;

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    pub(super) fn derived_frame(&self) -> Option<crate::derived::OwnerFrameGuard> {
        let service = self.derived.as_ref()?;
        let registry = self.registry.snapshot();
        let reads = self
            .provider_reads
            .as_ref()
            .map(|factory| factory(registry.clone()))
            .unwrap_or_default();
        service.enter_frame(crate::derived::OwnerFrame {
            registry,
            fences: self
                .graphs
                .iter()
                .map(|(id, graph)| (id.clone(), graph.fence()))
                .collect(),
            reads,
        })
    }

    /// All graph-changing paths (including worker and ingest commits) pass
    /// their changes here before the owner publishes them. Replacements
    /// made by future load/reload operations use GraphReplaced too.
    pub(super) fn derived_changes(&mut self, changes: &mut Vec<AdapterChange>) -> Option<Value> {
        let _frame = self.derived_frame();
        let service = self.derived.as_mut()?;
        let mut scheduled = None;
        let mut jobs = Vec::new();
        for change in changes.iter_mut() {
            let (reason, schedule) = match change.kind {
                ChangeKind::Receipt | ChangeKind::AuthoredCommitted => ("revision_changed", true),
                ChangeKind::GraphOpened => ("graph_opened", false),
                ChangeKind::GraphClosed => ("graph_closed", false),
                ChangeKind::GraphReplaced => ("graph_replaced", false),
                ChangeKind::RegistryChanged => ("registry_changed", false),
                _ => continue,
            };
            let id = change
                .graph
                .as_ref()
                .map(|g| g.graph_id.as_str())
                .or(change.graph_id.as_deref());
            let graph = id.and_then(|id| self.graphs.get(id));
            let (answer, emitted) =
                service.changed(id, graph, &self.registry.snapshot(), reason, schedule);
            if schedule {
                if let Some(answer) = &answer
                    && let Some(detail) = change.detail.as_mut().and_then(Value::as_object_mut)
                {
                    detail.insert("scheduled".into(), answer.clone());
                }
                scheduled = answer;
            }
            jobs.extend(emitted);
        }
        changes.extend(jobs);
        scheduled
    }

    pub(super) fn derived_report(&mut self, report: &mut AdapterDispatchReport) {
        // A commit may have moved the graph since dispatch entry. Completion
        // publication must observe the post-commit scope through the whole report.
        let _frame = self.derived_frame();
        self.project_persistence(&mut report.changes);
        self.invalidate_batch_changes(&report.changes);
        if let Some(scheduled) = self.derived_changes(&mut report.changes)
            && let AdapterDisposition::Complete(CommandOutcome::Succeeded { value }) =
                &mut report.disposition
            && let Some(value) = value.as_object_mut()
        {
            value.insert("scheduled".into(), scheduled);
        }
        if let Some(service) = &mut self.derived {
            report.changes.extend(service.poll());
        }
    }
}
