//! Graph commits, undo and redo, with persistence and receipts.

use super::*;

impl<D: Rules> Graph<D> {
    /// Step 8. Commits only if the graph is still at the staged revision
    /// in the same session and registry generation. A node-scoped stage
    /// whose graph moved is rebased onto live state instead, and never
    /// swapped in stale.
    pub fn commit(
        &mut self,
        mut stage: Stage<D::Edit>,
        context: &Context,
    ) -> Result<Receipt, Refusal> {
        let mut rebased = stage.rebased;
        if self.needs_rebase(&stage, context) {
            self.check_session(&stage.graph_id, &stage.session)?;
            stage = self.rebase(stage, context)?;
            rebased = true;
        }
        self.check_fence(&stage.graph_id, &stage.session, stage.base_revision)?;
        if stage.generation != context.generation() {
            return Err(guard(
                "registry_generation_moved",
                format!(
                    "staged at generation {}, now {}",
                    stage.generation,
                    context.generation()
                ),
            ));
        }
        if !stage.extension_checks.is_empty() || !stage.prepared_checks.is_empty() {
            return Err(guard(
                "extension_checks_pending",
                format!("{:?}", stage.extension_checks),
            ));
        }
        let changes = stage.candidate.changes().clone();
        let summary =
            self.rules
                .receipt_summary(&stage.edits, &self.graph_data, &stage.candidate, &changes);
        let before = self.graph_data.nodes().clone();
        let mut next = self.graph_data.clone();
        next.install(stage.candidate)?;
        self.write_store(&next)?;
        let revision_before = self.revision();
        self.graph_data = next;
        let discarded = self.redo.len();
        self.redo.clear();
        let receipt = Receipt {
            receipt_id: self.next_receipt_id(),
            kind: ReceiptKind::Commit,
            graph_id: self.graph_id().into(),
            operation: stage.origin.operation,
            client_role: stage.origin.client_role,
            session: self.session.clone(),
            registry_generation: context.generation(),
            fence: stage.fence,
            revision_before,
            revision_after: self.revision(),
            created: changes.created.clone(),
            touched: changes.changed.clone(),
            deleted: changes.deleted.clone(),
            summary,
            redo_branch_discarded: discarded,
            undo_depth: 0,
            redo_depth: 0,
            restores_receipt_id: None,
            rebased,
            cause: stage.origin.cause,
        };
        self.push_history(HistoryEntry {
            receipt: receipt.clone(),
            before,
            after: self.graph_data.nodes().clone(),
            changes,
        });
        Ok(self.with_depths(receipt))
    }

    /// The commit receipts that undo would revert, oldest first.
    pub fn history(&self) -> impl Iterator<Item = &Receipt> {
        self.undo.iter().map(|entry| &entry.receipt)
    }

    /// Restore the state before the last commit verbatim, as a new revision.
    /// Nothing is re-validated or re-run; nodes the current Context cannot
    /// interpret simply become unavailable content.
    pub fn undo(
        &mut self,
        target: &Target,
        client_role: &str,
        context: &Context,
    ) -> Result<Receipt, Refusal> {
        let fence = self.check_target(target)?;
        let entry = self
            .undo
            .back()
            .ok_or_else(|| guard("history_unavailable", "nothing to undo".into()))?;
        let mut next = self.graph_data.clone();
        next.restore(entry.before.clone());
        self.write_store(&next)?;
        let entry = self.undo.pop_back().expect("checked above");
        let changes = Changes {
            created: entry.changes.deleted.clone(),
            changed: entry.changes.changed.clone(),
            deleted: entry.changes.created.clone(),
        };
        let receipt = self.history_receipt(
            next,
            ReceiptKind::Undo,
            fence,
            client_role,
            context,
            &entry,
            changes,
        );
        self.redo.push(entry);
        Ok(self.with_depths(receipt))
    }

    /// Restores the state of the last undone commit verbatim, as a new revision. Like
    /// undo, it re-validates and re-runs nothing.
    pub fn redo(
        &mut self,
        target: &Target,
        client_role: &str,
        context: &Context,
    ) -> Result<Receipt, Refusal> {
        let fence = self.check_target(target)?;
        let entry = self
            .redo
            .last()
            .ok_or_else(|| guard("history_unavailable", "nothing to redo".into()))?;
        let mut next = self.graph_data.clone();
        next.restore(entry.after.clone());
        self.write_store(&next)?;
        let entry = self.redo.pop().expect("checked above");
        let changes = entry.changes.clone();
        let receipt = self.history_receipt(
            next,
            ReceiptKind::Redo,
            fence,
            client_role,
            context,
            &entry,
            changes,
        );
        self.undo.push_back(entry);
        Ok(self.with_depths(receipt))
    }

    #[allow(clippy::too_many_arguments)]
    fn history_receipt(
        &mut self,
        next: GraphData,
        kind: ReceiptKind,
        fence: FenceForm,
        client_role: &str,
        context: &Context,
        entry: &HistoryEntry,
        changes: Changes,
    ) -> Receipt {
        let revision_before = self.revision();
        self.graph_data = next;
        Receipt {
            receipt_id: self.next_receipt_id(),
            kind,
            graph_id: self.graph_id().into(),
            operation: match kind {
                ReceiptKind::Undo => "undo",
                _ => "redo",
            }
            .into(),
            client_role: client_role.into(),
            session: self.session.clone(),
            registry_generation: context.generation(),
            fence,
            revision_before,
            revision_after: self.revision(),
            created: changes.created,
            touched: changes.changed,
            deleted: changes.deleted,
            summary: None,
            redo_branch_discarded: 0,
            undo_depth: 0,
            redo_depth: 0,
            restores_receipt_id: Some(entry.receipt.receipt_id.clone()),
            rebased: false,
            cause: None,
        }
    }
    fn with_depths(&self, mut receipt: Receipt) -> Receipt {
        receipt.undo_depth = self.undo.len();
        receipt.redo_depth = self.redo.len();
        receipt
    }

    fn write_store(&mut self, next: &GraphData) -> Result<(), Refusal> {
        match &mut self.store {
            Some(store) => store.write(next),
            None => Ok(()),
        }
    }
    fn next_receipt_id(&mut self) -> String {
        self.next_receipt += 1;
        format!("rcp-{}", self.next_receipt)
    }
    fn push_history(&mut self, entry: HistoryEntry) {
        match self.policy {
            HistoryPolicy::None => {}
            HistoryPolicy::Full => self.undo.push_back(entry),
            HistoryPolicy::Bounded(limit) => {
                self.undo.push_back(entry);
                while self.undo.len() > limit {
                    self.undo.pop_front();
                }
            }
        }
    }
}
