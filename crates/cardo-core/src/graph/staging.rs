//! Candidate staging, batches, validation and node-scoped rebasing.

use super::*;

impl<D: Rules> Graph<D> {
    /// Stage steps 1–6 and list the step-7 extension checks. Pure: a refusal
    /// leaves the graph unchanged.
    pub fn stage(
        &self,
        target: &Target,
        edits: Vec<D::Edit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let fence = self.check_target(target)?;
        self.stage_live(
            target.clone(),
            fence,
            edits,
            &mut Vec::new(),
            origin,
            context,
            CheckMode::Ordinary,
        )
    }

    /// Stage a batch of kernel edits under any rules, such as an ingest run's
    /// upserts and removes plus its cursor `PutById` (ingest spec §3.3).
    /// The rules still run on the candidate.
    pub fn stage_core(
        &self,
        target: &Target,
        core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        self.stage_core_retaining(target, core, origin, context)
            .map_err(|(refusal, _)| refusal)
    }

    /// Stage internal payload rewrites before product apply-time validation.
    /// Uses the existing batch path so even rules that validate in `apply`
    /// see the rewritten candidate. No ordinary stage changes its order.
    pub fn stage_migrations(
        &self,
        core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        if core.is_empty()
            || !core
                .iter()
                .all(|edit| matches!(edit, CoreEdit::MigratePayload { .. }))
        {
            return Err(Refusal::invalid(
                "migration_edits_required",
                "only internal migration edits",
            ));
        }
        let mut batch = self.begin_batch(&Target::Current, origin, context)?;
        self.batch_apply_core(&mut batch, core, context)?;
        self.batch_apply(&mut batch, Vec::new(), context)?;
        self.finish_batch_inner(batch, context, CheckMode::Migration)
    }

    /// Like `stage_core`, returning the original batch on refusal. Successful
    /// staging moves the edits into the stage without cloning them.
    pub fn stage_core_retaining(
        &self,
        target: &Target,
        core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, (Refusal, Vec<CoreEdit>)> {
        self.stage_core_with_checks(target, core, origin, context, CheckMode::Ordinary)
    }

    /// Internal ingest staging: preserve type validates for the ingest
    /// admission guard, but do not ask the host for ordinary-stage checks.
    pub fn stage_ingest(
        &self,
        target: &Target,
        core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, (Refusal, Vec<CoreEdit>)> {
        self.stage_core_with_checks(target, core, origin, context, CheckMode::Ingest)
    }

    fn stage_core_with_checks(
        &self,
        target: &Target,
        mut core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
        check_mode: CheckMode,
    ) -> Result<Stage<D::Edit>, (Refusal, Vec<CoreEdit>)> {
        let result = self.check_target(target).and_then(|fence| {
            self.stage_live(
                target.clone(),
                fence,
                Vec::new(),
                &mut core,
                origin,
                context,
                check_mode,
            )
        });
        result.map_err(|refusal| (refusal, core))
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_live(
        &self,
        target: Target,
        fence: FenceForm,
        edits: Vec<D::Edit>,
        core: &mut Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
        check_mode: CheckMode,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let mut candidate = self.graph_data.candidate();
        self.rules.apply(&mut candidate, &edits, context)?;
        for (index, edit) in core.iter().enumerate() {
            edit.apply(&mut candidate, context)
                .map_err(|refusal| refusal.in_edit(index))?;
        }
        candidate.sync_keys(context)?;
        candidate.validate_incremental(context)?;
        let (prepared_checks, extension_checks) =
            self.check_candidate(&candidate, context, check_mode)?;
        Ok(Stage {
            graph_id: self.graph_id().into(),
            session: self.session.clone(),
            base_revision: self.revision(),
            generation: context.generation(),
            candidate,
            edits,
            core: std::mem::take(core),
            target,
            origin,
            fence,
            extension_checks,
            prepared_checks,
            checked_prepared: Vec::new(),
            check_mode,
            rebased: false,
            batched: false,
        })
    }

    /// Begin a queued batch (design `cardo-lattice-v1.md` §5.7) under
    /// `target`, checked now. Pure: the graph is unchanged until the stage
    /// [`finish_batch`](Self::finish_batch) answers is committed.
    pub fn begin_batch(
        &self,
        target: &Target,
        origin: Origin,
        context: &Context,
    ) -> Result<Batch<D::Edit>, Refusal> {
        let fence = self.check_target(target)?;
        Ok(Batch {
            target: target.clone(),
            fence,
            origin,
            generation: context.generation(),
            candidate: self.graph_data.candidate(),
            edits: Vec::new(),
            core: Vec::new(),
        })
    }

    /// Apply one call's rules edits to the batch's candidate, with the
    /// candidate's key, schema and structure checks. The whole-graph rules
    /// wait for [`finish_batch`](Self::finish_batch).
    pub fn batch_apply(
        &self,
        batch: &mut Batch<D::Edit>,
        edits: Vec<D::Edit>,
        context: &Context,
    ) -> Result<(), Refusal> {
        self.rules.apply(&mut batch.candidate, &edits, context)?;
        batch.candidate.sync_keys(context)?;
        batch.candidate.validate_incremental(context)?;
        batch.edits.extend(edits);
        Ok(())
    }

    /// [`batch_apply`](Self::batch_apply) for one call's kernel edits.
    pub fn batch_apply_core(
        &self,
        batch: &mut Batch<D::Edit>,
        core: Vec<CoreEdit>,
        context: &Context,
    ) -> Result<(), Refusal> {
        for (index, edit) in core.iter().enumerate() {
            edit.apply(&mut batch.candidate, context)
                .map_err(|refusal| refusal.in_edit(index))?;
        }
        batch.candidate.sync_keys(context)?;
        batch.candidate.validate_incremental(context)?;
        batch.core.extend(core);
        Ok(())
    }

    /// The graph as the batch's calls so far have left it, for the next
    /// call to read: this graph's id, session and revision over the
    /// candidate's nodes, with no history and no store. Ids it provisions
    /// are taken back with [`batch_adopt_ids`](Self::batch_adopt_ids).
    pub fn batch_view(&self, batch: &Batch<D::Edit>, rules: D) -> Graph<D> {
        Graph {
            rules,
            validator: self.validator.clone(),
            graph_data: self.graph_data.with_candidate(&batch.candidate),
            session: self.session.clone(),
            policy: self.policy,
            undo: VecDeque::new(),
            redo: Vec::new(),
            next_receipt: self.next_receipt,
            store: None,
            rebuildable: self.rebuildable,
        }
    }

    /// Ids a call provisioned on its [`batch_view`](Self::batch_view) are
    /// issued in this graph, whether or not the batch commits (an id taken
    /// by a refused call is a gap), and the candidate mints none of them.
    pub fn batch_adopt_ids(&mut self, batch: &mut Batch<D::Edit>, view: &Graph<D>) {
        self.graph_data
            .adopt_issued(&mut batch.candidate, &view.graph_data);
    }

    /// Keep ids provisioned by a dry-run handler in its candidate alone.
    /// The committed graph's allocator is unchanged.
    pub fn batch_adopt_candidate_ids(&self, batch: &mut Batch<D::Edit>, view: &Graph<D>) {
        let mut data = self.graph_data.with_candidate(&batch.candidate);
        data.adopt_issued(&mut batch.candidate, &view.graph_data);
    }

    /// A commit resuming a preview issues ids reserved by its handlers,
    /// just as running those handlers in a committed batch would do.
    pub fn batch_publish_ids(&mut self, batch: &Batch<D::Edit>) {
        self.graph_data.publish_candidate_ids(&batch.candidate);
    }

    /// The batch's stage: the rebuildable check and the rules' whole-graph
    /// validation, once, on the final candidate, and the extension checks
    /// it needs. Its commit makes one revision and one undo step. It is
    /// never rebased: a graph that moved under it refuses `stale_revision`.
    pub fn finish_batch(
        &self,
        batch: Batch<D::Edit>,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        self.finish_batch_inner(batch, context, CheckMode::Ordinary)
    }

    fn finish_batch_inner(
        &self,
        batch: Batch<D::Edit>,
        context: &Context,
        check_mode: CheckMode,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let Batch {
            target,
            fence,
            origin,
            generation,
            candidate,
            edits,
            core,
        } = batch;
        let (prepared_checks, extension_checks) =
            self.check_candidate(&candidate, context, check_mode)?;
        Ok(Stage {
            graph_id: self.graph_id().into(),
            session: self.session.clone(),
            base_revision: candidate.base_revision(),
            generation,
            candidate,
            edits,
            core,
            target,
            origin,
            fence,
            extension_checks,
            prepared_checks,
            checked_prepared: Vec::new(),
            check_mode,
            rebased: false,
            batched: true,
        })
    }

    fn check_candidate(
        &self,
        candidate: &Candidate,
        context: &Context,
        check_mode: CheckMode,
    ) -> Result<(Vec<PreparedCheck>, BTreeSet<String>), Refusal> {
        let changes = candidate.changes();
        self.check_rebuildable(
            candidate.nodes(),
            changes.created.iter().chain(&changes.changed),
            context,
        )?;
        self.validate_nodes(candidate.nodes(), candidate.changes(), context, true)?;
        let changes = candidate.changes();
        let prepared_checks = if matches!(check_mode, CheckMode::Ordinary) {
            self.rules.checks(candidate.nodes(), changes, context)
        } else {
            Vec::new()
        };
        let extension_checks = changes
            .created
            .iter()
            .chain(&changes.changed)
            .filter(|id| {
                candidate.get(id).is_some_and(|node| {
                    context
                        .registry()
                        .node_type(&node.type_name, node.schema_version)
                        .is_some_and(|entry| {
                            entry.declaration.validate
                                && (!matches!(check_mode, CheckMode::Migration)
                                    || !context
                                        .registry()
                                        .checks()
                                        .get(&node.type_name)
                                        .is_some_and(|c| c.provider == node.provider))
                        })
                })
            })
            .cloned()
            .collect();
        Ok((prepared_checks, extension_checks))
    }

    /// A rebuildable graph admits only observation types and the ingest
    /// cursor type (`not_rebuildable`).
    pub(super) fn check_rebuildable<'a>(
        &self,
        nodes: &Nodes,
        ids: impl IntoIterator<Item = &'a String>,
        context: &Context,
    ) -> Result<(), Refusal> {
        if !self.rebuildable {
            return Ok(());
        }
        for id in ids {
            let Some(node) = nodes.get(id) else { continue };
            let admitted = node.type_name == INGEST_CURSOR_TYPE
                || context
                    .registry()
                    .node_types()
                    .get(&node.type_name)
                    .is_some_and(|entry| entry.declaration.observation);
            if !admitted {
                return Err(Refusal::invalid(
                    "not_rebuildable",
                    format!(
                        "{id} is a {}, not an observation type, in a rebuildable document",
                        node.type_name
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Commit found the graph moved past a node-scoped stage: re-check
    /// its predicates against live state and re-apply its edits there.
    /// Extension checks already passed stand for nodes whose staged value
    /// is unchanged; any other check refuses `extension_checks_pending`.
    pub(super) fn rebase(
        &self,
        stage: Stage<D::Edit>,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let fence = self.check_target(&stage.target)?;
        let mut fresh = self.stage_live(
            stage.target.clone(),
            fence,
            stage.edits.clone(),
            &mut stage.core.clone(),
            stage.origin.clone(),
            context,
            stage.check_mode,
        )?;
        let pending: BTreeSet<String> = fresh
            .extension_checks
            .iter()
            .filter(
                |id| match (stage.candidate.get(id), fresh.candidate.get(id)) {
                    (Some(old), Some(new)) => !same_node(old, new),
                    _ => true,
                },
            )
            .cloned()
            .collect();
        if !pending.is_empty() || fresh.prepared_checks != stage.checked_prepared {
            return Err(guard(
                "extension_checks_pending",
                format!("rebase changed nodes needing provider checks: {pending:?}"),
            ));
        }
        fresh.extension_checks_passed();
        Ok(fresh)
    }

    /// Whether commit would rebase `stage`: node-scoped, the graph moved,
    /// same registry generation, no extension checks pending.
    pub(super) fn needs_rebase(&self, stage: &Stage<D::Edit>, context: &Context) -> bool {
        stage.fence == FenceForm::NodeScoped
            && !stage.batched
            && stage.base_revision != self.revision()
            && stage.generation == context.generation()
            && stage.extension_checks.is_empty()
            && stage.prepared_checks.is_empty()
    }

    /// The rebase step of [`commit`](Self::commit), on its own: pure, so a
    /// runtime can run it inside its panic boundary, where the rules it
    /// re-runs may panic without anything having changed. A stage that
    /// needs no rebase is answered as it is; commit then rebases nothing.
    pub fn rebase_for_commit(
        &self,
        stage: Stage<D::Edit>,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        if !self.needs_rebase(&stage, context) {
            return Ok(stage);
        }
        self.check_session(&stage.graph_id, &stage.session)?;
        let mut fresh = self.rebase(stage, context)?;
        fresh.rebased = true;
        Ok(fresh)
    }
}

/// The inputs an extension check judges: everything authored on the node.
fn same_node(a: &Node, b: &Node) -> bool {
    a.type_name == b.type_name
        && a.schema_version == b.schema_version
        && a.payload == b.payload
        && a.domain_attributes == b.domain_attributes
        && a.hierarchies == b.hierarchies
}
