//! Each graph's backing (wire v3 §8.1): its persistence mode, the confirmed
//! explicit-save baseline, and the cooperating sidecar locks it owns, keyed
//! by normalized path so an overlapping path reuses the graph's own handle.
use super::*;
use cardo_core::graph_data::GraphData;
use std::fs::File;
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenArgs {
    #[serde(rename = "document_id")]
    graph_id: String,
    #[serde(default)]
    history: Option<HistoryPolicy>,
    #[serde(default)]
    source: Option<PathBuf>,
    durability: Durability,
    /// Admits only observation types (semantics §2.12, ingest spec §2.2).
    #[serde(default)]
    rebuildable: bool,
    /// Only ingest runs may commit to it (projections v1 §5); requires
    /// `rebuildable`.
    #[serde(default)]
    ingest_only: bool,
    /// Replace the open graph of this id at this state (wire v3 §8.1.4).
    #[serde(default)]
    replace: Option<Expected>,
    /// With `replace`: unsaved explicit-save changes may be dropped.
    #[serde(default)]
    discard: bool,
}
/// A lifecycle guard: the state a close or replacement expects (wire v3
/// §8.1.3).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    session: String,
    revision: u64,
}
#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum Durability {
    ExplicitSave {
        #[serde(default)]
        path: Option<PathBuf>,
    },
    PerCommit {
        path: PathBuf,
    },
    /// Never persisted; admits rebuildable inline content or opens empty.
    None,
}

/// Owned lock handles by normalized path. A handle shared between an old
/// and a candidate backing stays open until the last owner drops it.
pub(super) type Locks = BTreeMap<PathBuf, Arc<File>>;

pub(super) struct Backing {
    pub(super) mode: Mode,
    pub(super) locks: Locks,
    /// The managed store location, locked independently of any save.
    pub(super) managed: Option<PathBuf>,
}

pub(super) enum Mode {
    ExplicitSave {
        destination: Option<Destination>,
        /// The last confirmed saved content, never exposed. `None`: no
        /// content of this graph has been confirmed saved.
        baseline: Option<GraphData>,
        /// A graph opened with no source (fresh, or from `initial` content)
        /// and never saved: its content at open. Until the first authored
        /// change it reads clean, since nothing is lost by closing it.
        /// `None` once saved, and for a graph read from a source.
        pristine: Option<GraphData>,
    },
    PerCommit {
        path: PathBuf,
    },
    None,
}

#[derive(Clone)]
pub(super) struct Destination {
    /// As the caller named it: reported, never written through.
    pub(super) given: PathBuf,
    /// Its identity for lock accounting and equality, and the file written.
    pub(super) identity: PathBuf,
}

impl Destination {
    pub(super) fn new(given: PathBuf) -> Self {
        Self {
            identity: normalize(&given),
            given,
        }
    }
}

/// One absolute identity for a path, resolving the aliases the local
/// filesystem knows through its deepest existing ancestor. A graph's
/// directory may not exist when it opens and exist by its first save; both
/// must name one identity (`/tmp` and `/private/tmp` on macOS).
pub(super) fn normalize(path: &Path) -> PathBuf {
    persist::normalize_path(path)
}

/// Takes `identity`'s lock, or reuses the handle `held` already owns.
/// `create` makes the directory, as opening a graph's store does; a save
/// destination's directory must already exist. `locks` is where lock files
/// live, the user's shared directory by default.
pub(super) fn acquire(
    held: &Locks,
    locks: Option<&Path>,
    identity: &Path,
    given: &Path,
    create: bool,
) -> Result<Arc<File>, DispatchFailure> {
    if let Some(handle) = held.get(identity) {
        return Ok(handle.clone());
    }
    let locked = if create {
        persist::lock_graph_file(identity, locks)
    } else {
        persist::lock_destination(identity, locks)
    };
    locked.map(Arc::new).map_err(|e| {
        let message = format!("{}: {e}", given.display());
        DispatchFailure {
            details: json!({"path": given, "violations": [violation_json(
                "path", "document_open", &message,
                Some(&json!("close the other owner of this file, or choose another path")),
            )]}),
            ..failure("document_open", &message)
        }
    })
}

/// Whether two graphs hold the same authored content: node ids, types,
/// schema versions, providers, hierarchies, domain attributes and payload.
/// Revisions, sessions and caches are not authored content.
pub(super) fn same_authored(current: &GraphData, saved: &GraphData) -> bool {
    let (a, b) = (current.nodes(), saved.nodes());
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|((id, x), (other, y))| {
            id == other
                && (Arc::ptr_eq(x, y)
                    || (x.type_name == y.type_name
                        && x.schema_version == y.schema_version
                        && x.provider == y.provider
                        && x.hierarchies == y.hierarchies
                        && x.domain_attributes == y.domain_attributes
                        && x.payload == y.payload))
        })
}

impl Backing {
    /// The identity of the file this graph is saved in, when it has one.
    fn file(&self) -> Option<PathBuf> {
        match &self.mode {
            Mode::ExplicitSave { destination, .. } => {
                destination.as_ref().map(|d| d.identity.clone())
            }
            Mode::PerCommit { path } => Some(normalize(path)),
            Mode::None => None,
        }
    }

    pub(super) fn readback(&self, graph: &GraphData) -> PersistenceReadback {
        match &self.mode {
            Mode::ExplicitSave {
                destination,
                baseline,
                pristine,
            } => PersistenceReadback::ExplicitSave {
                active_destination: destination.as_ref().map(|d| d.given.display().to_string()),
                saved_revision: baseline.as_ref().map(GraphData::revision),
                dirty: baseline
                    .as_ref()
                    .or(pristine.as_ref())
                    .is_none_or(|reference| !same_authored(graph, reference)),
            },
            Mode::PerCommit { path } => PersistenceReadback::PerCommit {
                active_destination: path.display().to_string(),
            },
            Mode::None => PersistenceReadback::None,
        }
    }

    pub(super) fn dirty(&self, graph: &GraphData) -> bool {
        matches!(
            self.readback(graph),
            PersistenceReadback::ExplicitSave { dirty: true, .. }
        )
    }
}

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// The default directory for managed graphs.
    pub fn graphs_directory(&mut self, path: impl Into<PathBuf>) {
        self.graphs_directory = Some(path.into());
    }

    /// Keep this owner's graph locks in `path`, not the user's shared
    /// directory. Processes that use another directory are not excluded.
    pub fn graph_locks(&mut self, path: impl Into<PathBuf>) {
        self.graph_locks = Some(path.into());
    }

    /// The locks an opening graph needs, reusing any `held` by the graph it
    /// replaces. Dropping the answer releases only what it newly took.
    fn lock_graph_files(
        &self,
        args: &OpenArgs,
        held: &Locks,
    ) -> Result<(Locks, Option<PathBuf>), DispatchFailure> {
        // A graph with no source and no path has no file to protect yet, not
        // even at the managed location. A save locks its own destination.
        if args.source.is_none()
            && matches!(
                args.durability,
                Durability::None | Durability::ExplicitSave { path: None }
            )
        {
            return Ok((Locks::new(), None));
        }
        let mut paths = BTreeMap::new();
        let managed = self.graphs_directory.as_ref().map(|dir| {
            let path = dir.join(format!("{}.doms.json", args.graph_id));
            let identity = normalize(&path);
            paths.insert(identity.clone(), path);
            identity
        });
        if let Some(path) = &args.source {
            paths.insert(normalize(path), path.clone());
        }
        match &args.durability {
            Durability::PerCommit { path } | Durability::ExplicitSave { path: Some(path) } => {
                paths.insert(normalize(path), path.clone());
            }
            _ => {}
        }
        let mut locks = Locks::new();
        for (identity, given) in paths {
            locks.insert(
                identity.clone(),
                acquire(held, self.graph_locks.as_deref(), &identity, &given, true)?,
            );
        }
        Ok((locks, managed))
    }

    /// Refuses a durability path that holds a file whose content this open
    /// would not carry: the graph's first save there would replace it. A
    /// `source` that is the same file carries it, and a replacement may keep
    /// the file its graph already has (wire v3 §8). Checked under the file's
    /// lock.
    fn keeps_existing_file(&self, args: &OpenArgs) -> Result<(), DispatchFailure> {
        let (Durability::PerCommit { path } | Durability::ExplicitSave { path: Some(path) }) =
            &args.durability
        else {
            return Ok(());
        };
        let identity = normalize(path);
        let loaded = args.source.as_deref().map(normalize) == Some(identity.clone());
        let kept = args.replace.is_some()
            && self
                .backings
                .get(&args.graph_id)
                .is_some_and(|backing| backing.file().as_ref() == Some(&identity));
        if loaded || kept || !identity.is_file() {
            return Ok(());
        }
        let message = format!("{} already holds a file", path.display());
        let fix = format!(
            "send source: {} to load that file, or choose another path",
            json!(path)
        );
        Err(DispatchFailure {
            details: json!({"path": path, "violations": [violation_json(
                "durability.path", "file_exists", &message, Some(&json!(fix)),
            )]}),
            ..failure("file_exists", &message)
        })
    }

    /// A close's or replacement's guard, in owner order (wire v3 §8.1.3):
    /// the graph, its session, its revision, then unsaved explicit-save
    /// content unless `discard` authorizes dropping it.
    fn admit_lifecycle(
        &self,
        id: &str,
        guard: &Expected,
        field: &str,
        discard: bool,
    ) -> Result<(), DispatchFailure> {
        let graph = self.graph(id)?;
        if graph.session() != guard.session {
            return Err(stale_at(
                "stale_session",
                id,
                &format!("{field}.session"),
                format!("the document's session is {}", graph.session()),
                json!(graph.session()),
            ));
        }
        if graph.revision() != guard.revision {
            return Err(stale_at(
                "stale_revision",
                id,
                &format!("{field}.revision"),
                format!(
                    "the guard names revision {}; the document is at {}",
                    guard.revision,
                    graph.revision()
                ),
                json!(graph.revision()),
            ));
        }
        if !discard
            && self
                .backings
                .get(id)
                .is_some_and(|backing| backing.dirty(graph.graph_data()))
        {
            let message = "the graph has unsaved changes";
            return Err(DispatchFailure {
                details: json!({"violations": [violation_json("discard", "unsaved_changes", message,
                    Some(&json!("save the graph first, or send discard: true to drop its unsaved changes")))]}),
                ..failure("unsaved_changes", message)
            });
        }
        Ok(())
    }

    /// Why `policy` can't stop this owner, or `None` when it can.
    pub(super) fn shutdown_refusal(&self, policy: &ShutdownPolicy) -> Option<DispatchFailure> {
        let refused = |code: &str, message: &str, violations: Vec<Value>| {
            Some(DispatchFailure {
                details: json!({ "violations": violations }),
                ..failure(code, message)
            })
        };
        match policy {
            ShutdownPolicy::Discard => None,
            ShutdownPolicy::RequireClean => {
                let message = "the graph has unsaved changes";
                let fix = json!(
                    "save the graph with graph.save, or stop with Discard to drop its unsaved changes"
                );
                let unsaved: Vec<_> = self
                    .graphs
                    .iter()
                    .filter(|(id, graph)| {
                        self.backings
                            .get(*id)
                            .is_some_and(|backing| backing.dirty(graph.graph_data()))
                    })
                    .map(|(id, _)| {
                        violation_json(
                            &format!("graphs.{id}"),
                            "unsaved_changes",
                            message,
                            Some(&fix),
                        )
                    })
                    .collect();
                if unsaved.is_empty() {
                    return None;
                }
                refused(
                    "unsaved_changes",
                    "open graphs have unsaved changes",
                    unsaved,
                )
            }
            ShutdownPolicy::SaveTo(_) => {
                let message = "one path can't name a file for each open graph";
                let fix = json!("save each graph with graph.save, then stop with RequireClean");
                refused(
                    "invalid_input",
                    message,
                    vec![violation_json(
                        "policy",
                        "invalid_input",
                        message,
                        Some(&fix),
                    )],
                )
            }
        }
    }

    /// Removes an open graph and everything its session owned: backing
    /// locks, ingest bindings, sources and flags. `None` when not open.
    pub(super) fn retire_graph(&mut self, id: &str) -> Option<Graph<D>> {
        let graph = self.graphs.remove(id)?;
        self.backings.remove(id);
        self.ingest_only.remove(id);
        self.flags.remove(id);
        self.ingest.detach_graph(id);
        self.ingest_indexes.remove(id);
        self.stop_graph_sources(id);
        Some(graph)
    }

    /// A graph's persistence facts, or `None` once it is closed.
    pub(super) fn persistence(&self, id: &str) -> Option<PersistenceReadback> {
        let graph = self.graphs.get(id)?;
        self.backings
            .get(id)
            .map(|backing| backing.readback(graph.graph_data()))
    }

    /// Fills each change's graph readback with that graph's persistence,
    /// when the readback shows the graph as it is now.
    pub(super) fn project_persistence(&self, changes: &mut [AdapterChange]) {
        for change in changes {
            if let Some(readback) = change.graph.as_mut()
                && readback.persistence.is_none()
                && let Some(graph) = self.graphs.get(&readback.graph_id)
                && graph.session() == readback.session_token
                && graph.revision() == readback.revision
            {
                readback.persistence = self.persistence(&readback.graph_id);
            }
        }
    }

    pub(super) fn open_graph(
        &mut self,
        fence: Option<&TargetFence>,
        mut arguments: Value,
        changes: &mut Vec<AdapterChange>,
    ) -> Result<Value, DispatchFailure> {
        if fence.is_some() {
            return Err(failure("invalid_target", "open is not guarded"));
        }
        // Keep the native JSON value out of typed argument conversion.
        // Presence includes null, which must reach the codec and refuse.
        let initial = arguments
            .as_object_mut()
            .and_then(|args| args.remove("initial"));
        let args: OpenArgs = serde_json::from_value(arguments)
            .map_err(|e| failure("invalid_input", &e.to_string()))?;
        if args.discard && args.replace.is_none() {
            return Err(failure(
                "invalid_argument",
                "discard applies only to a replacement; send replace with it",
            ));
        }
        if args.source.is_some() && initial.is_some() {
            return Err(failure(
                "invalid_argument",
                "source and initial are mutually exclusive",
            ));
        }
        // A replacement is admitted against the open graph's state
        // before any incoming file is read (wire v3 §8.1.4).
        match &args.replace {
            Some(guard) => self.admit_lifecycle(&args.graph_id, guard, "replace", args.discard)?,
            None if self.graphs.contains_key(&args.graph_id) => {
                return Err(failure("document_open", "already open"));
            }
            None => {}
        }
        if args.ingest_only && !args.rebuildable {
            return Err(failure(
                "not_rebuildable",
                "ingest_only requires rebuildable: true",
            ));
        }
        if matches!(args.durability, Durability::None) {
            if !args.rebuildable {
                return Err(failure(
                    "not_rebuildable",
                    "durability none requires rebuildable: true",
                ));
            }
            if args.source.is_some() {
                return Err(failure(
                    "invalid_argument",
                    "a durability none document takes no file source",
                ));
            }
        }
        // The candidate's locks, reusing the replaced graph's own
        // handles. Every refusal below drops only what it took.
        let held = match &args.replace {
            Some(_) => self
                .backings
                .get(&args.graph_id)
                .map(|backing| backing.locks.clone())
                .unwrap_or_default(),
            None => Locks::new(),
        };
        let (locks, managed) = self.lock_graph_files(&args, &held)?;
        drop(held);
        self.keeps_existing_file(&args)?;
        let policy = args.history.unwrap_or(HistoryPolicy::Full);
        let mut migration_stage = None;
        // What a source held before migrations, as its saved baseline.
        let mut source_content = None;
        let mut graph = if args.source.is_some() || initial.is_some() {
            let format = self
                .format
                .as_ref()
                .ok_or_else(|| failure("format_required", "open native document"))?;
            let graph_data = if let Some(initial) = initial {
                let bytes = serde_json::to_vec(&initial).expect("native initial content is JSON");
                persist::decode(&bytes, format)
            } else {
                persist::load(args.source.as_ref().expect("native source"), format)
            }
            .map_err(refused)?;
            if graph_data.graph_id() != args.graph_id {
                return Err(failure(
                    "document_id_mismatch",
                    "native document and open argument differ",
                ));
            }
            if let Some(source) = &args.source {
                source_content = Some((normalize(source), graph_data.clone()));
            }
            let (graph, stage) = self.open_saved_graph(graph_data, policy, args.rebuildable)?;
            migration_stage = stage;
            graph
        } else if args.rebuildable {
            Graph::create_rebuildable((self.rules)(), &args.graph_id, policy)
        } else {
            Graph::create((self.rules)(), &args.graph_id, policy)
        };
        graph.set_validator(self.graph_validator.clone());
        let mode = match &args.durability {
            Durability::ExplicitSave { path } => {
                let destination = path
                    .clone()
                    .or_else(|| args.source.clone())
                    .map(Destination::new);
                // Only a source read at the destination itself is a
                // confirmed save there (wire v3 §8.1.1).
                // A graph with no source has lost nothing until it is
                // first edited; one read from elsewhere is unsaved here.
                let pristine = (args.source.is_none()).then(|| graph.graph_data().clone());
                let baseline = match (&destination, source_content) {
                    (Some(destination), Some((source, content)))
                        if destination.identity == source =>
                    {
                        Some(content)
                    }
                    _ => None,
                };
                Mode::ExplicitSave {
                    destination,
                    baseline,
                    pristine,
                }
            }
            Durability::PerCommit { path } => {
                let format = self
                    .format
                    .clone()
                    .ok_or_else(|| failure("format_required", "per-commit document"))?;
                // The store writes the file whose lock the graph owns.
                let identity = normalize(path);
                graph.set_store(Some(Box::new(FileStore::new(identity, format))));
                Mode::PerCommit { path: path.clone() }
            }
            Durability::None => Mode::None,
        };
        let receipt = match migration_stage {
            Some(stage) => Some(graph.commit(stage, &self.context()).map_err(refused)?),
            None => None,
        };
        let value = json!(graph.fence());
        let graph_id = args.graph_id.clone();
        let replaced = args.replace.is_some();
        if replaced {
            // One replacement transition retires the old session's
            // state; no close is published.
            self.retire_graph(&graph_id);
            changes.push(Self::change(
                ChangeKind::GraphReplaced,
                Some(&graph),
                None,
                None,
            ));
        }
        if let Some(receipt) = receipt {
            changes.push(Self::change(
                ChangeKind::Receipt,
                Some(&graph),
                Some(json!(receipt)),
                None,
            ));
        }
        if !replaced {
            changes.push(Self::change(
                ChangeKind::GraphOpened,
                Some(&graph),
                None,
                None,
            ));
        }
        if args.ingest_only {
            self.ingest_only.insert(graph_id.clone());
        }
        self.backings.insert(
            graph_id.clone(),
            Backing {
                mode,
                locks,
                managed,
            },
        );
        self.graphs.insert(graph_id.clone(), graph);
        self.update_bootstrapping(&graph_id, changes);
        Ok(value)
    }

    pub(super) fn close_graph(
        &mut self,
        fence: Option<&TargetFence>,
        arguments: Value,
        changes: &mut Vec<AdapterChange>,
    ) -> Result<Value, DispatchFailure> {
        if fence.is_some() {
            return Err(failure("invalid_target", "close is not guarded"));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Close {
            #[serde(rename = "document_id")]
            graph_id: String,
            #[serde(default)]
            expected: Option<Expected>,
            #[serde(default)]
            discard: bool,
        }
        let args: Close = serde_json::from_value(arguments)
            .map_err(|e| failure("invalid_input", &e.to_string()))?;
        // Without expected, close is unconditional (wire v3 §8.1.3).
        if let Some(guard) = &args.expected {
            self.admit_lifecycle(&args.graph_id, guard, "expected", args.discard)?;
        }
        let graph = self
            .retire_graph(&args.graph_id)
            .ok_or_else(|| failure("document_unknown", &args.graph_id))?;
        changes.push(Self::change(
            ChangeKind::GraphClosed,
            Some(&graph),
            None,
            None,
        ));
        Ok(json!({"document_id": args.graph_id}))
    }

    pub(super) fn save_graph(
        &mut self,
        fence: Option<&TargetFence>,
        arguments: Value,
        changes: &mut Vec<AdapterChange>,
    ) -> Result<Value, DispatchFailure> {
        if let Some(fence) = fence {
            if fence.reads.is_some() {
                return Err(failure(
                    "invalid_target",
                    "save requires a whole-graph fence",
                ));
            }
            // Validate observed state in the owner lane before any
            // destination effects. Keep the save arguments intact.
            let (id, target) = Self::target(Some(fence), &mut arguments.clone())?;
            self.check_target(&id, &target)?;
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Save {
            #[serde(rename = "document_id")]
            graph_id: String,
            #[serde(default)]
            path: Option<PathBuf>,
            /// Write a copy; the graph's persistence is unchanged.
            #[serde(default)]
            copy: bool,
        }
        let args: Save = serde_json::from_value(arguments)
            .map_err(|e| failure("invalid_input", &e.to_string()))?;
        let id = args.graph_id;
        self.graph(&id)?;
        let Some(Backing {
            mode: Mode::ExplicitSave { destination, .. },
            ..
        }) = self.backings.get(&id)
        else {
            return Err(failure("save_mode", "document is not explicit-save"));
        };
        let format = self
            .format
            .as_ref()
            .ok_or_else(|| failure("format_required", "save"))?;
        if args.copy && args.path.is_none() {
            return Err(argument_refused(
                "path",
                "a copy names its destination path",
                "send path, the file the copy is written to",
            ));
        }
        let target = Destination::new(
            args.path
                .or_else(|| destination.as_ref().map(|d| d.given.clone()))
                .ok_or_else(|| failure("save_path_required", "no save path"))?,
        );
        if args.copy
            && destination
                .as_ref()
                .is_some_and(|d| d.identity == target.identity)
        {
            return Err(argument_refused(
                "path",
                "a copy cannot be written to the graph's own active destination",
                "use a plain save to write the graph's active destination",
            ));
        }
        // A destination directory that does not exist cannot be
        // written; the writer would refuse before writing anything.
        if target
            .identity
            .parent()
            .is_some_and(|parent| !parent.is_dir())
        {
            return Err(refused(Refusal::Persistence {
                rule: "store_write_failed",
                message: format!(
                    "{}: the destination directory does not exist",
                    target.given.display()
                ),
            }));
        }
        let backing = self.backings.get_mut(&id).expect("matched above");
        // The destination is owned before anything is written; the
        // old handles stay held until the save is acknowledged.
        let handle = acquire(
            &backing.locks,
            self.graph_locks.as_deref(),
            &target.identity,
            &target.given,
            false,
        )?;
        let graph = self
            .graphs
            .get(&id)
            .ok_or_else(|| failure("document_unknown", &id))?;
        // Written at its identity, the file whose sidecar is held: a
        // symlink's target, never the link entry itself.
        match persist::save_staged(graph.graph_data(), &target.identity, format) {
            // A copy's lock covers its write only (wire v3
            // §8.1.2.1).
            Ok(()) if args.copy => drop(handle),
            Ok(()) => {
                let mut locks = Locks::new();
                if let Some(managed) = &backing.managed
                    && let Some(kept) = backing.locks.get(managed)
                {
                    locks.insert(managed.clone(), kept.clone());
                }
                locks.insert(target.identity.clone(), handle);
                // Obsolete source and destination locks drop here.
                backing.locks = locks;
                backing.mode = Mode::ExplicitSave {
                    destination: Some(target.clone()),
                    baseline: Some(graph.graph_data().clone()),
                    pristine: None,
                };
                changes.push(Self::change(
                    ChangeKind::PersistenceChanged,
                    Some(graph),
                    None,
                    None,
                ));
            }
            Err(persist::SaveFailure {
                refusal,
                after_rename,
            }) => {
                let refusal = match refusal {
                    // The destination may hold the new bytes: nothing
                    // is confirmed and no save-as lock is let go.
                    Refusal::Persistence { message, .. } if after_rename => {
                        if !args.copy {
                            backing.locks.entry(target.identity).or_insert(handle);
                        }
                        Refusal::Persistence {
                            rule: persist::STORE_WRITE_UNCERTAIN,
                            message,
                        }
                    }
                    refusal => refusal,
                };
                return Err(refused(refusal));
            }
        }
        Ok(json!({"document_id": id, "path": target.given}))
    }
}
