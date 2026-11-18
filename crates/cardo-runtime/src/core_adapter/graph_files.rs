//! Each graph's backing (wire v3 §8.1): its persistence mode, the confirmed
//! explicit-save baseline, and the cooperating sidecar locks it owns, keyed
//! by normalized path so an overlapping path reuses the graph's own handle.
use super::*;
use cardo_core::graph_data::GraphData;
use std::fs::File;
use std::path::Path;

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
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|dir| dir.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    let mut missing = Vec::new();
    let mut existing = absolute.as_path();
    loop {
        if let Ok(resolved) = existing.canonicalize() {
            return missing.iter().rev().fold(resolved, |p, name| p.join(name));
        }
        match (existing.parent(), existing.file_name()) {
            (Some(parent), Some(name)) => {
                missing.push(name);
                existing = parent;
            }
            _ => return absolute,
        }
    }
}

/// Takes `identity`'s lock, or reuses the handle `held` already owns.
/// `create` makes the directory, as opening a graph's store does; a save
/// destination's directory must already exist.
pub(super) fn acquire(
    held: &Locks,
    identity: &Path,
    given: &Path,
    create: bool,
) -> Result<Arc<File>, DispatchFailure> {
    if let Some(handle) = held.get(identity) {
        return Ok(handle.clone());
    }
    let locked = if create {
        persist::lock_graph_file(identity)
    } else {
        persist::lock_destination(identity)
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
    pub(super) fn readback(&self, graph: &GraphData) -> PersistenceReadback {
        match &self.mode {
            Mode::ExplicitSave {
                destination,
                baseline,
            } => PersistenceReadback::ExplicitSave {
                active_destination: destination.as_ref().map(|d| d.given.display().to_string()),
                saved_revision: baseline.as_ref().map(GraphData::revision),
                dirty: baseline
                    .as_ref()
                    .is_none_or(|saved| !same_authored(graph, saved)),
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
    /// Default location for managed graphs. An owner router gets its default
    /// from cardo-app's OwnerControl::graphs_directory.
    pub fn graphs_directory(&mut self, path: impl Into<PathBuf>) {
        self.graphs_directory = Some(path.into());
    }

    /// The locks an opening graph needs, reusing any `held` by the graph it
    /// replaces. Dropping the answer releases only what it newly took.
    pub(super) fn lock_graph_files(
        &self,
        args: &OpenArgs,
        held: &Locks,
    ) -> Result<(Locks, Option<PathBuf>), DispatchFailure> {
        // Source-free memory graphs have no file to protect, including at
        // the synthetic managed location. Saved GraphSpec paths still lock.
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
            locks.insert(identity.clone(), acquire(held, &identity, &given, true)?);
        }
        Ok((locks, managed))
    }

    /// A close's or replacement's guard, in owner order (wire v3 §8.1.3):
    /// the graph, its session, its revision, then unsaved explicit-save
    /// content unless `discard` authorizes dropping it.
    pub(super) fn admit_lifecycle(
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

    /// Removes an open graph and everything its session owned: backing
    /// locks, ingest bindings, sources and flags. `None` when not open.
    pub(super) fn retire_graph(&mut self, id: &str) -> Option<Graph<D>> {
        let graph = self.graphs.remove(id)?;
        self.backings.remove(id);
        self.ingest_only.remove(id);
        self.flags.remove(id);
        self.ingest.detach_graph(id);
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
}
