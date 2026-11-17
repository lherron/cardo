//! Managed graph files are locked while open, and while copied by the CLI.
use super::*;
use std::fs::File;

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// Default location for managed graphs. An owner router gets its default
    /// from cardo-app's OwnerControl::graphs_directory.
    pub fn graphs_directory(&mut self, path: impl Into<PathBuf>) {
        self.graphs_directory = Some(path.into());
    }

    pub(super) fn lock_graph_files(&self, args: &OpenArgs) -> Result<Vec<File>, DispatchFailure> {
        // Source-free memory graphs have no file to protect, including at
        // the synthetic managed location. Saved GraphSpec paths still lock.
        if args.source.is_none()
            && matches!(
                args.durability,
                Durability::None | Durability::ExplicitSave { path: None }
            )
        {
            return Ok(Vec::new());
        }
        let mut paths = BTreeSet::new();
        if let Some(dir) = &self.graphs_directory {
            paths.insert(dir.join(format!("{}.doms.json", args.graph_id)));
        }
        if let Some(path) = &args.source {
            paths.insert(path.clone());
        }
        match &args.durability {
            Durability::PerCommit { path } | Durability::ExplicitSave { path: Some(path) } => {
                paths.insert(path.clone());
            }
            _ => {}
        }
        paths
            .into_iter()
            .map(|path| {
                cardo_core::persist::lock_graph_file(&path)
                    .map_err(|e| failure("graph_open", &format!("{}: {e}", path.display())))
            })
            .collect()
    }
}
