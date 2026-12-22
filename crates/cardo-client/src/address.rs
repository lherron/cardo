//! `<mount>[@<owner>][/<graph>]` (`docs/cardo-lattice-v1.md` §5.1, §5.4).

use crate::failure::Failure as Fail;

/// Which kernel a call goes to, and optionally which owner and graph in it.
/// Written `<mount>[@<owner>][/<graph>]`: `notes`, `notes:work/todo`,
/// `notes@main/todo`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Address {
    /// `<kernel>` or `<kernel>:<instance>`: the registry record's name.
    pub mount: String,
    /// The owner inside the kernel; `None` uses its default or only owner.
    pub owner: Option<String>,
    /// The graph; `None` uses the only graph the owner has open.
    pub graph: Option<String>,
}

impl Address {
    /// Reads `<mount>[@<owner>][/<graph>]`. An empty part is a
    /// [`Failure::Usage`](crate::Failure::Usage).
    pub fn parse(text: &str) -> Result<Address, Fail> {
        let (rest, graph) = match text.split_once('/') {
            Some((rest, graph)) => (rest, Some(graph)),
            None => (text, None),
        };
        let (mount, owner) = match rest.split_once('@') {
            Some((mount, owner)) => (mount, Some(owner)),
            None => (rest, None),
        };
        let bad = |what: &str| {
            Fail::Usage(format!(
                "{text:?}: {what}; an address is <mount>[@<owner>][/<graph>]"
            ))
        };
        if mount.is_empty() {
            return Err(bad("the mount is empty"));
        }
        if owner.is_some_and(str::is_empty) {
            return Err(bad("the owner after @ is empty"));
        }
        if graph.is_some_and(str::is_empty) {
            return Err(bad("the graph after / is empty"));
        }
        Ok(Address {
            mount: mount.to_string(),
            owner: owner.map(str::to_string),
            graph: graph.map(str::to_string),
        })
    }

    /// The kernel's name: the mount before any `:<instance>`.
    pub fn app(&self) -> &str {
        self.mount
            .split_once(':')
            .map_or(&self.mount, |(app, _)| app)
    }

    /// The instance name after `:`, if the mount has one.
    pub fn instance(&self) -> Option<&str> {
        self.mount.split_once(':').map(|(_, instance)| instance)
    }
}
