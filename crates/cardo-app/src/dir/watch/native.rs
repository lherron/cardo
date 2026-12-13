//! Native subscriptions supply hints. Registration changes and lost events
//! require a fresh observation after coverage is in place.

use super::{Inbox, Path, PathBuf};
use cardo_core::platform::{FileIdentity, path_identity};
use notify::{Config, ErrorKind, RecursiveMode, Watcher};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq)]
struct Registration {
    mode: RecursiveMode,
    identity: FileIdentity,
}

fn registrations(targets: &BTreeSet<PathBuf>) -> BTreeMap<PathBuf, Registration> {
    let mut desired = BTreeMap::new();
    for target in targets {
        for path in target.ancestors() {
            let Ok(metadata) = path.metadata() else {
                continue;
            };
            if !metadata.is_dir() {
                continue;
            }
            let Ok(identity) = path_identity(path) else {
                continue;
            };
            let mode = if path == target {
                RecursiveMode::Recursive
            } else {
                RecursiveMode::NonRecursive
            };
            desired
                .entry(path.to_owned())
                .and_modify(|entry: &mut Registration| {
                    if mode == RecursiveMode::Recursive {
                        entry.mode = mode;
                    }
                })
                .or_insert(Registration { mode, identity });
            // A shallow parent watch detects replacement of the target.
            if path != target {
                break;
            }
        }
    }
    let recursive: BTreeSet<_> = desired
        .iter()
        .filter(|(_, entry)| entry.mode == RecursiveMode::Recursive)
        .map(|(path, _)| path.clone())
        .collect();
    desired.retain(|path, _| {
        !path
            .ancestors()
            .skip(1)
            .any(|parent| recursive.contains(parent))
    });
    desired
}

pub(super) struct Native {
    watcher: Box<dyn Watcher>,
    registered: BTreeMap<PathBuf, Registration>,
}

impl Native {
    pub(super) fn open(inbox: Arc<Inbox>) -> notify::Result<Box<dyn Watcher>> {
        let watcher = notify::RecommendedWatcher::new(
            move |event| inbox.event(event),
            Config::default().with_follow_symlinks(false),
        )?;
        Ok(Box::new(watcher))
    }

    pub(super) fn new(watcher: Box<dyn Watcher>) -> Self {
        Self {
            watcher,
            registered: BTreeMap::new(),
        }
    }

    pub(super) fn sync(&mut self, targets: &BTreeSet<PathBuf>) -> notify::Result<bool> {
        let mut desired = registrations(targets);
        let mut changed = false;
        for _ in 0..3 {
            if self.registered == desired {
                return Ok(changed);
            }
            self.apply(&desired)?;
            self.registered = desired;
            changed = true;
            // A root or ancestor can appear or be replaced while registering.
            desired = registrations(targets);
        }
        if self.registered == desired {
            return Ok(changed);
        }
        Err(notify::Error::generic(
            "module watch paths kept changing during registration",
        ))
    }

    fn apply(&mut self, desired: &BTreeMap<PathBuf, Registration>) -> notify::Result<()> {
        let mut paths = self.watcher.paths_mut();
        for (path, entry) in &self.registered {
            if desired.get(path) != Some(entry)
                && let Err(error) = paths.remove(path)
                && !matches!(
                    error.kind,
                    ErrorKind::WatchNotFound | ErrorKind::PathNotFound
                )
            {
                return Err(error);
            }
        }
        for (path, entry) in desired {
            if self.registered.get(path) != Some(entry) {
                paths.add(path, entry.mode)?;
            }
        }
        paths.commit()
    }
}

pub(super) fn touches(event: &Path, target: &Path) -> bool {
    if let Ok(relative) = event.strip_prefix(target) {
        return relative
            .iter()
            .all(|part| !part.to_string_lossy().starts_with('.') && part != "__pycache__");
    }
    target.starts_with(event)
}
