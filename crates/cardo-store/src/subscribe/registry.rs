//! The subscription registry (docs/cardo-subscriptions-v1.md §7): the running
//! cursored subscriptions, and the stored cursors of each source the product
//! asks it to watch.
//!
//! A must-see consumer that isn't running still holds its source's fence
//! (§3), so a report built only from running drivers would hide the oldest
//! blocker. [`SubscriptionRegistry::watch_cursors`] reads `cursors::list` and
//! `min_consumer_cursor` for a source every poll, on the registry's own
//! thread, and caches them. A [`report`](SubscriptionRegistry::report) reads
//! only memory, so a kernel's owner thread can answer one without ever
//! reading a product database.

use super::status::SubscriptionStatus;
use super::{SubscribeError, driver};
use crate::cursors::{self, Cursor, StoredCursor};
use crate::ledger::LedgerSource;
use rusqlite::Connection;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, SystemTime};

/// The running cursored subscriptions and the watched sources' cursors.
/// Clones share one registry.
#[derive(Clone)]
pub struct SubscriptionRegistry {
    inner: Arc<Inner>,
}

struct Inner {
    poll: Duration,
    /// One entry per running subscription: it goes when its handle and its
    /// driver thread have both let go of the status.
    running: Mutex<Vec<Weak<Mutex<SubscriptionStatus>>>>,
    watched: Mutex<BTreeMap<String, Watched>>,
}

/// One watched source as the registry's watcher last read it.
#[derive(Debug, Clone, PartialEq)]
pub struct Watched {
    /// The source's name.
    pub source: String,
    /// When the cache was read; `None` until the first read lands.
    pub as_of: Option<SystemTime>,
    /// The source's incarnation.
    pub incarnation: Option<String>,
    /// The source's head.
    pub head: Option<i64>,
    /// The source's floor.
    pub floor: Option<i64>,
    /// Every stored cursor on the source, by consumer.
    pub cursors: Vec<StoredCursor>,
    /// The retention fence at `incarnation`: the lowest must-see cursor, or
    /// `None` when nothing fences the source.
    pub fence: Option<i64>,
    /// The last read's failure; the rest of the cache is the read before it.
    pub error: Option<String>,
}

impl Watched {
    fn new(source: &str) -> Self {
        Self {
            source: source.to_owned(),
            as_of: None,
            incarnation: None,
            head: None,
            floor: None,
            cursors: Vec::new(),
            fence: None,
            error: None,
        }
    }
}

/// A stored cursor on a watched source with no running driver.
#[derive(Debug, Clone, PartialEq)]
pub struct Dormant {
    /// The consumer's stored row.
    pub stored: StoredCursor,
    /// The source's head when the watcher last read it.
    pub head: Option<i64>,
    /// The source's floor when the watcher last read it.
    pub floor: Option<i64>,
    /// `head - seq` at the source's incarnation; `None` at another.
    pub behind: Option<i64>,
    /// Whether this row is at the source's retention fence.
    pub holds_fence: bool,
}

/// One subscription in a [`Report`].
#[derive(Debug, Clone, PartialEq)]
pub enum Entry {
    /// A subscription with a running driver, as the driver reports it.
    Running(SubscriptionStatus),
    /// A stored consumer with no running driver.
    Dormant(Dormant),
}

impl Entry {
    /// The consumer's name.
    pub fn consumer(&self) -> &str {
        match self {
            Self::Running(status) => &status.consumer,
            Self::Dormant(dormant) => &dormant.stored.consumer,
        }
    }

    /// The name of the source it reads.
    pub fn source(&self) -> &str {
        match self {
            Self::Running(status) => &status.source,
            Self::Dormant(dormant) => &dormant.stored.source,
        }
    }
}

/// Whether the consumer that holds a fence is running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HolderState {
    /// It has a running driver in this registry.
    Running,
    /// It has only its stored row.
    Dormant,
}

impl HolderState {
    /// The stable text: `running` or `dormant`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Dormant => "dormant",
        }
    }
}

/// A watched source's retention fence: the oldest must-see cursor at the
/// source's incarnation and the consumer that holds it. `seq` is `None` when
/// nothing fences the source.
#[derive(Debug, Clone, PartialEq)]
pub struct Fence {
    /// The source's name.
    pub source: String,
    /// The source's incarnation; `None` until the first read lands.
    pub incarnation: Option<String>,
    /// The fence: a delete that honours it stops at this seq.
    pub seq: Option<i64>,
    /// The consumer whose cursor is at the fence.
    pub holder: Option<String>,
    /// Whether that consumer is running.
    pub holder_state: Option<HolderState>,
    /// When the watcher last read the source; `None` until the first read
    /// lands.
    pub as_of: Option<SystemTime>,
}

/// What `subscriptions.status` answers (docs/cardo-wire-v3.md §17).
#[derive(Debug, Clone, PartialEq)]
pub struct Report {
    /// Running entries, then each watched source's dormant rows, by source
    /// and consumer.
    pub entries: Vec<Entry>,
    /// One per watched source, by source.
    pub fences: Vec<Fence>,
}

impl Default for SubscriptionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SubscriptionRegistry {
    /// A registry whose watchers read every second.
    pub fn new() -> Self {
        Self::with_poll(Duration::from_secs(1))
    }

    /// A registry whose watchers read every `poll`.
    pub fn with_poll(poll: Duration) -> Self {
        Self {
            inner: Arc::new(Inner {
                poll,
                running: Mutex::new(Vec::new()),
                watched: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    pub(super) fn add(&self, status: &Arc<Mutex<SubscriptionStatus>>) {
        let mut running = lock(&self.inner.running);
        running.retain(|entry| entry.strong_count() > 0);
        running.push(Arc::downgrade(status));
    }

    /// Every running subscription's status, by source and consumer.
    pub fn running(&self) -> Vec<SubscriptionStatus> {
        let mut running = lock(&self.inner.running);
        running.retain(|entry| entry.strong_count() > 0);
        let mut statuses: Vec<SubscriptionStatus> = running
            .iter()
            .filter_map(Weak::upgrade)
            .map(|status| driver::lock(&status).clone())
            .collect();
        statuses.sort_by(|a, b| (&a.source, &a.consumer).cmp(&(&b.source, &b.consumer)));
        statuses
    }

    /// Every watched source's cache, by source.
    pub fn watched(&self) -> Vec<Watched> {
        lock(&self.inner.watched).values().cloned().collect()
    }

    /// Starts a thread that reads `source`'s stored cursors and fence every
    /// poll, through a connection from `conn_factory` on the source's fence
    /// database. It stops once every clone of the registry is gone.
    /// Refuses a source already watched.
    pub fn watch_cursors<S, F>(&self, source: Arc<S>, conn_factory: F) -> Result<(), SubscribeError>
    where
        S: LedgerSource + 'static,
        F: Fn() -> rusqlite::Result<Connection> + Send + 'static,
    {
        let name = source.source().to_owned();
        {
            let mut watched = lock(&self.inner.watched);
            if watched.contains_key(&name) {
                return Err(SubscribeError::InvalidSpec(format!(
                    "source {name:?} is already watched"
                )));
            }
            watched.insert(name.clone(), Watched::new(&name));
        }
        let registry = Arc::downgrade(&self.inner);
        std::thread::Builder::new()
            .name(format!("cardo-registry-{name}"))
            .spawn(move || watch(registry, &*source, &conn_factory))
            .map(drop)
            .map_err(|error| {
                lock(&self.inner.watched).remove(&name);
                SubscribeError::Spawn(error)
            })
    }

    /// The running entries, each watched source's dormant rows and its
    /// fence; only `consumer`'s entries when it is given.
    pub fn report(&self, consumer: Option<&str>) -> Report {
        let running = self.running();
        let watched = self.watched();
        let is_running = |source: &str, consumer: &str| {
            running
                .iter()
                .any(|status| status.source == source && status.consumer == consumer)
        };
        let mut entries: Vec<Entry> = running.iter().cloned().map(Entry::Running).collect();
        let mut fences = Vec::new();
        for cache in &watched {
            let current =
                |cursor: &Cursor| cache.incarnation.as_deref() == Some(&cursor.incarnation);
            let holder = cache.fence.and_then(|seq| {
                cache.cursors.iter().find(|stored| {
                    stored.must_see && current(&stored.cursor) && stored.cursor.seq == seq
                })
            });
            for stored in &cache.cursors {
                if is_running(&cache.source, &stored.consumer) {
                    continue;
                }
                let at_current = current(&stored.cursor);
                entries.push(Entry::Dormant(Dormant {
                    head: cache.head,
                    floor: cache.floor,
                    behind: cache
                        .head
                        .filter(|_| at_current)
                        .map(|head| (head - stored.cursor.seq).max(0)),
                    holds_fence: stored.must_see
                        && at_current
                        && cache.fence == Some(stored.cursor.seq),
                    stored: stored.clone(),
                }));
            }
            fences.push(Fence {
                source: cache.source.clone(),
                incarnation: cache.incarnation.clone(),
                seq: holder.map(|stored| stored.cursor.seq),
                holder: holder.map(|stored| stored.consumer.clone()),
                holder_state: holder.map(|stored| {
                    if is_running(&cache.source, &stored.consumer) {
                        HolderState::Running
                    } else {
                        HolderState::Dormant
                    }
                }),
                as_of: cache.as_of,
            });
        }
        if let Some(consumer) = consumer {
            entries.retain(|entry| entry.consumer() == consumer);
        }
        Report { entries, fences }
    }
}

/// The watcher: one read per poll until the registry is gone. A failed read
/// keeps the last good cache, records the error, and reopens the connection
/// at the next poll.
fn watch<F>(registry: Weak<Inner>, source: &dyn LedgerSource, conn_factory: &F)
where
    F: Fn() -> rusqlite::Result<Connection>,
{
    let mut conn: Option<Connection> = None;
    loop {
        let read = read(source, conn_factory, &mut conn);
        let Some(inner) = registry.upgrade() else {
            return;
        };
        let poll = inner.poll;
        if let Some(cache) = lock(&inner.watched).get_mut(source.source()) {
            match read {
                Ok(fresh) => *cache = fresh,
                Err(error) => {
                    conn = None;
                    cache.error = Some(error);
                }
            }
        }
        drop(inner);
        std::thread::sleep(poll);
    }
}

fn read<F>(
    source: &dyn LedgerSource,
    conn_factory: &F,
    conn: &mut Option<Connection>,
) -> Result<Watched, String>
where
    F: Fn() -> rusqlite::Result<Connection>,
{
    if conn.is_none() {
        *conn = Some(conn_factory().map_err(|error| error.to_string())?);
    }
    let conn = conn.as_ref().expect("opened above");
    let name = source.source();
    let incarnation = source.incarnation().map_err(|error| error.to_string())?;
    let head = source.head().map_err(|error| error.to_string())?;
    let floor = source.floor().map_err(|error| error.to_string())?;
    let cursors = cursors::list(conn, name).map_err(|error| error.to_string())?;
    let fence = cursors::min_consumer_cursor(conn, name, &incarnation)
        .map_err(|error| error.to_string())?;
    Ok(Watched {
        source: name.to_owned(),
        as_of: Some(SystemTime::now()),
        incarnation: Some(incarnation),
        head: Some(head),
        floor: Some(floor),
        cursors,
        fence,
        error: None,
    })
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}
