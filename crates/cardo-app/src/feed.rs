//! Rust feeds: ingest bindings declared at start.
use cardo_runtime::core_adapter::WorkerFactory;
use cardo_store::ledger::Wake;
use serde_json::Value;
use std::time::Duration;

/// One named ingest binding, attached after its declared graph opens.
pub struct Feed {
    pub(crate) graph: String,
    pub(crate) binding: String,
    pub(crate) operation: String,
    pub(crate) config: Value,
    pub(crate) interval: Duration,
    pub(crate) worker: WorkerFactory,
    pub(crate) wake: Option<Wake>,
}

impl Feed {
    /// A feed into `graph`, which the same openings must open. `binding` names
    /// it within the graph and `operation` is a declared ingest operation.
    /// `config` goes to that operation, `interval` is how often it runs
    /// without a hint and `worker` makes the provider's worker. Feeds of one
    /// provider must share one factory, cloned with `Arc::clone`.
    pub fn new(
        graph: impl Into<String>,
        binding: impl Into<String>,
        operation: impl Into<String>,
        config: Value,
        interval: Duration,
        worker: WorkerFactory,
    ) -> Self {
        Self {
            graph: graph.into(),
            binding: binding.into(),
            operation: operation.into(),
            config,
            interval,
            worker,
            wake: None,
        }
    }

    /// Also runs the feed when `source` hints that there is something new.
    /// Hints may merge, and the interval still applies.
    pub fn wake(mut self, source: Wake) -> Self {
        self.wake = Some(source);
        self
    }
}

#[derive(Default)]
pub(crate) struct FeedWakes {
    stop: Option<crossbeam_channel::Sender<()>>,
    threads: Vec<std::thread::JoinHandle<()>>,
}
impl FeedWakes {
    pub(crate) fn start(feeds: Vec<Feed>, waker: cardo_runtime::ingest::IngestWaker) -> Self {
        let (stop, stopped) = crossbeam_channel::bounded::<()>(0);
        let mut threads = Vec::new();
        for feed in feeds {
            if let Some(wake) = feed.wake {
                let stopped = stopped.clone();
                let waker = waker.clone();
                threads.push(std::thread::spawn(move || loop {
                    crossbeam_channel::select! {
                        recv(stopped) -> _ => break,
                        recv(wake.receiver()) -> hint => {
                            if hint.is_err() || !waker.wake(&feed.graph, &feed.binding) { break; }
                        }
                    }
                }));
            }
        }
        Self {
            stop: Some(stop),
            threads,
        }
    }
}
impl Drop for FeedWakes {
    fn drop(&mut self) {
        self.stop.take();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}
