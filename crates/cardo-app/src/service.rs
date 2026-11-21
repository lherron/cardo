//! Services: the opening for a product's own threads (design
//! `cardo-lattice-v1.md` §9.2), and the health every app reports.

use crate::args::Paths;
use crate::log::{Logger, now};
use cardo_runtime::service::KernelClient;
use crossbeam_channel::Sender;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fmt;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

/// Why something refused or failed: a code, a sentence, and the one thing
/// to do about it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub code: String,
    pub message: String,
    pub fix: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "read_details"
    )]
    details: Option<Box<serde_json::Map<String, Value>>>,
}

// Failure is returned by public handler closures: stay below clippy::result_large_err.
const _: () = assert!(std::mem::size_of::<Failure>() <= 80);

impl Failure {
    pub fn new(code: &str, message: impl Into<String>, fix: impl Into<String>) -> Failure {
        Failure {
            code: code.into(),
            message: message.into(),
            fix: fix.into(),
            details: None,
        }
    }

    /// Product evidence beside the reserved `violations` member.
    /// Panics on a non-object or a reserved key: both are programming errors.
    pub fn with_details(mut self, details: Value) -> Self {
        let details = details
            .as_object()
            .expect("Failure details must be a JSON object");
        assert!(
            !details.contains_key("violations"),
            "Failure details reserve violations"
        );
        self.details = Some(Box::new(details.clone()));
        self
    }

    pub(crate) fn refusal(&self, path: &str) -> cardo_runtime::wire3::Refusal {
        let mut details = self.details.as_deref().cloned().unwrap_or_default();
        details.insert(
            "violations".into(),
            json!([{"path":path, "rule":self.code,
            "message":self.message, "fix":self.fix}]),
        );
        cardo_runtime::wire3::Refusal {
            code: self.code.clone(),
            message: self.message.clone(),
            details: Value::Object(details),
        }
    }

    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("Failure serializes")
    }
}

fn read_details<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Box<serde_json::Map<String, Value>>>, D::Error> {
    let details = Option::<Box<serde_json::Map<String, Value>>>::deserialize(deserializer)?;
    if details
        .as_ref()
        .is_some_and(|d| d.contains_key("violations"))
    {
        return Err(serde::de::Error::custom(
            "Failure details reserve violations",
        ));
    }
    Ok(details)
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}; fix: {}", self.code, self.message, self.fix)
    }
}

impl std::error::Error for Failure {}

/// A product thread, or set of threads, with a lifecycle: a watcher, an
/// HTTP listener, a simulation.
///
/// `start` runs on the thread that runs the app, in declaration order,
/// after the graphs open and before the wire binds; it starts the service's
/// threads (with [`Context::spawn`] to have cardo watch them) and returns.
/// `stop` runs in reverse order after the wire stops, once the service's
/// stop signal is set; then cardo joins the threads it spawned.
pub trait Service: Send + 'static {
    /// The name `kernel.health` reports.
    fn name(&self) -> String;
    fn start(&mut self, ctx: &Context) -> Result<(), Failure>;
    fn stop(&mut self) {}
}

/// Set once, when the app asks a service to stop.
#[derive(Clone, Default)]
pub struct StopSignal(Arc<(Mutex<bool>, Condvar)>);

impl StopSignal {
    pub fn is_set(&self) -> bool {
        *self.0.0.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    /// Blocks until set or until `timeout`; answers whether it is set.
    pub fn wait(&self, timeout: Duration) -> bool {
        let (set, wake) = &*self.0;
        let guard = set.lock().unwrap_or_else(|poison| poison.into_inner());
        let (guard, _) = wake
            .wait_timeout_while(guard, timeout, |set| !*set)
            .unwrap_or_else(|poison| poison.into_inner());
        *guard
    }

    pub(crate) fn set(&self) {
        let (set, wake) = &*self.0;
        *set.lock().unwrap_or_else(|poison| poison.into_inner()) = true;
        wake.notify_all();
    }
}

/// What ends the app's wait for a stop.
pub(crate) enum Trigger {
    /// A clean stop: a signal, `kernel.stop`, a service asking.
    Stop(String),
    /// A service failed; essential or optional is decided by the app.
    Service { name: String, failure: Failure },
}

/// The state `kernel.health` reports for each service.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceState {
    Starting,
    Running,
    Failed,
    Stopping,
    Stopped,
}

#[derive(Clone, Debug, Serialize)]
pub struct ServiceHealth {
    pub name: String,
    pub essential: bool,
    pub main_thread: bool,
    pub state: ServiceState,
    pub since: String,
    pub failure: Option<Failure>,
}

/// Every service's state, shared by the app and `kernel.health`. An
/// embedder that composes the parts reports its own services here.
#[derive(Clone, Default)]
pub struct Health(Arc<Mutex<Vec<ServiceHealth>>>);

impl Health {
    pub fn register(&self, name: &str, essential: bool, main_thread: bool) {
        self.lock().push(ServiceHealth {
            name: name.into(),
            essential,
            main_thread,
            state: ServiceState::Starting,
            since: now(),
            failure: None,
        });
    }

    pub fn set(&self, name: &str, state: ServiceState, failure: Option<Failure>) {
        if let Some(service) = self.lock().iter_mut().find(|s| s.name == name) {
            // A failed service stays failed through its stop.
            if service.state == ServiceState::Failed && state != ServiceState::Failed {
                return;
            }
            service.state = state;
            service.since = now();
            if failure.is_some() {
                service.failure = failure;
            }
        }
    }

    pub fn essential(&self, name: &str) -> bool {
        self.lock()
            .iter()
            .find(|s| s.name == name)
            .is_none_or(|s| s.essential)
    }

    pub fn services(&self) -> Vec<ServiceHealth> {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<ServiceHealth>> {
        self.0.lock().unwrap_or_else(|poison| poison.into_inner())
    }
}

/// What a service is given: the in-process kernel client, the app's paths,
/// a logger, its stop signal and the optional managed store.
#[derive(Clone)]
pub struct Context {
    pub(crate) inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pub(crate) app: String,
    pub(crate) mount: String,
    pub(crate) service: String,
    pub(crate) paths: Paths,
    pub(crate) client: Option<KernelClient>,
    pub(crate) store: Option<cardo_store::Store>,
    pub(crate) log: Logger,
    pub(crate) stop: StopSignal,
    pub(crate) triggers: Sender<Trigger>,
    pub(crate) health: Health,
    pub(crate) threads: Mutex<Vec<JoinHandle<()>>>,
}

impl Context {
    pub fn app(&self) -> &str {
        &self.inner.app
    }

    pub fn mount(&self) -> &str {
        &self.inner.mount
    }

    /// The service this context belongs to.
    pub fn service(&self) -> &str {
        &self.inner.service
    }

    pub fn paths(&self) -> &Paths {
        &self.inner.paths
    }

    /// The in-process client of the app's owner (its default owner, for an
    /// app with several). `None` only for a routed app with no default.
    pub fn client(&self) -> Option<&KernelClient> {
        self.inner.client.as_ref()
    }

    pub fn store(&self) -> Option<&cardo_store::Store> {
        self.inner.store.as_ref()
    }

    /// The kernel log, as component `<app>.<service>`.
    pub fn log(&self) -> &Logger {
        &self.inner.log
    }

    pub fn stopping(&self) -> &StopSignal {
        &self.inner.stop
    }

    /// Asks the app to shut down in order, as `kernel.stop` does.
    pub fn request_stop(&self, reason: &str) {
        let _ = self.inner.triggers.send(Trigger::Stop(format!(
            "service {} asked to stop: {reason}",
            self.inner.service
        )));
    }

    /// Reports this service failed. An essential service's failure stops
    /// the app with the reason in its record; an optional one's is logged,
    /// shown by `kernel.health`, and the app keeps serving.
    pub fn fail(&self, failure: Failure) {
        if self.inner.stop.is_set() {
            self.inner.log.warn(
                "service.failed_while_stopping",
                json!({"service": self.inner.service, "failure": failure.to_json()}),
            );
            return;
        }
        self.inner.health.set(
            &self.inner.service,
            ServiceState::Failed,
            Some(failure.clone()),
        );
        let _ = self.inner.triggers.send(Trigger::Service {
            name: self.inner.service.clone(),
            failure,
        });
    }

    /// Runs `body` on a thread cardo watches: an `Err` or a panic is this
    /// service's failure, and the thread is joined when the service stops.
    /// `body` should return once [`stopping`](Self::stopping) is set.
    pub fn spawn(
        &self,
        name: &str,
        body: impl FnOnce() -> Result<(), Failure> + Send + 'static,
    ) -> std::io::Result<()> {
        let ctx = self.clone();
        let thread = std::thread::Builder::new()
            .name(format!("{}:{name}", self.inner.service))
            .spawn(move || {
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
                let failure = match outcome {
                    Ok(Ok(())) => return,
                    Ok(Err(failure)) => failure,
                    Err(payload) => Failure::new(
                        "service_panicked",
                        format!(
                            "service {} panicked: {}",
                            ctx.inner.service,
                            panic_message(&*payload)
                        ),
                        "fix the panic the service names in the kernel log, then start the kernel again",
                    ),
                };
                ctx.fail(failure);
            })?;
        self.inner
            .threads
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push(thread);
        Ok(())
    }

    pub(crate) fn join_threads(&self) {
        let threads = std::mem::take(
            &mut *self
                .inner
                .threads
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()),
        );
        for thread in threads {
            let _ = thread.join();
        }
    }
}

pub(crate) fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|reason| reason.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic without a message".into())
}
