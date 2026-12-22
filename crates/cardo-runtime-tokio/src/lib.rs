//! A tokio adapter over the synchronous cardo runtime.
//!
//! Use this crate when a tokio program embeds a cardo runtime and calls it
//! from async code. A program without tokio uses `cardo-runtime`'s
//! [`KernelClient`] directly. A program in another process talks to the
//! kernel's socket instead (`cardo-client`).
//!
//! ```
//! use cardo_runtime::service::{KernelClient, Observation};
//! use cardo_runtime_tokio::AsyncKernelClient;
//! use std::future::poll_fn;
//! use std::pin::Pin;
//! use futures_core::Stream;
//!
//! /// Prints each change's sequence number until the runtime stops or this
//! /// reader falls too far behind.
//! async fn follow(client: KernelClient) {
//!     let client = AsyncKernelClient::new(client);
//!     let Ok(mut changes) = client.subscribe().await else {
//!         return;
//!     };
//!     while let Some(Observation::Change(change)) =
//!         poll_fn(|cx| Pin::new(&mut changes).poll_next(cx)).await
//!     {
//!         println!("{:?}", change.seq);
//!     }
//! }
//! ```
//!
//! The runtime core stays synchronous: one owner thread behind bounded
//! crossbeam channels. Everything here keeps a tokio worker off those
//! channels.
//!
//! - [`AsyncKernelClient`] runs each owner round trip (admission, snapshot,
//!   subscribe, resume) on the blocking pool, and a [`Reply`] waits there
//!   too, so awaiting one never parks a worker.
//! - A [`SubscriptionStream`] is a `Stream` of [`Observation`]s. A dedicated
//!   thread per subscription pumps the runtime's queue into a one-slot tokio
//!   channel and blocks on it when the consumer is slow, so the runtime's
//!   overflow rule is unchanged: a slow consumer fills its own runtime queue
//!   and gets exactly one `Lagged`, then the stream ends.
//! - A [`ResumeStream`] yields the ring's retained lines and then the live
//!   observations of the subscription taken atomically with that read.
//! - [`spawn_wire`] runs a [`WireServer`] on its own thread and returns a
//!   [`WireTask`] that is stopped and awaited from async code.
//!
//! Every call needs a tokio runtime context; the blocking pool's default
//! bound (512 threads) caps how many replies can be awaited at once before
//! the rest queue. Each [`SubscriptionStream`] costs one OS thread (256 KiB
//! stack) for as long as it lives, so hundreds of streams are hundreds of
//! threads.
//!
//! The kernel's subscriptions are the **live** class. A cursored subscription
//! (`cardo_store::subscribe`) already runs on its own driver thread;
//! [`AsyncCursoredHandle`] only makes its stop and status awaitable.

use cardo_runtime::service::{
    AdmissionRefusal, CommandId, CorrelatedReply, DispatchFailure, KernelClient, Observation,
    OwnerFailure, ReplyWaiter, Request, RingLine, RuntimeOwner, ServiceSeq, ServiceSnapshot,
    ShutdownReport, Subscription,
};
use cardo_runtime::wire3::{WireServer, WireStop};
use cardo_store::subscribe::{CursoredHandle, SubscriptionStatus};
use futures_core::Stream;
use std::collections::BTreeSet;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinError, JoinHandle, spawn_blocking};

/// A pump thread only receives, matches and sends.
const PUMP_STACK: usize = 256 * 1024;

/// A [`KernelClient`] whose calls are awaited. Cloneable, like the client
/// it wraps.
#[derive(Clone)]
pub struct AsyncKernelClient {
    client: KernelClient,
}

impl AsyncKernelClient {
    /// Wraps `client`.
    pub fn new(client: KernelClient) -> Self {
        Self { client }
    }

    /// The wrapped synchronous client, for code already off the executor.
    pub fn blocking(&self) -> &KernelClient {
        &self.client
    }

    /// Submits `request`. Resolves once the owner admits or refuses it; the
    /// receipt's [`Reply`] resolves when the command is terminal.
    pub async fn request(&self, request: Request) -> Result<Receipt, AdmissionRefusal> {
        let client = self.client.clone();
        let receipt = blocking(move || client.request(request)).await?;
        Ok(Receipt {
            command_id: receipt.command_id,
            reply: Reply::new(receipt.reply),
        })
    }

    /// Submits `request` and awaits its terminal reply.
    pub async fn call(&self, request: Request) -> Result<CorrelatedReply, CallFailure> {
        let receipt = self.request(request).await.map_err(CallFailure::Refused)?;
        receipt.reply.await.map_err(|_| CallFailure::ReplyLost)
    }

    /// Asks the owner to cancel an earlier command. The returned receipt is the
    /// cancel's own; the target still sends its own terminal reply.
    pub async fn cancel(&self, target_command_id: CommandId) -> Result<Receipt, AdmissionRefusal> {
        self.request(Request::Cancel(cardo_runtime::service::CancelRequest::new(
            target_command_id,
        )))
        .await
    }

    /// The current graphs and cursor, without subscribing.
    pub async fn snapshot(&self) -> Result<ServiceSnapshot, DispatchFailure> {
        let client = self.client.clone();
        blocking(move || client.snapshot()).await
    }

    /// A live subscription (the runtime's snapshot, cursor and change queue,
    /// taken atomically) as a `Stream`.
    pub async fn subscribe(&self) -> Result<SubscriptionStream, AdmissionRefusal> {
        let client = self.client.clone();
        let subscription = blocking(move || client.subscribe()).await?;
        Ok(SubscriptionStream::new(subscription, self.clone()))
    }

    /// Resumes after `after` (`docs/cardo-wire-v3.md` §11): a `Stream` of the retained ring
    /// lines and then live observations, or `Lagged` when the ring no longer
    /// holds every line after `after`. `graphs` limits the graphs
    /// consulted, as [`KernelClient::resume`](cardo_runtime::service::KernelClient::resume).
    pub async fn resume(
        &self,
        after: ServiceSeq,
        graphs: Option<BTreeSet<String>>,
    ) -> Result<Resumed, AdmissionRefusal> {
        let client = self.client.clone();
        Ok(
            match blocking(move || client.resume(after, graphs)).await? {
                cardo_runtime::service::Resumed::Replay {
                    lines,
                    subscription,
                } => Resumed::Replay(ResumeStream {
                    lines: lines.into_iter(),
                    live: SubscriptionStream::new(subscription, self.clone()),
                }),
                cardo_runtime::service::Resumed::Lagged {
                    after,
                    oldest,
                    newest,
                } => Resumed::Lagged {
                    after,
                    oldest,
                    newest,
                },
            },
        )
    }
}

/// Why [`AsyncKernelClient::call`] produced no reply.
#[derive(Debug, Clone, PartialEq)]
pub enum CallFailure {
    /// The owner did not admit the request.
    Refused(AdmissionRefusal),
    /// The owner stopped without answering.
    ReplyLost,
}

/// An admitted command: its id, for a cancel, and its awaitable reply.
pub struct Receipt {
    /// Names the command in [`AsyncKernelClient::cancel`].
    pub command_id: CommandId,
    /// Resolves when the command is terminal.
    pub reply: Reply,
}

/// The owner stopped without answering a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplyLost;

/// A command's terminal reply. The wait starts on the blocking pool at the
/// first poll; dropping an unpolled `Reply` holds no thread.
pub struct Reply {
    waiter: Option<ReplyWaiter>,
    wait: Option<JoinHandle<Option<CorrelatedReply>>>,
}

impl Reply {
    fn new(waiter: ReplyWaiter) -> Self {
        Self {
            waiter: Some(waiter),
            wait: None,
        }
    }
}

impl Future for Reply {
    type Output = Result<CorrelatedReply, ReplyLost>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(waiter) = self.waiter.take() {
            self.wait = Some(spawn_blocking(move || waiter.recv().ok()));
        }
        let Some(wait) = self.wait.as_mut() else {
            return Poll::Ready(Err(ReplyLost));
        };
        let reply = ready!(Pin::new(wait).poll(cx));
        self.wait = None;
        Poll::Ready(
            reply
                .unwrap_or_else(|failure| rethrow(failure))
                .ok_or(ReplyLost),
        )
    }
}

/// A live subscription as a `Stream`: changes in seq order, then on overflow
/// exactly one `Lagged`, or `Closed` when the owner shuts down, and then the
/// end of the stream. Recover from a lag by subscribing again. Dropping the
/// stream unsubscribes.
pub struct SubscriptionStream {
    initial: ServiceSnapshot,
    cursor: ServiceSeq,
    receiver: mpsc::Receiver<Observation>,
    stop: Option<crossbeam_channel::Sender<()>>,
    client: AsyncKernelClient,
}

impl SubscriptionStream {
    fn new(subscription: Subscription, client: AsyncKernelClient) -> Self {
        let initial = subscription.initial().clone();
        let cursor = subscription.cursor();
        // One slot: the runtime's own bounded queue stays the buffer that
        // decides a lag.
        let (sender, receiver) = mpsc::channel(1);
        let (stop, stopping) = crossbeam_channel::bounded::<()>(0);
        std::thread::Builder::new()
            .name("cardo-subscription".into())
            .stack_size(PUMP_STACK)
            .spawn(move || pump(subscription, sender, stopping))
            .expect("spawn subscription pump");
        Self {
            initial,
            cursor,
            receiver,
            stop: Some(stop),
            client,
        }
    }

    /// The snapshot taken as the subscription started. Changes follow it.
    pub fn initial(&self) -> &ServiceSnapshot {
        &self.initial
    }

    /// The seq of the last change this stream yielded, or the subscription's
    /// starting cursor.
    pub fn cursor(&self) -> ServiceSeq {
        self.cursor
    }

    /// A plain snapshot of the current graphs and cursor. It does not
    /// re-arm a lagged stream: that one has ended, and the caller subscribes
    /// again.
    pub async fn resync(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
        let snapshot = self.client.snapshot().await?;
        self.cursor = snapshot.cursor;
        Ok(snapshot)
    }
}

impl Drop for SubscriptionStream {
    fn drop(&mut self) {
        // Unblock a full blocking_send, and wake an idle select immediately.
        self.receiver.close();
        self.stop.take();
    }
}

impl Stream for SubscriptionStream {
    type Item = Observation;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Observation>> {
        let observation = ready!(self.receiver.poll_recv(cx));
        if let Some(Observation::Change(change)) = &observation {
            self.cursor = change.seq;
        }
        Poll::Ready(observation)
    }
}

/// Moves one subscription's observations into its stream until either side
/// ends. A slow consumer blocks the send, so the runtime queue behind it
/// fills and lags exactly as it would for a synchronous reader.
fn pump(
    mut subscription: Subscription,
    sender: mpsc::Sender<Observation>,
    stopping: crossbeam_channel::Receiver<()>,
) {
    loop {
        let received = crossbeam_channel::select_biased! {
            recv(stopping) -> _ => return,
            recv(subscription.receiver()) -> received => received,
        };
        let Some(observation) = subscription.complete_recv(received) else {
            return;
        };
        if sender.blocking_send(observation).is_err() {
            return;
        }
    }
}

/// The answer to [`AsyncKernelClient::resume`].
pub enum Resumed {
    /// The ring still held every line after the cursor.
    Replay(ResumeStream),
    /// The cursor is older than the ring retains, or newer than the newest
    /// seq; nothing was subscribed.
    Lagged {
        /// The cursor the caller asked to resume after.
        after: ServiceSeq,
        /// The oldest seq the ring retains.
        oldest: ServiceSeq,
        /// The newest seq published.
        newest: ServiceSeq,
    },
}

/// One item of a [`ResumeStream`].
#[derive(Debug, Clone, PartialEq)]
pub enum Resumption {
    /// A retained ring line after the resume cursor, as a live wire
    /// subscriber received it.
    Retained(RingLine),
    /// An observation from the live subscription.
    Live(Observation),
}

/// Every retained line after the resume cursor, then the live subscription
/// taken atomically with that read: no line is missed or repeated.
pub struct ResumeStream {
    lines: std::vec::IntoIter<RingLine>,
    live: SubscriptionStream,
}

impl ResumeStream {
    /// The live half, once the retained lines are no longer wanted.
    pub fn into_live(self) -> SubscriptionStream {
        self.live
    }
}

impl Stream for ResumeStream {
    type Item = Resumption;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Resumption>> {
        if let Some(line) = self.lines.next() {
            return Poll::Ready(Some(Resumption::Retained(line)));
        }
        Pin::new(&mut self.live)
            .poll_next(cx)
            .map(|observation| observation.map(Resumption::Live))
    }
}

/// Runs `server` on its own thread. The returned task stops it from async
/// code; awaiting the task waits for `run` to return on its own.
pub fn spawn_wire(server: WireServer) -> WireTask {
    let stop = server.stop_handle();
    let (sender, done) = oneshot::channel();
    std::thread::Builder::new()
        .name("cardo-wire".into())
        .spawn(move || {
            let _ = sender.send(server.run());
        })
        .expect("spawn wire server");
    WireTask { stop, done }
}

/// A [`WireServer`] running on its own thread.
pub struct WireTask {
    stop: WireStop,
    done: oneshot::Receiver<io::Result<()>>,
}

impl WireTask {
    /// A handle that ends the server from anywhere, sync or async.
    pub fn stop_handle(&self) -> WireStop {
        self.stop.clone()
    }

    /// Stops the server and waits until every connection is closed, its
    /// thread joined and `run` returned. The stop's wake-up connect runs on
    /// the blocking pool.
    pub async fn stop(self) -> io::Result<()> {
        let stop = self.stop.clone();
        blocking(move || stop.stop()).await;
        self.await
    }
}

impl Future for WireTask {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.done)
            .poll(cx)
            .map(|ran| ran.unwrap_or_else(|_| Err(io::Error::other("wire server thread panicked"))))
    }
}

/// A cursored subscription's handle for async code. Stopping joins the
/// driver thread on the blocking pool, and so does dropping it inside a tokio
/// runtime.
pub struct AsyncCursoredHandle {
    handle: Option<CursoredHandle>,
}

impl AsyncCursoredHandle {
    /// Wraps `handle`.
    pub fn new(handle: CursoredHandle) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    /// The synchronous handle, for `skip_through`.
    pub fn blocking(&self) -> &CursoredHandle {
        self.handle.as_ref().expect("a live handle")
    }

    /// The driver's status (docs/cardo-subscriptions-v1.md §7). A copy taken
    /// under a lock the driver holds only to update it.
    pub async fn status(&self) -> SubscriptionStatus {
        self.blocking().status()
    }

    /// Finishes or rolls back the current batch, joins the driver, and
    /// returns its last status.
    pub async fn stop(mut self) -> SubscriptionStatus {
        let handle = self.handle.take().expect("a live handle");
        blocking(move || handle.stop()).await
    }
}

impl From<CursoredHandle> for AsyncCursoredHandle {
    fn from(handle: CursoredHandle) -> Self {
        Self::new(handle)
    }
}

impl Drop for AsyncCursoredHandle {
    fn drop(&mut self) {
        let Some(handle) = self.handle.take() else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(move || drop(handle))),
            Err(_) => drop(handle),
        }
    }
}

/// Joins `owner` without parking a worker; see [`RuntimeOwner::join`].
pub async fn join(owner: RuntimeOwner) -> Result<ShutdownReport, OwnerFailure> {
    blocking(move || owner.join()).await
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    spawn_blocking(work)
        .await
        .unwrap_or_else(|failure| rethrow(failure))
}

/// A panic on the blocking pool is the core's panic: carry it to the caller.
/// The only other failure is a runtime shutting down under the call.
fn rethrow(failure: JoinError) -> ! {
    if failure.is_panic() {
        std::panic::resume_unwind(failure.into_panic())
    }
    panic!("tokio runtime shut down during a cardo runtime call: {failure}")
}
