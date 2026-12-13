//! Line framing, held replies, and request logging.

use super::commands::command_answer;
use super::*;

/// One per-connection completer owns the pending reply channels. Its stop
/// message drops every waiter and cancels through the command's original owner.
pub(crate) struct HeldCall {
    pub(crate) id: Value,
    pub(crate) client: KernelClient,
    pub(crate) command_id: CommandId,
    pub(crate) reply: crossbeam_channel::Receiver<CorrelatedReply>,
    pub(crate) request_log: RequestLog,
    pub(crate) started: std::time::Instant,
    pub(crate) operation: String,
    /// Puts the owner's answer into the connection's protocol.
    pub(crate) finish: Finish,
}

/// Maps an owner's answer to the line the connection's protocol writes.
pub(crate) type Finish = Box<dyn FnOnce(Value) -> Value + Send>;

pub(crate) struct HeldCalls {
    sender: crossbeam_channel::Sender<Option<HeldCall>>,
    outstanding: Arc<std::sync::atomic::AtomicUsize>,
    completed: crossbeam_channel::Receiver<()>,
    stopped: Arc<AtomicBool>,
}

impl HeldCalls {
    pub(crate) fn new(writer: Arc<Mutex<Socket>>) -> Self {
        let (sender, incoming) = crossbeam_channel::unbounded::<Option<HeldCall>>();
        let (done, completed) = crossbeam_channel::bounded(1);
        let outstanding = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = outstanding.clone();
        let stopped = Arc::new(AtomicBool::new(false));
        let stopping = stopped.clone();
        std::thread::spawn(move || {
            let mut calls: Vec<HeldCall> = Vec::new();
            let mut failed_write = false;
            loop {
                let mut select = crossbeam_channel::Select::new();
                select.recv(&incoming);
                for call in &calls {
                    select.recv(&call.reply);
                }
                let ready = select.select();
                let index = ready.index();
                if index == 0 {
                    match ready.recv(&incoming) {
                        Ok(Some(call)) => calls.push(call),
                        _ => break,
                    }
                } else {
                    let reply = ready.recv(&calls[index - 1].reply);
                    let mut call = calls.swap_remove(index - 1);
                    let mut socket = lock(&writer);
                    if stopping.load(Ordering::Acquire) {
                        drop(socket);
                        let _ = call.client.cancel(call.command_id);
                        call.request_log
                            .reply(&error(call.id, "cancelled", "connection ended"));
                        count.fetch_sub(1, Ordering::AcqRel);
                        let _ = done.try_send(());
                        continue;
                    }
                    let answer = command_answer(call.id, reply);
                    if answer.is_null() {
                        count.fetch_sub(1, Ordering::AcqRel);
                        let _ = done.try_send(());
                        let _ = socket.shutdown(Shutdown::Both);
                        failed_write = true;
                        break;
                    }
                    let answer = (call.finish)(answer);
                    call.request_log.reply(&answer);
                    let sent = write_line(&mut socket, &answer);
                    drop(socket);
                    perf::record(&format!("op.{}", call.operation), call.started.elapsed());
                    count.fetch_sub(1, Ordering::AcqRel);
                    let _ = done.try_send(());
                    if sent.is_err() {
                        let _ = call.client.cancel(call.command_id);
                        let _ = lock(&writer).shutdown(Shutdown::Both);
                        failed_write = true;
                        break;
                    }
                }
            }
            for mut call in calls {
                let _ = call.client.cancel(call.command_id);
                call.request_log
                    .reply(&error(call.id, "cancelled", "connection ended"));
            }
            // Shutdown wakes the reader. Until its stop message arrives, a
            // submission racing the failed write is still ours to cancel.
            if failed_write {
                while let Ok(Some(mut call)) = incoming.recv() {
                    let _ = call.client.cancel(call.command_id);
                    call.request_log
                        .reply(&error(call.id, "cancelled", "connection ended"));
                }
            }
        });
        Self {
            sender,
            outstanding,
            completed,
            stopped,
        }
    }
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }
    fn len(&self) -> usize {
        self.outstanding.load(Ordering::Acquire)
    }
    pub(crate) fn capacity(&self) {
        while self.len() >= 16 {
            if self.completed.recv().is_err() {
                break;
            }
        }
    }
    pub(crate) fn submit(&self, call: HeldCall) {
        self.outstanding.fetch_add(1, Ordering::AcqRel);
        if let Err(failed) = self.sender.send(Some(call)) {
            self.outstanding.fetch_sub(1, Ordering::AcqRel);
            if let Some(call) = failed.0 {
                let _ = call.client.cancel(call.command_id);
            }
        }
    }
}
impl Drop for HeldCalls {
    fn drop(&mut self) {
        self.stop();
        let _ = self.sender.send(None);
    }
}

/// The next line's bytes, or `None` at EOF or on a failed read. The bytes
/// are not decoded here, so a line that is not UTF-8 can still be answered.
pub(crate) fn read_line(reader: &mut BufReader<impl Read>) -> Option<Vec<u8>> {
    let mut line = Vec::new();
    match reader.read_until(b'\n', &mut line) {
        Ok(0) | Err(_) => None,
        Ok(_) => Some(line),
    }
}

pub(crate) fn write_line(writer: &mut Socket, value: &Value) -> std::io::Result<()> {
    // Only refusal frames can contain private schema evidence. Never rewrite
    // application result values or clone successful graph readbacks.
    let failure = value.get("error").or_else(|| {
        value
            .get("event")?
            .get("detail")?
            .get("Command")?
            .as_object()?
            .values()
            .next()?
            .get("failure")
    });
    if failure.is_some_and(|f| {
        f["details"]
            .get(crate::core_adapter::OUTPUT_VIOLATIONS)
            .is_some()
    }) {
        let mut legacy = value.clone();
        let failure = if legacy.get("error").is_some() {
            &mut legacy["error"]
        } else {
            legacy["event"]["detail"]["Command"]
                .as_object_mut()
                .unwrap()
                .values_mut()
                .next()
                .unwrap()
                .get_mut("failure")
                .unwrap()
        };
        failure["details"]
            .as_object_mut()
            .unwrap()
            .remove(crate::core_adapter::OUTPUT_VIOLATIONS);
        return writer.write_all(format!("{legacy}\n").as_bytes());
    }
    writer.write_all(format!("{value}\n").as_bytes())
}

/// The next line, polled so that `ended` can end the wait: `Err` once it
/// holds, `Ok(None)` at EOF or on a failed read.
pub(crate) fn polled_line(
    reader: &mut BufReader<impl super::Polled>,
    ended: &dyn Fn() -> bool,
) -> Result<Option<Vec<u8>>, ()> {
    let mut line = Vec::new();
    loop {
        if ended() {
            return Err(());
        }
        if reader.buffer().is_empty() && reader.get_ref().shut() {
            return Ok(None);
        }
        if reader.buffer().is_empty() {
            #[cfg(unix)]
            let mut fd = libc::pollfd {
                fd: reader.get_ref().as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: one live socket descriptor; poll never changes it.
            #[cfg(unix)]
            let ready = unsafe { libc::poll(&mut fd, 1, 50) };
            #[cfg(windows)]
            let ready = {
                use windows_sys::Win32::Networking::WinSock::*;
                let mut fd = WSAPOLLFD {
                    fd: reader.get_ref().as_raw_socket() as usize,
                    events: POLLIN,
                    revents: 0,
                };
                // SAFETY: one initialized descriptor borrowing the live stream.
                let result = unsafe { WSAPoll(&mut fd, 1, 50) };
                if result < 0 && unsafe { WSAGetLastError() } == WSAEINTR {
                    continue;
                }
                result
            };
            if ready == 0 {
                continue;
            }
            if ready < 0 {
                #[cfg(unix)]
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Ok(None);
            }
        }
        let available = match reader.fill_buf() {
            Ok([]) => return Ok(None),
            Ok(bytes) => bytes,
            Err(_) => return Ok(None),
        };
        let end = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|n| n + 1);
        let count = end.unwrap_or(available.len());
        line.extend_from_slice(&available[..count]);
        reader.consume(count);
        if end.is_some() {
            return Ok(Some(line));
        }
    }
}

/// Successful polls whose request lines may be sampled (L3). Failures always log.
const SAMPLED_REQUEST_OPS: &[&str] = &["perf.snapshot", "subscriptions.status"];
struct PollSample {
    at: std::time::Instant,
    suppressed: u64,
}
static REQUEST_SAMPLES: std::sync::LazyLock<Mutex<BTreeMap<(String, String, String), PollSample>>> =
    std::sync::LazyLock::new(Mutex::default);

/// Scope-bound completion ensures early returns and routing refusals log too.
pub(crate) struct RequestLog {
    started: std::time::Instant,
    op: String,
    client: String,
    caller: String,
    /// Set only by credential resolution, never from a label.
    module: Option<String>,
    outcome: String,
    stream: bool,
}
impl RequestLog {
    pub(crate) fn new(line: &str) -> Self {
        let started = std::time::Instant::now();
        let value = serde_json::from_str::<Value>(line).unwrap_or(Value::Null);
        let caller = match value.get("caller") {
            None => "unknown",
            Some(Value::String(name)) if cardo_execution::worker::valid_caller(name) => name,
            Some(_) => "invalid",
        };
        Self {
            started,
            op: value["op"].as_str().unwrap_or("unknown").into(),
            client: value["client"].as_str().unwrap_or("unknown").into(),
            caller: caller.into(),
            module: None,
            outcome: "internal_error".into(),
            stream: false,
        }
    }
    /// A resolved credential: the line names the module, as `module:<name>`
    /// in `caller` and in a `module` field no client label can set.
    pub(crate) fn module(&mut self, name: &str) {
        self.caller = format!("module:{name}");
        self.module = Some(name.into());
    }

    pub(crate) fn reply(&mut self, reply: &Value) {
        self.outcome = if reply["ok"] == true {
            "ok"
        } else {
            reply["error"]["code"].as_str().unwrap_or("internal_error")
        }
        .into();
    }
    pub(crate) fn open(&mut self, reply: &Value) {
        self.reply(reply);
        self.stream = true;
        self.emit("rpc.stream.open", None);
    }
    fn emit(&self, event: &str, suppressed: Option<u64>) {
        let level = match self.outcome.as_str() {
            "ok" => "info",
            "internal_error" | "internal_failure" | "owner_panicked" | "owner_unavailable"
            | "worker_failed" | "delivery_failed" | "store_error" => "error",
            _ => "warn",
        };
        let mut data = json!({"listener": "operation", "op": self.op,
            "outcome": self.outcome, "durationMs": self.started.elapsed().as_secs_f64() * 1000.0,
            "client": self.client, "caller": self.caller});
        if let Some(count) = suppressed {
            data["suppressed"] = json!(count);
        }
        if let Some(module) = &self.module {
            data["module"] = json!(module);
        }
        perf::emit_log(json!({
            "ts": crate::clock::format_rfc3339(crate::clock::millis(std::time::SystemTime::now())),
            "level": level, "component": "rpc", "event": event, "data": data
        }));
    }
}
impl Drop for RequestLog {
    fn drop(&mut self) {
        if self.stream {
            self.emit("rpc.stream.close", None);
            return;
        }
        let suppressed = if self.outcome == "ok" && SAMPLED_REQUEST_OPS.contains(&self.op.as_str())
        {
            let mut samples = lock(&REQUEST_SAMPLES);
            let key = (self.client.clone(), self.caller.clone(), self.op.clone());
            let now = std::time::Instant::now();
            if let Some(sample) = samples.get_mut(&key) {
                if now.duration_since(sample.at) < Duration::from_secs(60) {
                    sample.suppressed = sample.suppressed.saturating_add(1);
                    return;
                }
                sample.at = now;
                Some(std::mem::take(&mut sample.suppressed))
            } else {
                // Bound attribution cardinality. At capacity, mute new success
                // keys (also allowed by L3), never failures or other operations.
                if samples.len() >= 4096 {
                    samples.retain(|_, sample| {
                        now.duration_since(sample.at) < Duration::from_secs(60)
                    });
                    if samples.len() >= 4096 {
                        return;
                    }
                }
                samples.insert(
                    key,
                    PollSample {
                        at: now,
                        suppressed: 0,
                    },
                );
                Some(0)
            }
        } else {
            None
        };
        self.emit("rpc.request", suppressed);
    }
}
