//! An example of evaluating jobs through `cardo-execution` in this process:
//! counting, projecting or validating records, and replacing private ids in a
//! result before it is published.

use super::provider::count_by_family;
use super::*;

/// The JSON keys an `IdentityMap` reads and writes when it replaces private ids
/// in this crate's records.
pub const NONVISUAL_VOCABULARY: ProjectionVocabulary = ProjectionVocabulary {
    direct_keys: &["record_id"],
    reader_key: "read_by",
    reader_ref_key: "read_by_ref",
    producer_key: "producer_record_id",
    producer_ref_key: "producer_ref",
    transport_key: "transport_id",
    member_key: "member_ref",
    identity_kind_key: "identity_kind",
    identity_kind_label: "nonvisual_member",
    identities_key: "nonvisual_member_identities",
    object_key: "record_id",
    reference_kind: "reference",
    reference_target_key: "target_record_id",
    result_kind: "result",
};

/// One `IdentityMap` entry: `private_id` is published as `transport_id`, beside
/// a reference to the record `record_id`.
pub fn identity_entry(
    private_id: &str,
    transport_id: String,
    record_id: &str,
) -> (String, PublicIdentity) {
    (
        private_id.to_string(),
        PublicIdentity {
            evaluation_id: private_id.to_string(),
            transport_id,
            member: json!({"record_id": record_id}),
        },
    )
}

/// What a job carries beside its request: the operation to run and the ports
/// its response must have. If a port is missing the whole job fails.
#[derive(Debug, Clone)]
pub struct NonvisualSubmission {
    /// A record family, sent to the backend. [`NonvisualBackend`] ignores it.
    pub family: String,
    /// `nonvisual.summarize`, `nonvisual.project` or `nonvisual.validate`.
    pub operation: String,
    /// The fields the response must have, such as `summary`.
    pub expected_ports: Vec<String>,
}

/// A backend that answers jobs with Rust functions in this process, instead of
/// a worker process.
///
/// It answers `nonvisual.evaluate` and `nonvisual.describe`. It has no process,
/// so a running call cannot be killed.
pub struct NonvisualBackend {
    generation: Arc<AtomicU64>,
    local_generation: u64,
    calls: u64,
    last_transfer: TransferBytes,
}

impl NonvisualBackend {
    /// A backend that keeps its provider generation in `generation`, which the
    /// caller may share and read.
    pub fn new(generation: Arc<AtomicU64>) -> Self {
        let local_generation = generation.load(Ordering::SeqCst);
        NonvisualBackend {
            generation,
            local_generation,
            calls: 0,
            last_transfer: TransferBytes::default(),
        }
    }

    /// The current provider generation. `replace` raises it by one.
    pub fn provider_generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    fn evaluate(&mut self, args: &Value) -> Result<Value, ExecutionError> {
        let operation = args
            .get("operation")
            .and_then(Value::as_str)
            .unwrap_or("nonvisual.summarize");
        let inputs = args
            .get("inputs")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        match operation {
            "nonvisual.summarize" => Ok(summarize(&inputs)),
            "nonvisual.project" => {
                let ports = args
                    .get("ports")
                    .and_then(Value::as_array)
                    .map(|ports| ports.iter().filter_map(Value::as_str).collect::<Vec<_>>())
                    .unwrap_or_default();
                project(&inputs, &ports)
            }
            "nonvisual.validate" => Ok(validate_inputs(&inputs)),
            _ => Err(ExecutionError::with_details(
                "nonvisual.provider_failed",
                format!("unknown nonvisual operation {operation:?}"),
                json!({"operation": operation}),
            )),
        }
    }
}

/// Counts the inputs by family.
fn summarize(inputs: &[Value]) -> Value {
    let by_family = count_by_family(
        inputs
            .iter()
            .filter_map(|input| input.get("family")?.as_str()),
    );
    let total: u64 = by_family.values().sum();
    json!({"summary": {"total": total, "by_family": by_family}})
}

/// Keeps only the listed ports of every input. An unknown port fails the call
/// and is never dropped silently.
fn project(inputs: &[Value], ports: &[&str]) -> Result<Value, ExecutionError> {
    const KNOWN: &[&str] = &["record_id", "family", "value"];
    for port in ports {
        if !KNOWN.contains(port) {
            return Err(ExecutionError::with_details(
                "nonvisual.provider_failed",
                format!("unknown projection port {port:?}"),
                json!({"port": port, "known": KNOWN}),
            ));
        }
    }
    let projected: Vec<Value> = inputs
        .iter()
        .map(|input| {
            let mut kept = Map::new();
            for port in ports {
                if let Some(value) = input.get(*port) {
                    kept.insert((*port).into(), value.clone());
                }
            }
            Value::Object(kept)
        })
        .collect();
    Ok(json!({"projection": projected}))
}

/// Checks every input against the declared `nonvisual.put` schema.
fn validate_inputs(inputs: &[Value]) -> Value {
    let put = &edit_kind_schemas()["nonvisual.put"];
    let mut violations = Vec::new();
    for (index, input) in inputs.iter().enumerate() {
        if put.check(input, "record").is_err() {
            violations.push(json!({"index": index, "reason": "record_refused"}));
        }
    }
    json!({"validation": {"valid": violations.is_empty(), "violations": violations}})
}

impl WorkerBackend for NonvisualBackend {
    fn label(&self) -> &'static str {
        "nonvisual"
    }

    fn call(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError> {
        self.calls += 1;
        let request_bytes = args.to_string().len();
        let answer = match op {
            "nonvisual.evaluate" => self.evaluate(&args),
            "nonvisual.describe" => Ok(json!({
                "label": "nonvisual",
                "provider_generation": self.provider_generation(),
                "families": RECORD_FAMILIES,
                "calls": self.calls,
            })),
            _ => Err(ExecutionError::with_details(
                "nonvisual.provider_failed",
                format!("the nonvisual backend serves no operation {op:?}"),
                json!({"op": op}),
            )),
        };
        let response_bytes = answer
            .as_ref()
            .map(|value| value.to_string().len())
            .unwrap_or(0);
        self.last_transfer = TransferBytes {
            request_bytes,
            response_bytes,
        };
        answer
    }

    fn abort_pid(&self) -> Option<u32> {
        // There is no process to kill. A cancelled job's late answer is
        // recorded as discarded instead.
        None
    }

    fn replace(&mut self, _dirs: &[PathBuf]) -> Result<ReplacementReport, ExecutionError> {
        // The functions are compiled in, so nothing reloads. Only the
        // generation moves, so jobs bound to the earlier one are not current.
        let before = self.provider_generation();
        let next = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        self.local_generation = next;
        Ok(ReplacementReport {
            registrations_dropped: 0,
            interpreter_process_restarted: false,
            state_before: json!({"provider_generation": before}),
            state_after: json!({"provider_generation": next}),
            elapsed_ns: 0,
        })
    }

    fn cold_activation(&self) -> ColdActivation {
        ColdActivation::default()
    }

    fn last_transfer(&self) -> TransferBytes {
        self.last_transfer
    }

    fn shutdown(&mut self) {}
}

/// Runs one job: sends the request to the backend as `nonvisual.evaluate`, and
/// answers `{inputs, response}` once the response has every expected port.
#[derive(Debug, Clone, Copy, Default)]
pub struct NonvisualExecution;

impl ExecutionDomain for NonvisualExecution {
    type Submission = NonvisualSubmission;

    fn execute(
        &self,
        backend: &mut dyn WorkerBackend,
        request: &Value,
        submission: &Self::Submission,
    ) -> Result<Value, ExecutionError> {
        let mut args = Map::new();
        args.insert("operation".into(), json!(submission.operation));
        args.insert("family".into(), json!(submission.family));
        if let Some(inputs) = request.get("inputs") {
            args.insert("inputs".into(), inputs.clone());
        }
        if let Some(ports) = request.get("ports") {
            args.insert("ports".into(), ports.clone());
        }
        let response = backend.call("nonvisual.evaluate", Value::Object(args))?;
        // Every expected port, or the whole job fails: a partial result is
        // never published.
        let mut missing = Vec::new();
        for port in &submission.expected_ports {
            if response.get(port).is_none() {
                missing.push(port.clone());
            }
        }
        if !missing.is_empty() {
            return Err(ExecutionError::with_details(
                "nonvisual.admission_failed",
                "the provider response missed submit-time ports",
                json!({"missing": missing, "expected": submission.expected_ports}),
            ));
        }
        let inputs = request
            .get("inputs")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(json!({"inputs": inputs, "response": response}))
    }
}

/// How long this crate's tests wait for a job before they fail. It does not
/// bound the job itself.
pub const DIRECT_CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// The `record_id` of each item in a response's `projection` list, in order.
/// Empty when there is no such list.
pub fn projected_ids(response: &Value) -> Vec<String> {
    response
        .get("projection")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("record_id"))
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}
