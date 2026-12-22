//! What a module author writes and reads, declared once: the fields each
//! file takes, the states a module row shows and the `module.*` log events.
//! The loader checks files against these tables and the host logs and
//! reports through them; `cardo help modules` is generated from them, so
//! the help cannot list a field the loader does not take, or miss one.

/// One field of a module file.
pub struct Field {
    /// The field's name, as the file writes it.
    pub name: &'static str,
    /// Whether the file must have it.
    pub required: bool,
    /// What it means, as the help prints it.
    pub about: &'static str,
}

const fn field(name: &'static str, about: &'static str) -> Field {
    Field {
        name,
        required: false,
        about,
    }
}

const fn required(name: &'static str, about: &'static str) -> Field {
    Field {
        name,
        required: true,
        about,
    }
}

/// `module.json`, a closed object.
pub const MODULE_FIELDS: &[Field] = &[
    required(
        "name",
        "the module's name: lowercase letters, digits, '-' and '_', starting with a letter. In a modules directory it is the directory's name. Every declaration of the module starts with it: greeter.hello, greeter.item.",
    ),
    field(
        "version",
        "a string such as \"0.1.0\" (default \"0.0.0\"); the card and status show it.",
    ),
    field(
        "protocol",
        "3, the protocol this cardo serves; any other value is refused.",
    ),
    field(
        "graphs",
        "the graphs the module opens: [{\"graph\": \"<name>\"}]. An unfenced operation needs none.",
    ),
    field(
        "feeds",
        "projections of another kernel's ledger or query into one of its graphs, through an ingest operation.",
    ),
    field(
        "python",
        "{\"minimum\": \"3.11\"}: the lowest Python its handlers and programs run on.",
    ),
    field("limits", "bounds for the module's calls."),
    field(
        "metadata",
        "an opaque JSON object, published with its declarations (cardo <kernel> op registry.discover).",
    ),
    field(
        "implements",
        "binds operations its interface files define: {\"<module>.<operation>\": {\"command\": {...}}} runs a command for each call; {\"<module>.<operation>\": {\"program\": {}}} sends it to the module's programs.",
    ),
    field(
        "entry",
        "a dotted Python import path, such as package.main: one program the kernel starts from the module's directory and restarts when a Python file in the module changes.",
    ),
];

/// One entry of `module.json`'s `graphs`.
pub const GRAPH_FIELDS: &[Field] = &[
    required(
        "graph",
        "the graph's name: letters, digits, '-', '_' and '.'.",
    ),
    field(
        "durability",
        "per_commit (the default: each commit is saved before it is acknowledged) or explicit_save (saved on graph.save).",
    ),
    field(
        "history",
        "the undo history the graph keeps, for example {\"bounded\": 200}.",
    ),
];

/// `module.json`'s `limits`.
pub const LIMIT_FIELDS: &[Field] = &[
    field(
        "batch_seconds",
        "the deadline of one graph.batch, in whole seconds (default 30), when the module is served alone.",
    ),
    field(
        "long_calls",
        "how many long calls and command calls the module runs at once (default 8).",
    ),
];

/// One entry of `module.json`'s `feeds`.
pub const FEED_FIELDS: &[Field] = &[
    required("name", "the feed's name."),
    required("into", "the graph the feed writes."),
    required(
        "operation",
        "the module's ingest operation, which maps source rows to edits.",
    ),
    required(
        "source",
        "what the feed reads: {app, owner?, ledger} or {app, owner?, query: {type, where?, graph?}}.",
    ),
    field(
        "writes",
        "the destination types (default: the module's keyed types).",
    ),
    field(
        "interval_ms",
        "how often the feed runs when nothing at its source wakes it, in milliseconds (minimum and default 1000).",
    ),
];

/// `implements.<operation>.command`: how one call runs a command.
pub const COMMAND_FIELDS: &[Field] = &[
    required(
        "argv",
        "the command, one string per argument. argv[0] is an absolute path (nothing is looked up on PATH) or begins with a kernel variable such as {module}. An element that is exactly {field} is that input field's value, which must be a required string, integer, number or enum. {{ and }} are literal braces. Any other {name} is a kernel variable: {module} is the module's directory, and the kernel supplies the rest (cardo serve --var NAME=VALUE).",
    ),
    field(
        "flags",
        "{\"<boolean field>\": \"--flag\"}: the flag is appended when the field is true.",
    ),
    field(
        "options",
        "{\"<field>\": \"--option\"}: the option and the field's value are appended when the field is present.",
    ),
    field(
        "stdin",
        "\"none\" (the default) or \"args\": the call's arguments as one JSON object on stdin.",
    ),
    field(
        "ok_exit",
        "the exit codes that answer (default [0]). Stdout must be one JSON object, and it is the result, checked against the definition's output.",
    ),
    field(
        "refuse_exit",
        "the exit codes that refuse (default []). Stdout must be {\"error\": {\"code\", \"message\", \"details\"?, \"effect\"?}}, with a code the definition lists in errors. Any other exit answers command_failed with the stderr tail.",
    ),
    required(
        "timeout_s",
        "the call's deadline in seconds, from spawn to exit: it includes the command's own start, so set it for a cold start (a CLI's first run after a restart), not a warm call. Past it the command's process group is killed and the call answers call_timeout.",
    ),
    field(
        "cwd",
        "the working directory (default {module}, the module's directory).",
    ),
    field(
        "env",
        "{\"NAME\": \"value\"}: environment variables for the command; a value may name kernel variables.",
    ),
];

/// `implements.<operation>.program`: an operation a module's programs serve.
pub const PROGRAM_FIELDS: &[Field] = &[field(
    "deadline_ms",
    "the call's deadline in milliseconds, 1 to 30000, time in the queue included.",
)];

/// One operation definition in `interfaces/<module>.json`, keyed by its
/// short name under `operations`.
pub const DEFINITION_FIELDS: &[Field] = &[
    required(
        "input",
        "the arguments' schema, an object: {\"kind\": \"object\", \"fields\": {\"name\": {\"kind\": \"string\"}}, \"required\": [\"name\"]} (cardo help types).",
    ),
    required("output", "the result's schema (cardo help types)."),
    field(
        "fences",
        "\"none\" for an unfenced operation, which a command binding must be; \"graph\" (the default) takes a graph and its fence.",
    ),
    field("effect", "\"read\" or \"write\" (the default)."),
    field(
        "description",
        "what the operation does, in one line; the card and describe show it.",
    ),
    field(
        "examples",
        "[{\"args\": {...}, \"note\"?}]: example arguments, shown by describe.",
    ),
    field(
        "errors",
        "[{\"code\": \"<code>\", \"description\": \"...\"}]: the refusal codes it may answer. A command's refuse_exit may answer only these.",
    ),
    field(
        "idempotency",
        "{\"field\": \"<string input field>\", \"horizon_s\"?}: the argument that keys a call; a repeat with the same key answers the first result.",
    ),
    field(
        "long",
        "true for an independent call with its own deadline, listed by cardo <kernel> calls.",
    ),
    field(
        "timeout",
        "a long operation's deadline in seconds; a command binding's is its timeout_s.",
    ),
    field(
        "holds",
        "true when the kernel may answer it after later requests.",
    ),
    field(
        "kind",
        "\"command\" (the default), or \"ingest\" for the operation a feed runs.",
    ),
    field("writes", "an ingest operation's destination node types."),
    field(
        "source",
        "an ingest operation's long-running process that watches its source and wakes the feed.",
    ),
    field(
        "reports_catch_up",
        "true for an ingest operation whose every result carries caught_up.",
    ),
    field("replaces", "the retired names this operation succeeds."),
];

/// The lists of `kernel.status` (`cardo <kernel> status`) that name modules.
pub const STATUS_LISTS: &[Field] = &[
    field("modules", "every module that serves, one row each."),
    field(
        "modules_failed",
        "every refused module that serves nothing, with code, message and violations.",
    ),
    field(
        "ignored",
        "directories in the modules directory that have no module.json, so are not modules.",
    ),
    field(
        "dirs, dirs_failed",
        "the same rows under their earlier names; there a module whose edit was refused is under dirs_failed.",
    ),
];

/// One row of `modules`.
pub const STATUS_ROW_FIELDS: &[Field] = &[
    field("name", "the module's name."),
    field("path", "its directory."),
    field("version", "the declared module version, or null."),
    field(
        "origin",
        "how it was loaded: build (the kernel's own), load (cardo <kernel> load, remembered) or modules_dir.",
    ),
    field("state", "one of the states below."),
    field("operations", "every operation it provides."),
    field("types", "the node types it declares."),
    field("graphs", "the graphs it opened."),
    field(
        "processes",
        "its handler process and programs: pid, generation, restarts (how many times it restarted), started_at, last_exit.",
    ),
    field("handler_pid", "its handler process's pid, if it has one."),
    field("programs", "the names of its programs."),
    field(
        "last_error",
        "the last error a program or check reported, until the next good load.",
    ),
    field(
        "last_exit",
        "the last exit of any of its processes, kept across restarts: at, status or signal, and the last line of its stderr.",
    ),
    field("loaded_at", "when it last loaded."),
    field(
        "code",
        "a refused program's refusal code, with message and violations.",
    ),
    field("message", "a refused program's refusal message."),
    field(
        "violations",
        "a refused program's violations, each with a fix.",
    ),
    field(
        "refused_edit",
        "only when its last edit was refused while its previous version still serves: code, message, violations and at. Fix the edit; the kernel loads it when the files change.",
    ),
];

/// The fields' names as a list a message can end with: `a, b and c`.
pub fn names(fields: &[Field]) -> String {
    let names: Vec<&str> = fields.iter().map(|f| f.name).collect();
    match names.split_last() {
        None => String::new(),
        Some((last, [])) => (*last).to_owned(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
    }
}

/// The table's entry for `name`.
pub fn find<'a>(fields: &'a [Field], name: &str) -> Option<&'a Field> {
    fields.iter().find(|f| f.name == name)
}

/// A command template's `{...}` whose inside cannot name a variable, such
/// as JSON text written with single braces: `{"greeting": "hello"}`.
pub fn is_literal_text(name: &str) -> bool {
    !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
}

/// The state a module's status row shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModuleState {
    /// It serves.
    Running,
    /// A handler process or program is starting.
    Starting,
    /// A program exited and waits to restart.
    Backoff,
    /// It failed a check.
    Refused,
    /// The kernel is stopping, or the module was unloaded.
    Stopped,
    /// The kernel is checking and loading it.
    Loading,
    /// The kernel is waiting to load it.
    Waiting,
}

impl ModuleState {
    /// Every state, in the order the help lists them.
    pub const ALL: &[ModuleState] = &[
        ModuleState::Running,
        ModuleState::Starting,
        ModuleState::Backoff,
        ModuleState::Refused,
        ModuleState::Stopped,
        ModuleState::Loading,
        ModuleState::Waiting,
    ];

    /// The state as a status row spells it.
    pub const fn as_str(self) -> &'static str {
        match self {
            ModuleState::Running => "running",
            ModuleState::Starting => "starting",
            ModuleState::Backoff => "backoff",
            ModuleState::Refused => "refused",
            ModuleState::Stopped => "stopped",
            ModuleState::Loading => "loading",
            ModuleState::Waiting => "waiting",
        }
    }

    /// What the state means, and what to do about it.
    pub const fn about(self) -> &'static str {
        match self {
            ModuleState::Running => {
                "it serves. Its handler process or programs are up, or it has none to run (command bindings only)."
            }
            ModuleState::Starting => {
                "a handler process or program is starting; it serves once it is up. If it stays here, read last_error and cardo <kernel> log."
            }
            ModuleState::Backoff => {
                "a program exited and waits to restart, longer each time. last_exit holds its exit and the last line of its stderr. Fix the program; an edit restarts it."
            }
            ModuleState::Refused => {
                "it failed a check and serves nothing. It is listed under modules_failed with code, message and violations, each with a fix. Fix the files; the kernel checks again when they change."
            }
            ModuleState::Stopped => "the kernel is stopping, or the module was unloaded.",
            ModuleState::Loading => {
                "the kernel is checking and loading it (dirs only); a module that loads moves to modules."
            }
            ModuleState::Waiting => {
                "the kernel is waiting to load it (dirs only); the message says what for."
            }
        }
    }
}

/// A `module.*` line in the kernel's log (`cardo <kernel> log`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModuleEvent {
    /// A module loaded or reloaded.
    Loaded,
    /// A module or one of its edits was refused.
    Refused,
    /// A directory in the modules directory is not a module.
    Ignored,
    /// A process exited without the kernel asking it to.
    Exited,
    /// The kernel stopped a program.
    Stopped,
    /// A program is restarting.
    Restarted,
    /// The kernel killed a process.
    Killed,
}

impl ModuleEvent {
    /// Every event, in the order the help lists them.
    pub const ALL: &[ModuleEvent] = &[
        ModuleEvent::Loaded,
        ModuleEvent::Refused,
        ModuleEvent::Ignored,
        ModuleEvent::Exited,
        ModuleEvent::Stopped,
        ModuleEvent::Restarted,
        ModuleEvent::Killed,
    ];

    /// The event's name in the log.
    pub const fn as_str(self) -> &'static str {
        match self {
            ModuleEvent::Loaded => "module.loaded",
            ModuleEvent::Refused => "module.refused",
            ModuleEvent::Ignored => "module.ignored",
            ModuleEvent::Exited => "module.exited",
            ModuleEvent::Stopped => "module.stopped",
            ModuleEvent::Restarted => "module.restarted",
            ModuleEvent::Killed => "module.killed",
        }
    }

    /// When the kernel writes it, and what its data holds.
    pub const fn about(self) -> &'static str {
        match self {
            ModuleEvent::Loaded => "a module loaded or reloaded: name, origin, generation.",
            ModuleEvent::Refused => {
                "a module or one of its edits was refused: name, code, message, fix."
            }
            ModuleEvent::Ignored => {
                "a directory in the modules directory has no module.json, so it is not a module: name, path."
            }
            ModuleEvent::Exited => {
                "a handler process or program exited without the kernel asking it to: name, pid, status or signal, stderr_tail."
            }
            ModuleEvent::Stopped => {
                "the kernel stopped a program, at a kernel stop or an unload, ending it by EOF or, after the grace period, by a kill: name, pid, status or signal."
            }
            ModuleEvent::Restarted => {
                "a program is restarting after an exit or an edit: name, reason, backoff_ms."
            }
            ModuleEvent::Killed => {
                "the kernel killed a process past its deadline or for breaking the protocol: name, pid, reason, deadline_ms."
            }
        }
    }
}

/// Fails the build when a field, state or event is declared without
/// saying what it is.
const fn described(fields: &[Field]) -> bool {
    let mut i = 0;
    while i < fields.len() {
        if fields[i].name.is_empty() || fields[i].about.is_empty() {
            return false;
        }
        i += 1;
    }
    true
}
const _: () = {
    assert!(
        described(MODULE_FIELDS),
        "a module.json field has no description"
    );
    assert!(described(GRAPH_FIELDS), "a graph field has no description");
    assert!(described(LIMIT_FIELDS), "a limits field has no description");
    assert!(described(FEED_FIELDS), "a feed field has no description");
    assert!(
        described(COMMAND_FIELDS),
        "a command field has no description"
    );
    assert!(
        described(PROGRAM_FIELDS),
        "a program field has no description"
    );
    assert!(
        described(DEFINITION_FIELDS),
        "a definition field has no description"
    );
    let mut i = 0;
    while i < ModuleState::ALL.len() {
        assert!(
            !ModuleState::ALL[i].about().is_empty(),
            "a state has no description"
        );
        i += 1;
    }
    let mut i = 0;
    while i < ModuleEvent::ALL.len() {
        assert!(
            !ModuleEvent::ALL[i].about().is_empty(),
            "an event has no description"
        );
        i += 1;
    }
};

#[cfg(test)]
mod drift {
    /// An interface definition is checked against `DEFINITION_FIELDS`
    /// before serde reads it as an `OperationDeclaration`: the table must
    /// name every field serde takes but `name`, which is the key.
    #[test]
    fn definition_fields_are_the_declarations_fields() {
        let error = serde_json::from_value::<cardo_core::OperationDeclaration>(
            serde_json::json!({"zzz": 0}),
        )
        .unwrap_err()
        .to_string();
        let expected = error.split("expected one of ").nth(1).unwrap();
        let mut serde: Vec<&str> = expected
            .split(", ")
            .map(|f| f.trim_matches('`'))
            .filter(|f| *f != "name")
            .collect();
        let mut table: Vec<&str> = super::DEFINITION_FIELDS.iter().map(|f| f.name).collect();
        serde.sort();
        table.sort();
        assert_eq!(table, serde, "{error}");
    }
}
