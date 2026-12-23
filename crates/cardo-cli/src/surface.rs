//! The offline command tree and the fixed verbs inside a mount.

use crate::out::{self, Fail};
use crate::{
    batch, deps, dirs, graphs, help, joints, life, mounted_help, new, read, run, stream, write,
};
use cardo_client::{Address, cli::Session};
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::path::Path;

pub type Local = fn(&Path, &[String]) -> Result<(), Fail>;

#[derive(Clone, Copy, Serialize)]
pub struct Flag {
    pub name: &'static str,
    pub takes_value: bool,
    pub aliases: &'static [&'static str],
    pub meaning: &'static str,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    pub values: &'static [&'static str],
}

const fn flag(name: &'static str, takes_value: bool, meaning: &'static str) -> Flag {
    Flag {
        name,
        takes_value,
        aliases: &[],
        meaning,
        values: &[],
    }
}

pub const ROOT: Flag = flag(
    "--root",
    true,
    "directory that holds kernels' records, sockets and state",
);
pub const JSON: Flag = flag(
    "--json",
    false,
    "print JSON (the default when stdout is not a terminal)",
);
pub const TEXT: Flag = flag("--text", false, "print text");
const TIMEOUT: Flag = flag("--timeout", true, "time bound in seconds");
const VAR: Flag = flag(
    "--var",
    true,
    "NAME=VALUE, a variable the module's command bindings may name",
);
pub const HELP: Flag = Flag {
    aliases: &["-h"],
    ..flag("--help", false, "show this help")
};
pub const GLOBALS: &[Flag] = &[ROOT, JSON, TEXT, HELP];

#[derive(Serialize)]
struct Positional {
    name: &'static str,
    kind: &'static str,
    required: bool,
}

const fn pos(name: &'static str, kind: &'static str, required: bool) -> Positional {
    Positional {
        name,
        kind,
        required,
    }
}

pub struct Command {
    pub path: &'static [&'static str],
    summary: &'static str,
    usage: &'static str,
    effect: &'static str,
    pub flags: &'static [Flag],
    positionals: &'static [Positional],
    stdin: &'static str,
    formats: &'static [&'static str],
    exits: &'static [u8],
    example: &'static [&'static str],
    needs: &'static str,
    contract: Option<&'static str>,
    repeat: Option<&'static str>,
    pub handler: Local,
    pub tail: bool,
}

const READ: Command = Command {
    path: &[],
    summary: "",
    usage: "",
    effect: "read",
    flags: GLOBALS,
    positionals: &[],
    stdin: "none",
    formats: &["json", "text"],
    exits: &[0, 2],
    example: &[],
    needs: "live",
    contract: None,
    repeat: None,
    handler: |_, _| Ok(()),
    tail: false,
};

const COMMANDS: &[Command] = &[
    Command {
        path: &["ls"],
        summary: "List running kernels and their addresses",
        usage: "cardo ls [--all]",
        flags: &[
            ROOT,
            JSON,
            TEXT,
            HELP,
            flag("--all", false, "include kernels that are not running"),
        ],
        example: &["ls"],
        needs: "none",
        handler: read::ls,
        ..READ
    },
    Command {
        path: &["map"],
        summary: "Show how running kernels are joined: their feeds and address fields",
        usage: "cardo map",
        exits: &[0, 1, 2, 3, 7, 75],
        example: &["map"],
        handler: joints::map,
        ..READ
    },
    Command {
        path: &["help"],
        summary: "Read the manual: the base card, one topic, or a search over topics and running kernels",
        usage: "cardo help [TOPIC | search WORDS…]",
        positionals: &[
            pos("topic-or-search", "topic", false),
            pos("words", "text", false),
        ],
        exits: &[0, 1, 2],
        example: &["help", "modules"],
        needs: "none",
        handler: help::help,
        ..READ
    },
    Command {
        path: &["run"],
        summary: "Run a Python script against running kernels, with the cardo package",
        usage: "cardo run [SCRIPT|-] [--timeout S] [--max-output BYTES] [-- ARG…]",
        effect: "interactive",
        flags: &[
            ROOT,
            JSON,
            TEXT,
            HELP,
            TIMEOUT,
            flag(
                "--max-output",
                true,
                "stdout bytes to print (default 65536); the rest stays in the run's directory",
            ),
        ],
        positionals: &[pos("script", "file", false), pos("args", "text", false)],
        stdin: "optional",
        exits: &[0, 1, 2, 3, 4],
        example: &["run", "script.py"],
        handler: run::run,
        tail: true,
        ..READ
    },
    Command {
        path: &["new"],
        summary: "Create a new module",
        usage: "cardo new DIR",
        effect: "create",
        positionals: &[pos("dir", "directory", true)],
        exits: &[0, 1, 2],
        example: &["new", "my-module"],
        contract: Some("Writes a module in a new directory and refuses an existing one."),
        repeat: Some("unkeyed"),
        handler: |_, words| new::new(words),
        ..READ
    },
    Command {
        path: &["serve"],
        summary: "Run a kernel over a module, in the foreground",
        usage: "cardo serve DIR [OPTIONS] [--once [--lock-wait SECONDS] -- COMMAND [ARG…]]",
        effect: "interactive",
        flags: &[
            ROOT,
            JSON,
            TEXT,
            HELP,
            VAR,
            flag(
                "--modules-dir",
                true,
                "also load every module in this directory, and follow its changes",
            ),
            flag(
                "--socket",
                true,
                "where the kernel listens (default: under the root)",
            ),
            flag(
                "--logs",
                true,
                "the folder for the kernel's log (default: under the root)",
            ),
            flag(
                "--instance",
                true,
                "name this copy, to run several of one kernel: <kernel>:<instance>",
            ),
            Flag {
                values: &["start", "foreground"],
                ..flag(
                    "--started-by",
                    true,
                    "how the kernel's record says it was started",
                )
            },
            flag("--stop-on-stdin-eof", false, "stop when stdin closes"),
            flag("--once", false, "run the kernel only while COMMAND runs"),
            flag(
                "--lock-wait",
                true,
                "with --once, how long to wait for another holder of the instance (default 60)",
            ),
        ],
        positionals: &[
            pos("dir", "directory", true),
            pos("command", "command", false),
            pos("args", "text", false),
        ],
        stdin: "optional",
        exits: &[0, 1, 2, 75],
        example: &["serve", "my-module"],
        contract: Some(
            "Runs a kernel in the foreground. With --once it exits with the command's status, or 128 plus the signal that ended it.",
        ),
        handler: dirs::serve,
        tail: true,
        ..READ
    },
    Command {
        path: &["check"],
        summary: "Check a module without a kernel, as a load would",
        usage: "cardo check DIR [--app KERNEL] [--var NAME=VALUE]…",
        flags: &[
            ROOT,
            JSON,
            TEXT,
            HELP,
            flag("--app", true, "check it as this kernel's own module"),
            VAR,
        ],
        positionals: &[pos("dir", "directory", true)],
        exits: &[0, 1, 2],
        example: &["check", "my-module"],
        handler: deps::check,
        ..READ
    },
    Command {
        path: &["deps", "install"],
        summary: "Install the Python packages a module's requirements.txt names",
        usage: "cardo deps install DIR",
        effect: "mutate",
        positionals: &[pos("dir", "directory", true)],
        exits: &[0, 1, 2],
        example: &["deps", "install", "my-module"],
        contract: Some("Installs or replaces the module environment under the dependency lock."),
        handler: deps::install,
        ..READ
    },
    Command {
        path: &["graphs", "move"],
        summary: "Move a saved, closed graph between kernels",
        usage: "cardo graphs move FROM[@OWNER]/GRAPH TO[@OWNER]",
        effect: "mutate",
        positionals: &[
            pos("from", "graph-address", true),
            pos("to", "mount-address", true),
        ],
        exits: &[0, 1, 2, 3, 7, 75],
        example: &["graphs", "move", "notes/notes", "archive"],
        contract: Some(
            "Moves a closed saved graph under ordered locks and refuses an existing destination.",
        ),
        handler: graphs::run,
        ..READ
    },
    Command {
        path: &["install-python"],
        summary: "Set the Python that modules run on (just install-cli runs this)",
        usage: "cardo install-python LIB PYTHON",
        effect: "mutate",
        flags: &[JSON, TEXT, HELP],
        positionals: &[pos("lib", "directory", true), pos("python", "file", true)],
        exits: &[0, 1, 2],
        example: &["install-python", "lib/cardo", "/usr/bin/python3"],
        contract: Some("Writes the Python package and publishes the interpreter pin last."),
        handler: |_, words| dirs::install_python(words),
        ..READ
    },
    Command {
        path: &["version"],
        summary: "Print the release tag, commit and protocol as JSON",
        usage: "cardo version [--json]",
        example: &["version", "--json"],
        needs: "none",
        formats: &["json"],
        handler: |_, _| {
            out::line(&version_json());
            Ok(())
        },
        ..READ
    },
    Command {
        path: &["manifest"],
        summary: "Print every command, flag and exit code as JSON",
        usage: "cardo manifest",
        formats: &["json"],
        handler: |_, _| {
            out::line(&manifest());
            Ok(())
        },
        example: &["manifest"],
        needs: "none",
        ..READ
    },
    Command {
        path: &["<mount>", "<verb>"],
        summary: "",
        usage: "cardo <mount>[@<owner>][/<graph>] <verb> [OPTIONS] [ARG…]",
        effect: "mutate",
        positionals: &[
            pos("mount", "mount-address", true),
            pos("verb", "command", true),
            pos("args", "text", false),
        ],
        stdin: "optional",
        exits: &[0, 1, 2, 3, 7, 75],
        example: &["notes", "card"],
        contract: Some(
            "Calls a live kernel. Graph writes require the fence declared by the operation.",
        ),
        ..READ
    },
];

pub struct Group {
    pub name: &'static str,
    summary: &'static str,
}

pub const GROUPS: &[Group] = &[
    Group {
        name: "deps",
        summary: "Install a module's Python packages",
    },
    Group {
        name: "graphs",
        summary: "Move saved graphs",
    },
];

pub fn children(group: &str) -> impl Iterator<Item = &'static Command> {
    COMMANDS
        .iter()
        .filter(move |command| command.path.len() == 2 && command.path[0] == group)
}

pub fn top(name: &str) -> Option<&'static Command> {
    COMMANDS.iter().find(|command| command.path == [name])
}

pub fn top_names() -> impl Iterator<Item = &'static str> {
    COMMANDS
        .iter()
        .filter(|command| !command.dynamic())
        .map(|command| command.path[0])
}

impl Command {
    fn dynamic(&self) -> bool {
        self.path[0] == "<mount>"
    }

    fn summary(&self) -> String {
        if self.dynamic() {
            format!(
                "Operate a running kernel: {}",
                mount_names().collect::<Vec<_>>().join(", ")
            )
        } else {
            self.summary.into()
        }
    }

    fn help_json(&self) -> Value {
        json!({"path": self.path, "summary": self.summary(), "usage": self.usage,
            "flags": self.flags, "positionals": self.positionals})
    }

    pub fn show_help(&self) {
        if out::machine() {
            out::line(&self.help_json());
        } else {
            match self.path {
                ["new"] => println!("{}", new::help()),
                ["serve"] => println!("{}", dirs::serve_help()),
                _ => println!("{}\n  {}", self.usage, self.summary()),
            }
            println!("\nFlags:");
            for flag in self.flags {
                let value = match flag.values {
                    [] if flag.takes_value => " VALUE".to_owned(),
                    [] => String::new(),
                    values => format!(" {}", values.join("|")),
                };
                println!("  {}{value}: {}", flag.name, flag.meaning);
            }
        }
    }

    pub fn validate(&self, words: &[String]) -> Result<(), Fail> {
        if self.path == ["help"] && words.first().is_some_and(|word| word == "search") {
            // Search takes literal words, including option names.
            return Ok(());
        }
        let mut positionals = Vec::new();
        let mut iter = words.iter();
        while let Some(word) = iter.next() {
            if self.tail && word == "--" {
                break;
            }
            if word.starts_with("--") && word != "--" {
                let (name, inline) = word
                    .split_once('=')
                    .map_or((word.as_str(), None), |(n, v)| (n, Some(v)));
                let flag =
                    self.flags.iter().find(|f| f.name == name).ok_or_else(|| {
                        Fail::unknown_flag(name, self.flags.iter().map(|f| f.name))
                    })?;
                if flag.takes_value {
                    let value = inline
                        .or_else(|| iter.next().map(String::as_str))
                        .ok_or_else(|| {
                            Fail::usage("missing_argument", name, format!("{name} takes a value"))
                        })?;
                    if !flag.values.is_empty() && !flag.values.contains(&value) {
                        return Err(Fail::usage(
                            "bad_value",
                            value,
                            format!("{name} takes {}", flag.values.join(" or ")),
                        ));
                    }
                } else if let Some(value) = inline {
                    return Err(Fail::usage(
                        "bad_value",
                        value,
                        format!("{name} takes no value"),
                    ));
                }
            } else {
                positionals.push(word);
            }
        }
        if let Some(pos) = self
            .positionals
            .iter()
            .filter(|pos| pos.required)
            .nth(positionals.len())
        {
            return Err(Fail::usage("missing_argument", pos.name, self.usage));
        }
        let max = match self.path {
            ["run" | "serve"] => 1,
            ["help"] => 1,
            _ => self.positionals.len(),
        };
        if let Some(word) = positionals.get(max) {
            return Err(Fail::usage(
                "too_many_arguments",
                *word,
                format!("unexpected argument {word:?}\n{}", self.usage),
            ));
        }
        Ok(())
    }

    fn manifest(&self) -> Value {
        let mut command = self.help_json();
        // Examples include the literal command spelling parsed by this tree.
        command["examples"] =
            json!([{"argv": self.example, "needs": self.needs, "expect_exit": 0}]);
        command["effect"] = json!(self.effect);
        command["stdin"] = json!(self.stdin);
        command["formats"] = json!(self.formats);
        command["exits"] = json!(self.exits);
        command["daemon"] = json!(self.dynamic());
        if self.dynamic() {
            command["dynamic"] = json!(true);
        }
        if let Some(contract) = self.contract {
            command["contract"] = json!(contract);
        }
        if let Some(repeat) = self.repeat {
            command["repeat"] = json!(repeat);
        }
        command
    }
}

impl Group {
    pub fn help(&self) -> String {
        if out::machine() {
            return json!({"path": [self.name], "summary": self.summary,
                "commands": children(self.name).map(Command::help_json).collect::<Vec<_>>()})
            .to_string();
        }
        children(self.name)
            .map(|c| format!("{}   {}", c.usage, c.summary))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

pub fn root_usage() -> String {
    let mut usage = vec![
        "cardo --version   Print the release tag, protocol and commit".into(),
        "cardo --python-path   Print where the installed cardo Python package is".into(),
    ];
    usage.extend(
        COMMANDS
            .iter()
            .map(|c| format!("{}   {}", c.usage, c.summary())),
    );
    usage
        .push("\nVerbs for a running kernel, after its name (reads print a fence token, graph writes take --fence TOKEN):".into());
    for verb in MOUNTED {
        usage.push(
            format!("  {} {}", verb.name, verb.operands)
                .trim_end()
                .into(),
        );
        usage.push(format!("      {}", verb.summary));
    }
    usage.push(format!(
        "\nExit: {}",
        EXITS
            .iter()
            .map(|(code, name, _)| format!("{code} {name}"))
            .collect::<Vec<_>>()
            .join(", ")
    ));
    usage.push(
        "Read cardo help for the manual, or cardo <mount> --help for what one kernel offers."
            .into(),
    );
    usage.join("\n")
}

pub fn root_help() -> Result<(), Fail> {
    if out::machine() {
        help::base(true);
    } else {
        println!("{}", root_usage());
    }
    Ok(())
}

pub fn version_json() -> Value {
    let (major, minor) = cardo_runtime::wire3::PROTOCOL;
    let mut version = build_fields();
    version.insert("protocol".into(), json!({"major": major, "minor": minor}));
    Value::Object(version)
}

fn build_fields() -> Map<String, Value> {
    Map::from_iter([
        ("version".into(), json!(env!("CARDO_LATTICE"))),
        ("commit".into(), json!(env!("CARDO_COMMIT"))),
    ])
}

const EXITS: &[(u8, &str, &str)] = &[
    (0, "ok", "ok"),
    (1, "refused", "semantic"),
    (2, "usage", "usage"),
    (3, "time-bound", "transient"),
    (4, "script-raised", "semantic"),
    (7, "outcome-unknown", "transient"),
    (75, "no-live-mount", "transient"),
];

fn manifest() -> Value {
    let mut manifest = build_fields();
    manifest.extend([
        ("schema".into(), json!("cli-surface@1")),
        ("binary".into(), json!("cardo")),
        (
            "output".into(),
            json!({"json_flag": JSON.name, "modes": ["json", "text"]}),
        ),
        (
            "exits".into(),
            json!(
                EXITS
                    .iter()
                    .map(|(code, name, class)| json!({
            "code": code, "name": name, "class": class}))
                    .collect::<Vec<_>>()
            ),
        ),
        (
            "groups".into(),
            json!(
                GROUPS
                    .iter()
                    .map(|g| json!({
            "path": [g.name], "summary": g.summary}))
                    .collect::<Vec<_>>()
            ),
        ),
        (
            "commands".into(),
            json!(COMMANDS.iter().map(Command::manifest).collect::<Vec<_>>()),
        ),
        ("moved".into(), json!([])),
    ]);
    Value::Object(manifest)
}

pub enum Handler {
    Addressed(fn(&Path, &Address, &[String]) -> Result<(), Fail>),
    Connected(fn(&mut Session, &[String]) -> Result<(), Fail>),
}

use Handler::{Addressed, Connected};

pub struct MountVerb {
    pub name: &'static str,
    pub op: Option<&'static str>,
    operands: &'static str,
    summary: &'static str,
    pub handler: Handler,
}

const fn mounted(
    name: &'static str,
    op: &'static str,
    operands: &'static str,
    summary: &'static str,
    handler: Handler,
) -> MountVerb {
    MountVerb {
        name,
        op: if op.is_empty() { None } else { Some(op) },
        operands,
        summary,
        handler,
    }
}

#[rustfmt::skip]
pub const MOUNTED: &[MountVerb] = &[
    mounted("card", "registry.discover", "[MODULE]", "what the kernel offers, in brief; start here", Connected(help::card)),
    mounted("describe", "registry.discover", "NAME", "one operation or type in full, with examples", Connected(read::describe)),
    mounted("help", "registry.discover", "[TOPIC]", "the kernel's own guides: list them, or read one", Connected(help::guides)),
    mounted("query", "graph.query", "[TYPE] [--where path=value]… [--fields a,b] [--order f[:desc]] [--limit N] [--after NEXT]", "nodes, with a fence", Connected(read::query)),
    mounted("get", "graph.inspect", "ID", "one node, with a fence on it alone", Connected(read::get)),
    mounted("op", "", "NAME [ARGS-JSON | -] [--fence T]", "call any operation the kernel declares", Connected(write::op)),
    mounted("request", "", "JSON|- [--timeout S]", "send one raw wire request and print the raw reply", Connected(write::request)),
    mounted("batch", "graph.batch", "FILE|- --fence T [--dry-run]", "several operations as one commit, from a file of {op, args} lines", Connected(batch::run)),
    mounted("set", "node.set", "ID TYPE PAYLOAD-JSON [--domain JSON] [--links JSON] --fence T", "create or replace a node", Connected(write::set)),
    mounted("patch", "node.patch", "ID [--set path=value]… [--unset path]… --fence T", "change some of a node's fields", Connected(write::patch)),
    mounted("link", "node.link", "ID HIERARCHY PARENT [--order O] --fence T", "put a node under a parent", Connected(write::link)),
    mounted("unlink", "node.unlink", "ID HIERARCHY --fence T", "take a node out of a hierarchy", Connected(write::unlink)),
    mounted("remove", "node.remove", "ID --fence T", "delete a node", Connected(write::remove)),
    mounted("undo", "graph.undo", "--fence T", "undo the last commit", Connected(|s, w| write::history(s, "undo", w))),
    mounted("redo", "graph.redo", "--fence T", "redo the last undone commit", Connected(|s, w| write::history(s, "redo", w))),
    mounted("watch", "query.subscribe", "TYPE [--where …] [--fields …] --for SECONDS | --args JSON|- [--raw] --for SECONDS", "matching nodes, then each change to them, for a time", Connected(stream::watch)),
    mounted("wait", "query.subscribe", "TYPE [--where …] --until field=value[,value]|gone|any --timeout SECONDS", "block until a matching node reaches a state", Connected(stream::wait)),
    mounted("follow", "events.subscribe", "SOURCE [--filter JSON] [--after CURSOR|start] --for SECONDS", "a ledger's rows, or the kernel's own events, for a time", Connected(stream::follow)),
    mounted("diff", "graph.query", "--since RECEIPT|REVISION", "what changed since a receipt or revision", Connected(stream::diff)),
    mounted("resolve", "graph.inspect", "ID FIELD", "follow an address field to the node it names", Connected(joints::resolve)),
    mounted("check-addresses", "graph.inspect", "[TYPE]", "where address fields point, and which are broken", Connected(joints::check)),
    mounted("status", "kernel.status", "", "modules, programs and recent changes; why a stopped kernel stopped", Addressed(read::status)),
    mounted("reload", "kernel.reload", "", "check every loaded module again", Addressed(life::reload)),
    mounted("calls", "call.list", "", "the long calls that are running", Connected(dirs::calls)),
    mounted("cancel", "call.cancel", "CALL", "stop a long call", Connected(dirs::cancel)),
    mounted("load", "kernel.load", "DIR", "load a module and remember it", Connected(dirs::load)),
    mounted("unload", "kernel.unload", "NAME", "unload a module", Connected(dirs::unload)),
    mounted("stop", "kernel.stop", "[--timeout S]", "shut the kernel down and wait until it has", Addressed(life::stop)),
    mounted("log", "", "[--lines N] [--for SECONDS] [--logs DIR]", "the end of the kernel's log", Addressed(life::log)),
    mounted("perf", "perf.snapshot", "", "timings and memory", Connected(read::perf)),
    mounted("conform", "", "", "run the conformance suite against a reference kernel", Addressed(life::conform)),
];

/// `usage: …` for a mount verb, to end a refusal of its words.
pub fn mount_usage(name: &str) -> Option<String> {
    let verb = MOUNTED.iter().find(|verb| verb.name == name)?;
    let usage = format!("usage: cardo <mount> {name} {}", verb.operands);
    Some(format!("{}   {}", usage.trim_end(), verb.summary))
}

/// What `cardo <mount> VERB --help` adds to the verb's usage: its words'
/// meanings, then examples with `cardo <mount>` as `cardo M`.
fn verb_details(name: &str) -> (&'static [&'static str], &'static [&'static str]) {
    const FENCE: &str = "--fence TOKEN: the \"fence\" a read of this graph printed, such as query";
    const WHERE: &str =
        "--where FIELD=VALUE: only nodes whose field has this value; repeat it for more fields";
    const FIELDS: &str = "--fields a,b: only these fields of each node";
    const FOR: &str = "--for SECONDS: how long to follow; the last line holds where it stopped, and the exit is 3";
    match name {
        "card" => (&["MODULE: only this module"], &["cardo M card"]),
        "describe" => (
            &["NAME: an operation or a node type; the card lists them"],
            &["cardo M describe NAME"],
        ),
        "help" => (
            &["TOPIC: a guide's name; with none, the guides are listed"],
            &["cardo M help"],
        ),
        "query" => (
            &[
                "TYPE: a node type; with none, every node",
                WHERE,
                FIELDS,
                "--order FIELD[:desc]: sort by a field; repeat it to break ties",
                "--limit N: at most N nodes; the answer's \"next\" is there when more match",
                "--after NEXT: continue from that \"next\"",
            ],
            &["cardo M query", "cardo M query TYPE --where FIELD=VALUE"],
        ),
        "get" => (&["ID: the node's id"], &["cardo M get ID"]),
        "op" => (
            &[
                "NAME: the operation; cardo M op NAME --help shows its arguments and an example",
                "ARGS-JSON: the arguments, as one JSON object; - reads it from stdin",
                "--fence TOKEN: for a write to a graph, the \"fence\" a read printed, such as query",
            ],
            &[
                "cardo M op NAME '{\"FIELD\": VALUE}'",
                "cardo M op NAME '{\"FIELD\": VALUE}' --fence TOKEN",
            ],
        ),
        "request" => (
            &[
                "JSON: {\"op\", \"args\", \"target\"?, \"owner\"?}; - reads it from stdin. An operation on a graph takes \"graph\" in args",
                "--timeout S: how long to wait for the reply",
            ],
            &["cardo M request '{\"op\": \"graph.query\", \"args\": {\"graph\": \"GRAPH\"}}'"],
        ),
        "batch" => (
            &[
                "FILE: one call per line, {\"op\": NAME, \"args\": {…}}; - reads stdin",
                FENCE,
                "--dry-run: answer what would change, and commit nothing",
            ],
            &["cardo M batch calls.jsonl --fence TOKEN"],
        ),
        "set" => (
            &[
                "PAYLOAD-JSON: the node's fields, as one JSON object; they replace the old ones whole",
                "--domain JSON: the type's domain attributes",
                "--links JSON: {HIERARCHY: {\"parent\": ID, \"order\"?}}",
                FENCE,
            ],
            &["cardo M set ID TYPE '{\"FIELD\": VALUE}' --fence TOKEN"],
        ),
        "patch" => (
            &[
                "--set FIELD=VALUE: change a field; repeat it for more",
                "--unset FIELD: remove a field",
                FENCE,
            ],
            &["cardo M patch ID --set FIELD=VALUE --fence TOKEN"],
        ),
        "link" => (
            &["--order O: its place among the parent's children", FENCE],
            &["cardo M link ID HIERARCHY PARENT --fence TOKEN"],
        ),
        "unlink" => (&[FENCE], &["cardo M unlink ID HIERARCHY --fence TOKEN"]),
        "remove" => (&[FENCE], &["cardo M remove ID --fence TOKEN"]),
        "undo" => (&[FENCE], &["cardo M undo --fence TOKEN"]),
        "redo" => (&[FENCE], &["cardo M redo --fence TOKEN"]),
        "watch" => (
            &[
                WHERE,
                FIELDS,
                FOR,
                "--args JSON: the arguments of query.subscribe, instead of TYPE, --where and --fields; - reads stdin",
                "--raw: with --args, print the kernel's lines as it sends them",
            ],
            &["cardo M watch TYPE --for 30"],
        ),
        "wait" => (
            &[
                WHERE,
                "--until FIELD=VALUE[,VALUE]: a matching node has one of these values; gone: none matches; any: one does",
                "--timeout SECONDS: exit 3 when it has not happened by then",
            ],
            &["cardo M wait TYPE --until FIELD=VALUE --timeout 30"],
        ),
        "follow" => (
            &[
                "SOURCE: a ledger the kernel declares, or kernel for the kernel's own events",
                "--filter JSON: the source's own filter",
                "--after CURSOR: continue from the cursor a follow ended with; start: from the oldest row",
                FOR,
            ],
            &["cardo M follow kernel --for 30"],
        ),
        "diff" => (
            &["--since: a receipt's id, or a revision"],
            &["cardo M diff --since REVISION"],
        ),
        "resolve" => (
            &["FIELD: the address field's path"],
            &["cardo M resolve ID FIELD"],
        ),
        "check-addresses" => (
            &["TYPE: only nodes of this type"],
            &["cardo M check-addresses"],
        ),
        "cancel" => (&["CALL: an id from calls"], &["cardo M cancel CALL"]),
        "load" => (&["DIR: the module's directory"], &["cardo M load DIR"]),
        "unload" => (
            &["NAME: the module's name, from status"],
            &["cardo M unload NAME"],
        ),
        "stop" => (
            &["--timeout S: how long to wait for it to stop (default 30)"],
            &["cardo M stop"],
        ),
        "log" => (
            &[
                "--lines N: how many lines from the end (default 50)",
                "--for SECONDS: then follow it this long, and exit 3",
                "--logs DIR: the folder the kernel was started with, once it has stopped",
            ],
            &["cardo M log --lines 20"],
        ),
        _ => (&[], &[]),
    }
}

/// `cardo <mount> VERB --help`.
pub fn show_mount_help(mount: &str, name: &str) {
    let Some(verb) = MOUNTED.iter().find(|verb| verb.name == name) else {
        return;
    };
    let at = format!("cardo {mount}");
    let usage = format!("{at} {name} {}", verb.operands);
    let usage = usage.trim_end();
    let (words, examples) = verb_details(name);
    let fill = |text: &&str| text.replace("cardo M", &at);
    let words: Vec<String> = words.iter().map(fill).collect();
    let examples: Vec<String> = examples.iter().map(fill).collect();
    if out::machine() {
        out::line(
            &json!({"usage": usage, "summary": verb.summary, "words": words,
            "examples": examples}),
        );
        return;
    }
    println!("{usage}\n  {}", verb.summary);
    for (title, lines) in [("Words", words), ("Examples", examples)] {
        if !lines.is_empty() {
            println!("\n{title}:\n  {}", lines.join("\n  "));
        }
    }
}

pub fn mount_names() -> impl Iterator<Item = &'static str> {
    MOUNTED.iter().map(|verb| verb.name)
}

pub const MOUNT_HELP: Handler = Connected(mounted_help::overview);
