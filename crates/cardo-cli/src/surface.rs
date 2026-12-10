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

pub const ROOT: Flag = flag("--root", true, "registry and state root");
pub const JSON: Flag = flag("--json", false, "select JSON output");
pub const TEXT: Flag = flag("--text", false, "select text output");
const TIMEOUT: Flag = flag("--timeout", true, "time bound in seconds");
const VAR: Flag = flag("--var", true, "kernel command variable");
pub const HELP: Flag = Flag {
    aliases: &["-h"],
    ..flag("--help", false, "show command help")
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
        summary: "List mounted kernels",
        usage: "cardo ls [--all]",
        flags: &[
            ROOT,
            JSON,
            TEXT,
            HELP,
            flag("--all", false, "include inactive records"),
        ],
        example: &["ls"],
        needs: "none",
        handler: read::ls,
        ..READ
    },
    Command {
        path: &["map"],
        summary: "Map live mounts, feeds and addresses",
        usage: "cardo map",
        exits: &[0, 1, 2, 3, 7, 75],
        example: &["map"],
        handler: joints::map,
        ..READ
    },
    Command {
        path: &["help"],
        summary: "Read the base card or search for guidance",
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
        summary: "Run a Python script in the pinned interpreter",
        usage: "cardo run [SCRIPT|-] [--timeout S] [--max-output BYTES] [-- ARG…]",
        effect: "interactive",
        flags: &[
            ROOT,
            JSON,
            TEXT,
            HELP,
            TIMEOUT,
            flag("--max-output", true, "stdout byte limit"),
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
        summary: "Scaffold a declared module",
        usage: "cardo new DIR",
        effect: "create",
        positionals: &[pos("dir", "directory", true)],
        exits: &[0, 1, 2],
        example: &["new", "my-module"],
        contract: Some(
            "Creates a scaffold in a new directory and refuses an existing destination.",
        ),
        repeat: Some("unkeyed"),
        handler: |_, words| new::new(words),
        ..READ
    },
    Command {
        path: &["serve"],
        summary: "Serve a directory module",
        usage: "cardo serve DIR [OPTIONS] [--once [--lock-wait SECONDS] -- COMMAND [ARG…]]",
        effect: "interactive",
        flags: &[
            ROOT,
            JSON,
            TEXT,
            HELP,
            VAR,
            flag("--modules-dir", true, "module search directory"),
            flag("--socket", true, "kernel socket path"),
            flag("--instance", true, "kernel instance name"),
            Flag {
                values: &["start", "foreground"],
                ..flag("--started-by", true, "launch origin")
            },
            flag("--stop-on-stdin-eof", false, "stop at stdin EOF"),
            flag("--once", false, "serve for one child command"),
            flag("--lock-wait", true, "instance lock wait in seconds"),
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
            "Starts a directory kernel in the foreground. With --once it passes through the child's exit status, or 128 plus the signal.",
        ),
        handler: dirs::serve,
        tail: true,
        ..READ
    },
    Command {
        path: &["check"],
        summary: "Validate a module offline",
        usage: "cardo check DIR [--app NAME] [--var NAME=VALUE]…",
        flags: &[
            ROOT,
            JSON,
            TEXT,
            HELP,
            flag("--app", true, "own-module kernel name"),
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
        summary: "Install a module's Python dependencies",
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
        summary: "Install Cardo's Python package and interpreter pin",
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
        summary: "Report the lattice tag, commit and protocol",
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
        summary: "Report the registered CLI surface",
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
        summary: "Manage module dependencies",
    },
    Group {
        name: "graphs",
        summary: "Manage saved graphs",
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
                "Operate a live mount with {}",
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
                _ => println!("{}   {}", self.usage, self.summary()),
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
        "cardo --version   Report the lattice tag, protocol and commit".into(),
        "cardo --python-path   Report the installed Python client".into(),
    ];
    usage.extend(
        COMMANDS
            .iter()
            .map(|c| format!("{}   {}", c.usage, c.summary())),
    );
    usage
        .push("\nMount verbs (reads print a fence token, graph writes take --fence TOKEN):".into());
    usage.extend(MOUNTED.iter().map(|verb| {
        format!("  {} {}", verb.name, verb.operands)
            .trim_end()
            .into()
    }));
    usage.push(format!(
        "\nExit: {}",
        EXITS
            .iter()
            .map(|(code, name, _)| format!("{code} {name}"))
            .collect::<Vec<_>>()
            .join(", ")
    ));
    usage.push(
        "Use cardo help for the base card or cardo <mount> --help for live declarations.".into(),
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
    pub handler: Handler,
}

const fn mounted(
    name: &'static str,
    op: &'static str,
    operands: &'static str,
    handler: Handler,
) -> MountVerb {
    MountVerb {
        name,
        op: if op.is_empty() { None } else { Some(op) },
        operands,
        handler,
    }
}

#[rustfmt::skip]
pub const MOUNTED: &[MountVerb] = &[
    mounted("card", "registry.discover", "[MODULE]", Connected(help::card)),
    mounted("describe", "registry.discover", "NAME", Connected(read::describe)),
    mounted("help", "registry.discover", "[TOPIC]", Connected(help::guides)),
    mounted("query", "graph.query", "[TYPE] [--where path=value]… [--fields a,b] [--order f[:desc]] [--limit N] [--after NEXT]", Connected(read::query)),
    mounted("get", "graph.inspect", "ID", Connected(read::get)),
    mounted("op", "", "NAME [ARGS-JSON | -] [--fence T]", Connected(write::op)),
    mounted("request", "", "JSON|- [--timeout S]", Connected(write::request)),
    mounted("batch", "graph.batch", "FILE|- --fence T [--dry-run]", Connected(batch::run)),
    mounted("set", "node.set", "ID TYPE PAYLOAD-JSON [--domain JSON] [--links JSON] --fence T", Connected(write::set)),
    mounted("patch", "node.patch", "ID [--set path=value]… [--unset path]… --fence T", Connected(write::patch)),
    mounted("link", "node.link", "ID HIERARCHY PARENT [--order O] --fence T", Connected(write::link)),
    mounted("unlink", "node.unlink", "ID HIERARCHY --fence T", Connected(write::unlink)),
    mounted("remove", "node.remove", "ID --fence T", Connected(write::remove)),
    mounted("undo", "graph.undo", "--fence T", Connected(|s, w| write::history(s, "undo", w))),
    mounted("redo", "graph.redo", "--fence T", Connected(|s, w| write::history(s, "redo", w))),
    mounted("watch", "query.subscribe", "TYPE [--where …] [--fields …] --for SECONDS | --args JSON|- [--raw] --for SECONDS", Connected(stream::watch)),
    mounted("wait", "query.subscribe", "TYPE [--where …] --until field=value[,value]|gone|any --timeout SECONDS", Connected(stream::wait)),
    mounted("follow", "events.subscribe", "SOURCE [--filter JSON] [--after CURSOR|start] --for SECONDS", Connected(stream::follow)),
    mounted("diff", "graph.query", "--since RECEIPT|REVISION", Connected(stream::diff)),
    mounted("resolve", "graph.inspect", "ID FIELD", Connected(joints::resolve)),
    mounted("check-addresses", "graph.inspect", "[TYPE]", Connected(joints::check)),
    mounted("status", "kernel.status", "", Addressed(read::status)),
    mounted("reload", "kernel.reload", "", Addressed(life::reload)),
    mounted("calls", "call.list", "", Connected(dirs::calls)),
    mounted("cancel", "call.cancel", "CALL", Connected(dirs::cancel)),
    mounted("load", "kernel.load", "DIR", Connected(dirs::load)),
    mounted("unload", "kernel.unload", "NAME", Connected(dirs::unload)),
    mounted("stop", "kernel.stop", "[--timeout S]", Addressed(life::stop)),
    mounted("log", "", "[--lines N] [--for SECONDS]", Addressed(life::log)),
    mounted("perf", "perf.snapshot", "", Connected(read::perf)),
    mounted("conform", "", "", Addressed(life::conform)),
];

pub fn mount_names() -> impl Iterator<Item = &'static str> {
    MOUNTED.iter().map(|verb| verb.name)
}

pub const MOUNT_HELP: Handler = Connected(mounted_help::overview);
