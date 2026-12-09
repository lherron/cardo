//! `cardo`: developer tools for any protocol 3 kernel (design
//! `docs/cardo-lattice-v1.md` §5).
//!
//! Every command names its mount: `cardo <mount>[@<owner>][/<graph>] <verb>
//! …`. The mount is found in the kernel registry (§4); there is no current
//! app and no environment variable that selects one. The CLI holds no app
//! code: every app-specific word it prints comes from that kernel at that
//! moment. Which words are commands and base verbs is
//! `cardo_app::RESERVED_NAMES`, the one list no app may take as its name.

mod args;
mod author;
mod batch;
mod deps;
mod dirs;
mod foreground;
mod graphs;
mod help;
mod joints;
mod life;
mod mounted_help;
mod new;
mod out;
mod read;
mod run;
mod stream;
mod token;
mod write;

use cardo_app::RESERVED_NAMES;
use cardo_client::Address;
use cardo_client::cli::{self as registry, self as wire, Session};
use out::Fail;
use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "\
cardo --version                       the lattice tag, protocol and commit of this cardo
cardo --python-path                   the installed Python client path and protocol
cardo [--root DIR] [--text] help [TOPIC | search WORDS]   add a module to a kernel: cardo --text help modules
cardo [--root DIR] [--text] ls [--all]
cardo [--root DIR] [--text] map
cardo run [SCRIPT|-] [--timeout S] [--max-output BYTES] [-- ARG…]  run Python once
cardo new DIR                         scaffold a declared module (new --help)
cardo serve DIR [--modules-dir PATH] [--root DIR] [--instance NAME] [--socket PATH]
cardo serve DIR [OPTIONS] --once [--lock-wait SECONDS] -- COMMAND [ARG…]
cardo [--root DIR] check DIR [--app NAME]
cardo [--root DIR] deps install DIR
cardo [--root DIR] graphs move FROM[@OWNER]/GRAPH TO[@OWNER]
cardo [--root DIR] [--text] <mount>[@<owner>][/<graph>] <verb> …

reads (each prints a fence token):
  card [MODULE]                      the kernel card by module (owners when ambiguous), or one module's
  describe NAME                      one operation or type in full
  help [TOPIC]                       kernel guides
  query [TYPE] [--where path=value]… [--fields a,b] [--order f[:desc]] [--limit N] [--after NEXT]
  get ID                             one node and a node-scoped fence
  resolve ID FIELD                   follow a declared address to its node
  check-addresses [TYPE]             count destinations and report broken addresses
writes (take --fence TOKEN from a read; print the fence after the commit):
  op NAME [ARGS-JSON | -] [--fence T]
  request JSON|- [--timeout S]       one wire request as given; the reply line as sent
  batch FILE|- --fence T [--dry-run]  one commit from a file of {op, args} lines
  set ID TYPE PAYLOAD-JSON [--domain JSON] [--links JSON] --fence T
  patch ID [--set path=value]… [--unset path]… --fence T
  link ID HIERARCHY PARENT [--order O] --fence T
  unlink ID HIERARCHY --fence T
  remove ID --fence T
  undo --fence T | redo --fence T
streams:
  watch TYPE [--where …] [--fields …] --for SECONDS
  watch --args JSON|- [--raw] --for SECONDS
  wait TYPE [--where …] --until field=value[,value]|gone|any --timeout SECONDS
  follow SOURCE [--filter JSON] [--after CURSOR|start] --for SECONDS
  diff --since RECEIPT|REVISION
the kernel:
  status | reload | stop [--timeout S]
  calls | cancel CALL                 running long calls and cancellation
  load DIR | unload NAME              a module of types, handlers and programs
  log [--lines N] [--for SECONDS] | perf | conform

exit: 0 ok, 1 refused, 2 usage, 3 time bound, 4 script exception, 7 outcome unknown, 75 no such live mount";

/// Usage is selected from the same top-level forms printed by --help.
fn command_usage(command: &str) -> Option<String> {
    if command == "new" {
        return Some(new::help());
    }
    if command == "install-python" {
        return Some("cardo install-python LIB PYTHON".into());
    }
    if command == "serve" {
        return Some(dirs::serve_help());
    }
    let lines: Vec<&str> = USAGE
        .lines()
        .filter(|line| {
            // Select the verb after leading optional global groups, never a
            // word in the operands or description (an app may be named once).
            line.strip_prefix("cardo ").is_some_and(|mut form| {
                while form.starts_with('[') {
                    let Some((_, rest)) = form.split_once(']') else {
                        return false;
                    };
                    form = rest.trim_start();
                }
                form.split_whitespace().next() == Some(command)
            })
        })
        .collect();
    if lines.is_empty() {
        None
    } else {
        Some(lines.join("\n"))
    }
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    // These take the standard arguments themselves, `--root` included, so
    // `cardo --root DIR serve APP` means what `cardo serve APP --root DIR`
    // does: the globals in front of the verb are handed on behind it.
    let verb = leading_globals(&argv);
    let operands = argv.get(verb + 1..).unwrap_or_default();
    let options_end = if argv.get(verb).is_some_and(|word| word == "serve") {
        operands
            .iter()
            .position(|word| word == "--")
            .unwrap_or(operands.len())
    } else {
        operands.len()
    };
    if let Some(command) = argv.get(verb)
        && operands[..options_end]
            .iter()
            .any(|w| w == "--help" || w == "-h")
        && let Some(usage) = command_usage(command)
    {
        println!("{usage}");
        return ExitCode::SUCCESS;
    }
    if let Some(word @ ("serve" | "install-python")) = argv.get(verb).map(String::as_str) {
        let mut rest = operands[..options_end].to_vec();
        for word in &argv[..verb] {
            match word.strip_prefix("--root=") {
                Some(dir) => rest.extend(["--root".to_string(), dir.to_string()]),
                None if word != "--text" && word != "--json" => rest.push(word.clone()),
                None => {}
            }
        }
        rest.extend_from_slice(&operands[options_end..]);
        return ExitCode::from(match word {
            "serve" => dirs::serve(&rest),
            _ => dirs::install_python(&rest),
        });
    }
    let code = match run(argv) {
        Ok(()) => out::EXIT_OK,
        Err(fail) => fail.report(),
    };
    ExitCode::from(code)
}

/// How many leading words are global flags (`--root DIR`, `--root=DIR`,
/// `--text`, `--json`): the index of the first word that is not one.
fn leading_globals(argv: &[String]) -> usize {
    let mut at = 0;
    while let Some(word) = argv.get(at) {
        at += match word.as_str() {
            "--root" => 2,
            "--text" | "--json" => 1,
            word if word.starts_with("--root=") => 1,
            _ => break,
        };
    }
    at.min(argv.len())
}

#[derive(Default)]
struct Globals {
    root: Option<PathBuf>,
    text: bool,
}

impl Globals {
    fn root(&self) -> PathBuf {
        self.root
            .as_ref()
            .map_or_else(cardo_app::args::default_root, |root| {
                std::env::current_dir().unwrap_or_default().join(root)
            })
    }
}

fn globals(argv: impl IntoIterator<Item = String>) -> Result<(Globals, Vec<String>), Fail> {
    let mut options = Globals::default();
    let mut rest = Vec::new();
    let mut words = argv.into_iter();
    while let Some(word) = words.next() {
        match word.as_str() {
            "--root" => {
                let dir = words
                    .next()
                    .ok_or_else(|| Fail::Usage("--root takes a directory".into()))?;
                options.root = Some(PathBuf::from(dir));
            }
            "--text" => options.text = true,
            // JSON is the default output, so `--json` asks for what it already
            // gets. Agents reach for it first; accept it and carry on.
            "--json" => {}
            _ => match word.strip_prefix("--root=") {
                Some(dir) => options.root = Some(PathBuf::from(dir)),
                None => rest.push(word),
            },
        }
    }
    Ok((options, rest))
}

fn run(argv: Vec<String>) -> Result<(), Fail> {
    let leading = leading_globals(&argv);
    if let Some(flag) = argv.get(leading)
        && flag.starts_with('-')
        && !matches!(
            flag.as_str(),
            "--help" | "-h" | "--version" | "--python-path"
        )
    {
        return Err(Fail::Usage(format!("unknown global flag {flag}")));
    }
    let (options, argv) = globals(argv)?;
    let root = options.root();
    out::set_text(options.text);
    let Some((first, rest)) = argv.split_first() else {
        println!("{USAGE}");
        return Ok(());
    };
    match first.as_str() {
        "--help" | "-h" => {
            println!("{USAGE}");
            return Ok(());
        }
        "--version" => {
            println!("cardo {}", version());
            return Ok(());
        }
        "--python-path" => return run::python_path(),
        "ls" => return read::ls(&root, rest),
        "map" => return joints::map(&root, rest),
        "deps" => return deps::install(&root, rest),
        "graphs" => return graphs::run(&root, rest),
        "check" => return deps::check(&root, rest),
        "new" => return new::new(rest),
        "run" => return run::run(&root, rest),
        "help" => return help::help(&root, rest),
        word if RESERVED_NAMES.contains(&word) => {
            return Err(Fail::Usage(format!(
                "`cardo {word}` is not built in this cardo yet; mount commands are `cardo <mount> <verb>`"
            )));
        }
        _ => {}
    }
    let addr = Address::parse(first)?;
    check_mount(&addr)?;
    let Some((verb, words)) = rest.split_first() else {
        return Err(Fail::Usage(format!("{first} needs a verb")));
    };
    // Verbs that read the registry record themselves.
    match verb.as_str() {
        "status" => return read::status(&root, &addr, words),
        "stop" => return life::stop(&root, &addr, words),
        "reload" => return life::reload(&root, &addr, words),
        "log" => return life::log(&root, &addr, words),
        "conform" => return life::conform(&root, &addr, words),
        _ => {}
    }
    let handler: fn(&mut Session, &[String]) -> Result<(), Fail> = match verb.as_str() {
        "card" => help::card,
        "help" => help::guides,
        "describe" => read::describe,
        "query" => read::query,
        "get" => read::get,
        "resolve" => joints::resolve,
        "check-addresses" => joints::check,
        "perf" => read::perf,
        "op" => write::op,
        "request" => write::request,
        "batch" => batch::run,
        "set" => write::set,
        "patch" => write::patch,
        "link" => write::link,
        "unlink" => write::unlink,
        "remove" => write::remove,
        "undo" => |s, w| write::history(s, "undo", w),
        "redo" => |s, w| write::history(s, "redo", w),
        "watch" => stream::watch,
        "wait" => stream::wait,
        "follow" => stream::follow,
        "diff" => stream::diff,
        "load" => dirs::load,
        "unload" => dirs::unload,
        "calls" => dirs::calls,
        "cancel" => dirs::cancel,
        "--help" | "-h" => mounted_help::overview,
        word if is_reserved_mount_verb(word) => {
            return Err(Fail::Usage(format!(
                "`cardo <mount> {word}` is not built in this cardo yet"
            )));
        }
        _ => return Err(Fail::Usage(format!("unknown mount verb {verb}"))),
    };
    let mut session = Session::open(&root, &addr)?;
    handler(&mut session, words)
}

/// What this cardo is: `<lattice tag> · protocol <major>.<minor> · <commit>`.
/// An untagged build's tag reads `lattice-v1.14-3-g<hash>`.
pub fn version() -> String {
    let (major, minor) = cardo_runtime::wire3::PROTOCOL;
    format!(
        "{} · protocol {major}.{minor} · {}",
        env!("CARDO_LATTICE"),
        env!("CARDO_COMMIT")
    )
}

fn check_mount(addr: &Address) -> Result<(), Fail> {
    if RESERVED_NAMES.contains(&addr.app()) {
        return Err(Fail::Usage(format!(
            "{:?} is a cardo command or base verb, so no kernel is named it",
            addr.app()
        )));
    }
    Ok(())
}

/// Top-level-only commands do not occupy a verb under an addressed mount.
fn is_reserved_mount_verb(word: &str) -> bool {
    RESERVED_NAMES.contains(&word)
        && !matches!(
            word,
            "ls" | "graphs"
                | "map"
                | "apps"
                | "new"
                | "serve"
                | "check"
                | "deps"
                | "run"
                | "python"
                | "stubs"
        )
}
