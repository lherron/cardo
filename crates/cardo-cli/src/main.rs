//! `cardo`: the command line for creating modules, serving them, and
//! operating any running kernel (`docs/cardo-lattice-v1.md` §5).
//!
//! ```sh
//! cardo new hello      # an empty module, as a directory
//! cardo serve hello    # a kernel over it, in the foreground
//! cardo hello card     # from another terminal: what the kernel offers
//! ```
//!
//! This is a binary with no library API. To call a kernel from Rust, use
//! `cardo-client`, which this command is built on.
//!
//! A command for a kernel names its mount: `cardo <mount>[@<owner>][/<graph>]
//! <verb> …`. The mount is found in the kernel registry (§4); there is no
//! current kernel and no environment variable that selects one. The CLI holds
//! no product code: every product-specific word it prints comes from that
//! kernel at that moment. `cardo_app::RESERVED_NAMES` is the one list of names
//! no kernel or module may take: the commands, the verbs, and words kept for
//! later.

mod args;
mod author;
mod batch;
mod call;
mod deps;
mod dirs;
#[cfg(unix)]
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
mod surface;
mod token;
mod write;

use cardo_app::RESERVED_NAMES;
use cardo_client::Address;
use cardo_client::cli::{self as registry, self as wire, Session};
use out::Fail;
use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut invocation = Invocation::default();
    match invocation.run(&argv) {
        Ok(()) => ExitCode::SUCCESS,
        Err(fail) => ExitCode::from(fail.report(invocation.op, &invocation.next, &invocation.root)),
    }
}

struct Invocation {
    root: PathBuf,
    next: String,
    op: Option<&'static str>,
}

impl Default for Invocation {
    fn default() -> Self {
        Self {
            root: cardo_app::args::default_root(),
            next: "cardo --help".into(),
            op: None,
        }
    }
}

impl Invocation {
    fn run(&mut self, argv: &[String]) -> Result<(), Fail> {
        let leading = leading_globals(argv);
        // The script and owned child receive everything after their separator.
        let tail = argv
            .get(leading)
            .and_then(|word| surface::top(word))
            .is_some_and(|command| command.tail);
        let end = if tail {
            argv.iter()
                .position(|word| word == "--")
                .unwrap_or(argv.len())
        } else {
            argv.len()
        };
        // Set the mode before parsing so even an early usage error honors it.
        let options = &argv[..end];
        out::set_mode(
            options.iter().any(|w| w == surface::JSON.name),
            options.iter().any(|w| w == surface::TEXT.name),
        );
        let mut words = Vec::new();
        let help = wants_help(options.get(leading + 1..).unwrap_or_default());
        let mut root_set = false;
        let mut iter = options.iter();
        while let Some(word) = iter.next() {
            let dir = if word == surface::ROOT.name {
                Some(
                    iter.next()
                        .ok_or_else(|| {
                            Fail::usage("missing_argument", word, "--root takes a directory")
                        })?
                        .as_str(),
                )
            } else {
                word.strip_prefix("--root=")
            };
            if let Some(dir) = dir {
                self.root = std::env::current_dir().unwrap_or_default().join(dir);
                root_set = true;
            } else if word != surface::TEXT.name && word != surface::JSON.name {
                words.push(word.clone());
            }
        }
        let Some((first, rest)) = words.split_first() else {
            println!("{}", surface::root_usage());
            return Ok(());
        };
        match first.as_str() {
            "--help" | "-h" => return surface::root_help(),
            "--version" => {
                println!("cardo {}", version());
                return Ok(());
            }
            "--python-path" => return run::python_path(),
            flag if flag.starts_with('-') => {
                return Err(Fail::unknown_flag(
                    flag,
                    surface::GLOBALS.iter().map(|f| f.name).chain([
                        "--help",
                        "--version",
                        "--python-path",
                    ]),
                ));
            }
            _ => {}
        }
        if let Some(group) = surface::GROUPS.iter().find(|g| g.name == first) {
            self.next = format!("cardo {} --help", group.name);
            let mut children = surface::children(first);
            match rest.split_first() {
                Some((sub, args)) => {
                    if let Some(command) = children.find(|c| c.path[1] == sub) {
                        return self.local(command, args, &[], root_set, help);
                    }
                    if help {
                        println!("{}", group.help());
                        return Ok(());
                    }
                    if sub.starts_with('-') {
                        return Err(Fail::unknown_flag(
                            sub,
                            ["--help", "--root", "--json", "--text"],
                        ));
                    }
                    let suggestion = out::suggest(sub, surface::children(first).map(|c| c.path[1]));
                    return Err(Fail::usage(
                        "unknown_verb",
                        sub,
                        format!(
                            "unknown {first} subcommand {sub:?}{suggestion}\n{}",
                            group.help()
                        ),
                    ));
                }
                None if help => {
                    println!("{}", group.help());
                    return Ok(());
                }
                None => return Err(Fail::usage("missing_argument", first, group.help())),
            }
        }
        if let Some(command) = surface::top(first) {
            return self.local(command, rest, &argv[end..], root_set, help);
        }
        self.mounted(first, rest)
    }

    fn local(
        &self,
        command: &surface::Command,
        args: &[String],
        tail: &[String],
        root_set: bool,
        help: bool,
    ) -> Result<(), Fail> {
        if help {
            command.show_help();
            return Ok(());
        }
        if command.path == ["install-python"] && root_set {
            return Err(Fail::unknown_flag(
                "--root",
                command.flags.iter().map(|f| f.name),
            ));
        }
        command.validate(args)?;
        if tail.is_empty() {
            (command.handler)(&self.root, args)
        } else {
            let args = [args, tail].concat();
            (command.handler)(&self.root, &args)
        }
    }

    fn mounted(&mut self, first: &str, rest: &[String]) -> Result<(), Fail> {
        let addr = Address::parse(first)
            .map_err(|err| Fail::usage("bad_value", first, err.to_string()))?;
        if RESERVED_NAMES.contains(&addr.app()) {
            return Err(Fail::usage(
                "unknown_verb",
                first,
                reserved_word(addr.app()),
            ));
        }
        let typo = out::nearest(
            first,
            surface::top_names().chain(RESERVED_NAMES.iter().copied()),
        );
        if let Some(candidate) = typo
            && !registry::read(&self.root, &addr.mount).is_some_and(|entry| entry.live)
        {
            // A word reserved for later is one edit away too; it runs nothing,
            // so it is not suggested.
            let suggestion = if surface::top(candidate).is_some()
                || surface::GROUPS.iter().any(|group| group.name == candidate)
                || surface::mount_names().any(|verb| verb == candidate)
            {
                format!("; did you mean {candidate}?")
            } else {
                String::new()
            };
            return Err(Fail::usage(
                "unknown_verb",
                first,
                format!(
                    "unknown command {first:?}{suggestion}\n{}",
                    surface::root_usage()
                ),
            ));
        }
        self.next = "cardo help".into();
        let Some((verb, words)) = rest.split_first() else {
            return Err(Fail::usage(
                "missing_argument",
                first,
                format!("{first} needs a verb, such as cardo {first} card"),
            ));
        };
        let handler = if matches!(verb.as_str(), "--help" | "-h") {
            self.op = Some("registry.discover");
            &surface::MOUNT_HELP
        } else if let Some(command) = surface::MOUNTED.iter().find(|command| command.name == verb) {
            self.op = command.op;
            &command.handler
        } else {
            // An operation or type in the verb's place: say the whole command.
            if let Ok(mut session) = Session::open(&self.root, &addr)
                && let Some(message) = call::for_name(&mut session, verb, words)
            {
                return Err(Fail::usage("unknown_verb", verb, message));
            }
            if verb == "graphs" {
                return Err(Fail::usage(
                    "unknown_verb",
                    verb,
                    format!(
                        "graphs is not a verb; the first line of cardo {first} card names the open graphs"
                    ),
                ));
            }
            let suggestion = out::suggest(verb, surface::mount_names());
            return Err(Fail::usage(
                "unknown_verb",
                verb,
                format!("unknown mount verb {verb:?}{suggestion}"),
            ));
        };
        if wants_help(words) {
            // `op NAME --help` is that operation's help.
            return match words.iter().find(|word| !word.starts_with('-')) {
                Some(name) if verb == "op" => read::describe(
                    &mut Session::open(&self.root, &addr)?,
                    std::slice::from_ref(name),
                ),
                _ => {
                    surface::show_mount_help(first, verb);
                    Ok(())
                }
            };
        }
        match handler {
            surface::Handler::Addressed(handle) => handle(&self.root, &addr, words),
            surface::Handler::Connected(handle) => {
                let mut session = Session::open(&self.root, &addr)?;
                handle(&mut session, words)
            }
        }
    }
}

/// Why a reserved word in the mount's place is refused, and what to type.
fn reserved_word(word: &str) -> String {
    if surface::mount_names().any(|verb| verb == word) {
        return format!(
            "{word} follows a kernel's name: cardo <mount> {word}. cardo ls lists them"
        );
    }
    let instead = match word {
        "start" | "restart" => {
            ". cardo serve DIR runs a kernel over a module; a product's kernel starts with its own command"
        }
        _ => "",
    };
    format!(
        "cardo has no command {word:?}. The word is reserved, so no kernel or module can have it as its name{instead}"
    )
}

fn wants_help(words: &[String]) -> bool {
    words
        .iter()
        .any(|word| word == surface::HELP.name || surface::HELP.aliases.contains(&word.as_str()))
}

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

/// What this cardo is: release tag, protocol and commit.
pub fn version() -> String {
    let (major, minor) = cardo_runtime::wire3::PROTOCOL;
    format!(
        "{} · protocol {major}.{minor} · {}",
        env!("CARDO_LATTICE"),
        env!("CARDO_COMMIT")
    )
}
