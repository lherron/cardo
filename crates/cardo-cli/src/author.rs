//! Offline topics generated from the enforcing schema and Python APIs.
use cardo_app::authoring::{
    COMMAND_FIELDS, DEFINITION_FIELDS, FEED_FIELDS, Field, GRAPH_FIELDS, LIMIT_FIELDS,
    MODULE_FIELDS, ModuleEvent, ModuleState, PROGRAM_FIELDS, STATUS_LISTS, STATUS_ROW_FIELDS,
};
use serde_json::{Value, json};

pub const TOPICS: &[&str] = &[
    "modules",
    "types",
    "operations",
    "rules",
    "checks",
    "errors",
];

/// The worked examples `cardo help modules` prints. `tests/help_modules.rs`
/// runs each against a scratch kernel, as printed.
pub const EXAMPLES: &[(&str, &str)] = &[
    (
        "an unfenced Python operation",
        include_str!("help/python.sh"),
    ),
    (
        "an operation bound to a command",
        include_str!("help/command.sh"),
    ),
];

/// One field per line: `name (required): what it does`.
fn fields(fields: &[Field]) -> Vec<String> {
    fields
        .iter()
        .map(|f| {
            format!(
                "  {}{}: {}",
                f.name,
                if f.required { " (required)" } else { "" },
                f.about
            )
        })
        .collect()
}

/// `cardo help modules`, from the tables the loader checks files against
/// and the host reports through.
fn modules() -> String {
    let mut text: Vec<String> = vec![
        "A module is a directory of files that a running kernel loads: its operations, types, handlers and guides. Nothing is compiled. Two worked examples end this topic, each from an empty directory to a call.".into(),
        "Sections: Load, reload, unload · Files · module.json · interfaces/<module>.json · Command bindings · Programs · Status · Log · Example 1 (Python) · Example 2 (command).".into(),
        "".into(),
        "Load, reload, unload".into(),
        "  A kernel started with --modules-dir DIR (cardo serve KERNEL_DIR --modules-dir DIR) loads every subdirectory of DIR that has a module.json, within about two seconds. Copy a module in to load it; edit any of its files to reload it (the kernel waits until the files stop changing); remove it to unload it. The kernel's pid does not change, and its generation rises by one.".into(),
        "  cardo <kernel> load DIR loads a module from anywhere and remembers it across restarts; cardo <kernel> unload NAME unloads it; cardo <kernel> reload checks every loaded module again.".into(),
        "  Call an operation with its generated command, cardo <kernel> <module> <operation> --<field> VALUE, or with cardo <kernel> op <module>.<operation> '{\"<field>\": VALUE}'. cardo <kernel> describe <module>.<operation> shows its arguments and examples.".into(),
        "  cardo check DIR checks a module offline, as a load does. Run it before you copy a module in. It prints which cardo checked it. --app NAME checks it as kernel NAME's own module, which may define interfaces other than its own name; a module you copy into a modules directory needs no --app.".into(),
        "  An edit that is refused changes nothing: the previous version keeps serving, and status shows the refusal as refused_edit.".into(),
        "".into(),
        "Files".into(),
        "  module.json                the manifest (below); a directory without one is not a module".into(),
        "  interfaces/<module>.json   operations defined as data, in one file named after the module (below)".into(),
        "  operations/*.py            Python handlers: cardo help operations".into(),
        "  types/*.json               node types: cardo help types".into(),
        "  checks/*.py, rules.py      checks of its graphs: cardo help checks, cardo help rules".into(),
        "  guides/*.md                guides: cardo <kernel> help NAME".into(),
        "  programs/*.py              long-running Python programs, each restarted alone when it changes".into(),
        "  data/                      files its handlers read; a change reloads the module".into(),
        "  requirements.txt           Python packages its handlers need: cardo deps install DIR".into(),
        "".into(),
        "module.json, one JSON object:".into(),
    ];
    text.extend(fields(MODULE_FIELDS));
    text.push("  graphs[]:".into());
    text.extend(
        fields(GRAPH_FIELDS)
            .into_iter()
            .map(|line| format!("  {line}")),
    );
    text.push("  limits:".into());
    text.extend(
        fields(LIMIT_FIELDS)
            .into_iter()
            .map(|line| format!("  {line}")),
    );
    text.push("  feeds[]:".into());
    text.extend(
        fields(FEED_FIELDS)
            .into_iter()
            .map(|line| format!("  {line}")),
    );
    text.extend([
        "".into(),
        "interfaces/<module>.json: {\"operations\": {\"<short name>\": DEFINITION}}".into(),
        "  The file's name is its operations' prefix: the key \"say\" in interfaces/shout.json defines shout.say. Key a definition by its short name, never by the full name; implements and calls use the full name.".into(),
        "  A definition is implemented by a command binding in module.json's implements, a Python handler @operation(\"shout.say\") in operations/, or a program. A Python handler needs no definition: @operation declares one. One module may mix them: Python handlers in operations/, and command-bound operations defined in interfaces/<module>.json and bound in implements.".into(),
        "  describe shows an operation's fences as fences_on; a definition writes fences, and Python writes graph=None for \"none\".".into(),
        "DEFINITION:".into(),
    ]);
    text.extend(fields(DEFINITION_FIELDS));
    text.extend([
        "".into(),
        "Command bindings: module.json's implements.<module>.<operation>.command runs a command for each call. Its operation is defined in interfaces/<module>.json with \"fences\": \"none\".".into(),
    ]);
    text.extend(fields(COMMAND_FIELDS));
    text.extend([
        "  How a call answers: the command runs once per call, with no shell. Its exit code decides the answer: in ok_exit, stdout (one JSON object) is the result; in refuse_exit, stdout is the refusal; otherwise the call answers command_failed with the exit code and the stderr tail. A command that prints plain text needs a wrapper that prints a JSON object. A {field} value is passed as one argument, as given, never quoted for JSON: a command that builds JSON from it (printf, as in Example 2) prints invalid JSON for a value holding a quote or backslash, which answers command_output_invalid. Take untrusted text on stdin with \"stdin\": \"args\" and a command that encodes it. An outcome that may have taken effect is effect unknown (exit 7): read back before you repeat a write.".into(),
        "Programs: module.json's implements.<module>.<operation>.program sends the operation to the module's programs.".into(),
    ]);
    text.extend(fields(PROGRAM_FIELDS));
    text.extend(["".into(), "Status: cardo <kernel> status".into()]);
    text.extend(fields(STATUS_LISTS));
    text.push("A row of modules:".into());
    text.extend(fields(STATUS_ROW_FIELDS));
    text.push("A row's state:".into());
    text.extend(
        ModuleState::ALL
            .iter()
            .map(|state| format!("  {}: {}", state.as_str(), state.about())),
    );
    text.extend(["".into(), "Log: cardo <kernel> log [--lines N] [--for SECONDS] prints the kernel's log; these lines are about modules:".into()]);
    text.extend(
        ModuleEvent::ALL
            .iter()
            .map(|event| format!("  {}: {}", event.as_str(), event.about())),
    );
    for (i, (title, script)) in EXAMPLES.iter().enumerate() {
        text.extend([
            "".into(),
            format!(
                "Example {}: {title}, from an empty directory to a call. K is the kernel's name (cardo ls) and MODS its modules directory; add --root DIR to every cardo command when the kernel is under one.",
                i + 1
            ),
        ]);
        text.extend(script.lines().map(|line| format!("    {line}")));
    }
    text.join("\n")
}

pub fn topic(name: &str) -> Option<String> {
    if name == "modules" {
        return Some(modules());
    }
    if name == "errors" {
        return Some(
            cardo_runtime::wire3::card::errors()
                .as_array()?
                .iter()
                .map(|error| {
                    format!(
                        "{}: {}",
                        error["code"].as_str().unwrap_or(""),
                        error["description"].as_str().unwrap_or("")
                    )
                })
                .collect::<Vec<_>>()
                .join("\n"),
        );
    }
    let topics: Value =
        serde_json::from_str(include_str!(concat!(env!("OUT_DIR"), "/author-help.json")))
            .expect("generated author help");
    let topic = topics.get(name)?;
    if name == "types" {
        for row in topic["schemas"].as_array().expect("schema catalog") {
            let schema: cardo_core::schema::Schema =
                serde_json::from_value(row["example"].clone()).expect("generated schema example");
            assert!(
                schema.check_declaration("example").is_empty(),
                "invalid generated schema example: {}",
                row["kind"]
            );
        }
    }
    topic["text"].as_str().map(str::to_owned)
}

pub fn print(name: &str) -> bool {
    if let Some(text) = topic(name) {
        crate::out::print(&json!({"topic": name, "text": text}));
        true
    } else {
        false
    }
}
