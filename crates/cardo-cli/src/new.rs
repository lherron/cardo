//! A complete declared module: one type, one handler and one served guide.
use crate::out::{self, Fail};
use serde_json::json;
use std::path::Path;

pub const HELP: &str = "cardo new DIR
Create a new module in DIR: module.json, types/item.json, operations/items.py,
and guides/<name>-start.md. Its first graph and mount use DIR's final name.
Name it with lowercase letters, digits, '-' or '_', starting with a letter.
The directory must not exist. No kernel or Python process is started.

Commands use the root DEFAULT_ROOT: --root DIR if given, else $CARDO_ROOT, else the platform default ($XDG_DATA_HOME/cardo or ~/.local/share/cardo; %LOCALAPPDATA%\\cardo on Windows). Pass --root to keep a practice kernel apart.

Next: cardo check DIR
      cardo serve DIR
Then: cardo <name> card
      cardo <name> help <name>-start
Authoring: cardo help types | cardo help operations | cardo help rules | cardo help checks.
The generated guide walks through create, query, patch, undo and the handler.
Optional rules.py defines validate(graph, changes) returning [] or a list of
Violation(path, rule, message, fix); it validates this module's graphs.
";

pub fn help() -> String {
    HELP.replace(
        "DEFAULT_ROOT",
        &cardo_app::args::default_root().display().to_string(),
    )
}

pub fn new(words: &[String]) -> Result<(), Fail> {
    if matches!(words, [word] if word == "--help" || word == "-h") {
        println!("{}", help());
        return Ok(());
    }
    let [dir] = words else {
        return Err(Fail::invalid(
            "new takes one directory: cardo new DIR (cardo new --help)".into(),
        ));
    };
    let path = Path::new(dir);
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
    if cardo_app::RESERVED_NAMES.contains(&name) {
        return Err(out::refused(
            "name_reserved",
            "DIR",
            "the directory name is a cardo command",
            "choose another name, such as my-notes",
        ));
    }
    if !name.chars().next().is_some_and(|c| c.is_ascii_lowercase())
        || !name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
    {
        return Err(out::refused(
            "name_invalid",
            "DIR",
            "the final path component is not a module name",
            "start with a lowercase letter; use lowercase letters, digits, '-' and '_'",
        ));
    }
    // create_dir is exclusive: an existing directory is never overwritten.
    std::fs::create_dir(path).map_err(|e| {
        out::refused(
            "directory_not_created",
            "DIR",
            &e.to_string(),
            "choose a new directory under an existing writable parent",
        )
    })?;
    let result = scaffold(path, name);
    if let Err(error) = result {
        // Only this invocation's newly created directory is removed.
        let _ = std::fs::remove_dir_all(path);
        return Err(out::refused(
            "scaffold_failed",
            "DIR",
            &error.to_string(),
            "check the parent directory's permissions and free space, then run cardo new again",
        ));
    }
    out::print(&json!({"created": path, "name": name, "graph": name,
        "next": [format!("cardo check {dir}"), format!("cardo serve {dir}")]}));
    Ok(())
}

fn scaffold(path: &Path, name: &str) -> std::io::Result<()> {
    for folder in ["types", "operations", "guides"] {
        std::fs::create_dir(path.join(folder))?;
    }
    std::fs::write(
        path.join("module.json"),
        serde_json::to_vec_pretty(&json!({
            "name": name, "version": "0.1.0", "protocol": 3,
            "graphs": [{"graph": name}], "python": {"minimum": "3.11"}
        }))?,
    )?;
    std::fs::write(
        path.join("types/item.json"),
        serde_json::to_vec_pretty(&json!({
            "name": format!("{name}.item"), "description": "An item with a title and completion state.",
            "payload": {"kind": "object", "fields": {
                "title": {"kind": "string", "description": "The item's title."},
                "done": {"kind": "boolean", "description": "Whether the item is complete."}
            }, "required": ["title", "done"]}
        }))?,
    )?;
    let handler = r#"from cardo import operation, Graph


@operation("APP.finish", effect="write", example={"id": "first"})
def finish(graph: Graph, id: str) -> dict:
    """Mark an item complete.

    :param id: The id of an item in this graph.
    """
    node = graph.get(id)
    if node is None:
        from cardo import Refusal
        raise Refusal("item_missing", f"No item {id!r}", "create the item, then call finish again")
    return graph.propose([{"patch": {"id": id, "set": {"done": True}}}],
                         value={"finished": id})
"#;
    std::fs::write(
        path.join("operations/items.py"),
        handler.replace("APP", name),
    )?;
    let guide = r#"# Start with APP

Authoring: `cardo help types`, `cardo help operations`, `cardo help rules`, `cardo help checks`.

Check this module with `cardo check DIR`, then run `cardo serve DIR`.
Keep that process running.
Commands use the root DEFAULT_ROOT: --root DIR if given, else $CARDO_ROOT, else the platform default ($XDG_DATA_HOME/cardo or ~/.local/share/cardo; %LOCALAPPDATA%\\cardo on Windows). Pass --root to keep a practice kernel apart.
`cardo APP card` lists the live types and operations.

Every read prints a `fence` token. Replace TOKEN with that exact token, and
read again before each write: a successful write changes the revision.

1. Read: `cardo APP query`
2. Create: `cardo APP set first APP.item '{"title":"Learn cardo","done":false}' --fence TOKEN`
3. Query: `cardo APP query APP.item`
4. Patch: `cardo APP patch first --set title='Try a handler' --fence TOKEN`
5. Read again: `cardo APP get first`
6. Undo: `cardo APP undo --fence TOKEN`
7. Read again, then call: `cardo APP op APP.finish '{"id":"first"}' --fence TOKEN`

`cardo APP describe APP.finish` shows its arguments and example.
Load this same module into another kernel with `cardo HOST load DIR`;
its graph is named APP, so it does not compete for a graph named main.

Optional whole-graph rules go in rules.py:

```python
from cardo import Graph, Changes, Violation

def validate(graph: Graph, changes: Changes) -> list[Violation]:
    return [Violation(n.id + ".title", "title_required", "Title is blank",
                      "set a nonempty title")
            for n in graph.nodes("APP.item") if not n["title"].strip()]
```

Rules see the complete candidate, with changes.created, changes.changed and
changes.deleted as sets of node ids. Return [] to accept. A violation, exception,
or deadline refuses the commit and leaves the graph unchanged. Undo and redo
restore earlier snapshots without rerunning rules. rules.py reloads hot, as do
types, operations, checks and guides. `cardo APP status` reports reload failures.

See `cardo help checks` for per-value predicates and `cardo help types` for
type declarations and metadata.
"#;
    std::fs::write(
        path.join(format!("guides/{name}-start.md")),
        guide.replace("APP", name).replace(
            "DEFAULT_ROOT",
            &cardo_app::args::default_root().display().to_string(),
        ),
    )
}
