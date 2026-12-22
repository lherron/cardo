//! A reference kernel that serves the window layout of the `ui-domain` crate.
//!
//! You would not depend on this crate. Read it to see how little a kernel's
//! `main` has to say, or run it to have a small kernel to try a client on. A
//! viewer can also run it to keep its layout.
//!
//! ```sh
//! export CARDO_ROOT="$(mktemp -d)"
//! cardo-ui &                  # prints one line when it is ready
//! cardo cardo-ui card         # what it offers, from its own discovery
//! cardo cardo-ui stop
//! ```
//!
//! It is an `App` (`docs/cardo-app-guide.md`) with the provider, rules and
//! handler from `ui-domain`, and one graph, `ui`. Each commit is saved to
//! `<root>/state/cardo-ui/<instance>/graphs/` before it is acknowledged, so a
//! killed kernel starts again at its last commit. `cardo-app` does the rest:
//! arguments, lock, registry record, log and an orderly stop. The arguments are
//! `--socket PATH`, `--root DIR` and `--instance NAME`.

use cardo_app::{App, Exit, GraphSpec, Limits};
use cardo_core::Format;
use std::time::Duration;
use ui_domain::{GRAPH, UiRules, bindings, contribution, decode_edits};

fn main() -> Exit {
    cardo_runtime::declare_component("cardo-ui").expect("declare component");
    App::new("cardo-ui")
        .rules(|| UiRules, decode_edits)
        .provider(&contribution())
        .handlers(bindings())
        .graph(GraphSpec::new(GRAPH, Format::new("ui", 1)))
        .owner_name("ui")
        .limits(Limits {
            // cardo-ui has no Python programs of its own. This bounds a call
            // into a module loaded while it runs.
            worker_call: Duration::from_millis(500),
            ..Limits::default()
        })
        .run()
}
