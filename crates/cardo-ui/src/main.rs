//! `cardo-ui [--socket PATH] [--root DIR] [--instance NAME]`: the reference
//! app for the `ui` domain, on protocol 3 of the cardo wire
//! (`docs/cardo-wire-v3.md`).
//!
//! It is an `App` (`docs/cardo-app-guide.md`) that fills three openings:
//! the `ui` rules, their `ui.apply_batch` handler and the graph `ui`,
//! opened per commit from `<root>/state/cardo-ui/<instance>/graphs/` and
//! restored when its file exists, so a SIGKILLed instance restarts at its
//! last committed revision under a new session. Everything else is
//! cardo-app's: the lock (a second start exits 75), the registry record,
//! the log, `kernel.status`, `kernel.health`, `kernel.stop` and the
//! ordered shutdown. Its one owner is named `ui`.
//!
//! Protocol 2 is served by `cardo-ui-p2` (`src/bin/cardo-ui-p2.rs`) until it is retired.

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
            // No workers; the bound cardo-ui has always used.
            worker_call: Duration::from_millis(500),
            ..Limits::default()
        })
        .run()
}
