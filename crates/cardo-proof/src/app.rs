//! `cardo-proof serve --protocol 3 [--routed [--no-default]] [--ledger PATH
//! [--subscriptions | --clock FILE]]` with the standard arguments
//! (`--socket`, `--root`, `--instance`): the reference host as an `App`
//! (`docs/cardo-app-guide.md`), on protocol 3 only.
//!
//! The composition is `serve.rs`'s, through cardo-app's openings: the
//! nonvisual rules and handlers, the `nvext` and `nvingest` workers and the
//! terminal attacher on the owner (`compose`, `attacher`), the ledger as a
//! ledger source, and its cursored consumers as a service. It loads
//! directories at run time (`kernel.load`) on the proof driver's pin. `--routed` is
//! the routed fixture (`ProofRouter`) through the `owners` opening. The
//! single owner is named `proof`; the routed owners `a` and `b`.

use crate::serve::{ProofRouter, declarations, workers};
use crate::{CALL_TIMEOUT, ledger, seats, terminal};
use cardo_app::{App, Context, Exit, Failure, Limits, Service};
use cardo_core::Format;
use cardo_store::subscribe::{CursoredHandle, SubscriptionRegistry};
use nonvisual_domain::{NonvisualRules, bindings, contribution, decode_edits};
use std::path::PathBuf;

const USAGE: &str =
    "serve --protocol 3 [--routed [--no-default]] [--ledger PATH [--subscriptions | --clock FILE]]";

#[derive(Default)]
struct Options {
    routed: bool,
    no_default: bool,
    ledger: Option<PathBuf>,
    subscriptions: bool,
    clock: Option<PathBuf>,
}

fn parse(rest: &[String]) -> Result<Options, String> {
    let mut words = rest.iter().map(String::as_str);
    if words.next() != Some("serve") {
        return Err("the command is serve".into());
    }
    let mut options = Options::default();
    while let Some(word) = words.next() {
        let mut value = |flag: &str| {
            words
                .next()
                .map(PathBuf::from)
                .ok_or_else(|| format!("{flag} takes a value"))
        };
        match word {
            "--protocol" => {
                if value("--protocol")?.as_os_str() != "3" {
                    return Err("an App serves protocol 3 only".into());
                }
            }
            "--routed" => options.routed = true,
            "--no-default" => options.no_default = true,
            "--ledger" => options.ledger = Some(value("--ledger")?),
            "--subscriptions" => options.subscriptions = true,
            "--clock" => options.clock = Some(value("--clock")?),
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    if options.no_default && !options.routed {
        return Err("--no-default needs --routed".into());
    }
    if options.routed && options.ledger.is_some() {
        return Err("--routed takes no --ledger".into());
    }
    if (options.subscriptions || options.clock.is_some()) && options.ledger.is_none() {
        return Err("--subscriptions and --clock need --ledger".into());
    }
    Ok(options)
}

pub fn serve() -> Exit {
    let (app, options) = App::with_arguments("cardo-proof", USAGE, parse);
    let worker_dir = workers(&app.paths().socket);
    if options.routed {
        let default = !options.no_default;
        return app
            .owners(move |control| {
                let root = control
                    .graphs_directory("a")
                    .parent()
                    .and_then(|p| p.parent())
                    .map(PathBuf::from);
                ProofRouter::new_managed(
                    worker_dir,
                    default,
                    true,
                    move |name| control.retire(name),
                    root,
                )
            })
            .run();
    }
    let sources = options
        .ledger
        .as_deref()
        .map(ledger::sources)
        .unwrap_or_default();
    let registry = options.subscriptions.then(SubscriptionRegistry::new);
    let clock = options
        .clock
        .clone()
        .map_or_else(cardo_runtime::clock::system, seats::file_clock);
    let mut app = app
        .rules(|| NonvisualRules, decode_edits)
        .format(Format::new("nonvisual", 1))
        // `cardo cardo-proof load DIR` (design §3.8): directories' handler
        // processes start from the proof driver's own pin.
        .python(crate::programs::pin())
        .owner_name("proof")
        .clock(clock.clone())
        .limits(Limits {
            worker_call: CALL_TIMEOUT,
            ..Limits::default()
        })
        .handlers(bindings())
        .attacher(terminal::TYPE, terminal::attach)
        .ledger_sources(sources)
        .provider(&contribution());
    for declarations in declarations(true) {
        app = app.provider_json(declarations);
    }
    let seat_model = options.ledger.clone();
    let owner_registry = registry.clone();
    app = app.compose(move |adapter| {
        crate::workers(adapter, &worker_dir, true);
        if let Some(path) = &seat_model {
            seats::register(adapter, path, clock);
        }
        if let Some(registry) = owner_registry {
            adapter.subscriptions(registry);
        }
    });
    if options.ledger.is_some() {
        app = app.provider_json(seats::declarations());
    }
    if let (Some(ledger), Some(registry)) = (options.ledger, registry) {
        app = app.service(Consumers {
            ledger,
            registry,
            handles: Vec::new(),
        });
    }
    app.run()
}

/// The ledger's cursored consumers (`proof.mirror`, `proof.stall`) and
/// `proof.cause`, which commits through the kernel client.
struct Consumers {
    ledger: PathBuf,
    registry: SubscriptionRegistry,
    handles: Vec<CursoredHandle>,
}

impl Service for Consumers {
    fn name(&self) -> String {
        "ledger-consumers".into()
    }

    fn start(&mut self, ctx: &Context) -> Result<(), Failure> {
        let client = ctx.client().cloned().ok_or_else(|| {
            Failure::new(
                "no_owner",
                "the consumers need the kernel's owner",
                "serve without --routed",
            )
        })?;
        self.handles = ledger::subscribe(&self.ledger, &self.registry);
        self.handles.push(ledger::subscribe_cause(
            &self.ledger,
            &self.registry,
            client,
        ));
        Ok(())
    }

    fn stop(&mut self) {
        // Dropping a handle stops its consumer.
        self.handles.clear();
    }
}
