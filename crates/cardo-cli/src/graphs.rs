//! Copy a complete saved graph while both ends are closed, including feed
//! checkpoint nodes. No kernel needs to be running.
use crate::{
    address::Address,
    out::{self, Fail, refusal},
    registry,
    session::Session,
};
use cardo_app::args::{Args, Paths};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

fn component(name: &str) -> Result<(), Fail> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(Fail::Usage(format!("invalid path component {name:?}")));
    }
    Ok(())
}

fn location(root: &Path, addr: &Address, graph: &str) -> Result<PathBuf, Fail> {
    component(addr.app())?;
    if let Some(instance) = addr.instance() {
        component(instance)?;
    }
    if let Some(owner) = &addr.owner {
        component(owner)?;
    }
    let paths = Paths::new(
        addr.app(),
        &Args {
            root: Some(root.into()),
            instance: addr.instance().map(str::to_owned),
            ..Args::default()
        },
    );
    let layout = cardo_app::graph_layout::read(&paths.state);
    let entry = registry::read(root, &addr.mount);
    let mut directory = None;
    let mut single = false;
    if entry.as_ref().is_some_and(|e| e.live) {
        let mut session = Session::open(root, addr)?;
        let inventory = session.read("owner.list", json!({}), None)?.result;
        let owners = inventory["owners"].as_array().cloned().unwrap_or_default();
        single = owners.len() == 1;
        let owner = match &addr.owner {
            Some(owner) if !owners.iter().any(|o| o["name"] == *owner) => {
                return Err(Fail::Refused(refusal(
                    "owner_unknown",
                    "owner",
                    &format!("{} has no owner {owner}", addr.mount),
                    "name an owner from owner.list",
                )));
            }
            Some(owner) => Some(owner.clone()),
            None if single => owners[0]["name"].as_str().map(str::to_owned),
            None => {
                return Err(Fail::Refused(refusal(
                    "owner_required",
                    "owner",
                    "a multi-owner graph move names @owner",
                    "name an owner from owner.list",
                )));
            }
        };
        let state = session.read("resync", json!({}), owner.as_deref())?.result;
        if state["graphs"].get(graph).is_some() {
            return Err(Fail::Refused(refusal(
                "graph_open",
                "graph",
                &format!("{}/{} is open", addr.mount, graph),
                "unload its directory or close the graph before moving it",
            )));
        }
        directory = cardo_app::graph_layout::read(&paths.state).and_then(|layout| {
            owner
                .as_deref()
                .and_then(|owner| layout["owners"][owner].as_str().map(PathBuf::from))
        });
    } else if let Some(entry) = &entry {
        let locations = entry.raw["graph_locations"].as_object();
        single = locations.is_some_and(|locations| locations.len() == 1);
        if let Some(owner) = &addr.owner {
            if single && locations.is_some_and(|locations| !locations.contains_key(owner)) {
                return Err(Fail::Refused(refusal(
                    "owner_unknown",
                    "owner",
                    &format!("{} has no owner {owner}", addr.mount),
                    "name the recorded owner",
                )));
            }
            if let Some(path) = locations
                .and_then(|locations| locations.get(owner))
                .and_then(Value::as_str)
            {
                let recorded = PathBuf::from(path);
                let standard = if single {
                    paths.graphs.clone()
                } else {
                    paths.state.join("owners").join(owner).join("graphs")
                };
                if recorded != standard {
                    return Err(Fail::Refused(refusal(
                        "graph_location_unknown",
                        "owner",
                        "this offline owner used a custom graph directory",
                        "start the kernel, or use the default owner layout",
                    )));
                }
                directory = Some(recorded);
            }
        }
    }
    if directory.is_none()
        && let Some(layout) = layout
    {
        single = layout["single"].as_bool().unwrap_or(false);
        let known = cardo_app::graph_layout::owners(&layout);
        let selected = addr
            .owner
            .as_ref()
            .or_else(|| single.then(|| known.keys().next()).flatten());
        if let Some(owner) = selected {
            if single && !known.contains_key(owner) {
                return Err(Fail::Refused(refusal(
                    "owner_unknown",
                    "owner",
                    "the offline single-owner app has no such owner",
                    "name its recorded owner",
                )));
            }
            if let Some(recorded) = known.get(owner) {
                let standard = if single {
                    paths.graphs.clone()
                } else {
                    paths.state.join("owners").join(owner).join("graphs")
                };
                if *recorded != standard {
                    return Err(Fail::Refused(refusal(
                        "graph_location_unknown",
                        "owner",
                        "this offline owner used a custom graph directory",
                        "start the kernel, or use the default owner layout",
                    )));
                }
                directory = Some(recorded.clone());
            }
        }
    }
    let directory = directory.unwrap_or_else(|| match (&addr.owner, single) {
        (Some(owner), false) => paths.state.join("owners").join(owner).join("graphs"),
        _ => paths.graphs,
    });
    Ok(directory.join(format!("{graph}.doms.json")))
}

pub fn run(root: &Path, words: &[String]) -> Result<(), Fail> {
    let [verb, from, to] = words else {
        return Err(Fail::Usage(
            "graphs move FROM[@OWNER]/GRAPH TO[@OWNER]".into(),
        ));
    };
    if verb != "move" {
        return Err(Fail::Usage(
            "graphs move FROM[@OWNER]/GRAPH TO[@OWNER]".into(),
        ));
    }
    let from = Address::parse(from)?;
    let to = Address::parse(to)?;
    let graph = from
        .graph
        .as_deref()
        .ok_or_else(|| Fail::Usage("the source needs /GRAPH".into()))?;
    component(graph)?;
    if to.graph.is_some() {
        return Err(Fail::Usage(
            "the destination is a mount, without /GRAPH".into(),
        ));
    }
    let source = location(root, &from, graph)?;
    let destination = location(root, &to, graph)?;
    if source == destination {
        return Err(Fail::Usage(
            "source and destination are the same graph file".into(),
        ));
    }
    // Ordered locks prevent a graph opening while the copy is made.
    let mut paths = [&source, &destination];
    paths.sort();
    let _locks = paths
        .into_iter()
        .map(|path| {
            cardo_core::persist::lock_graph_file(path).map_err(|e| {
                Fail::Refused(refusal(
                    "graph_open",
                    "graph",
                    &format!("{}: {e}", path.display()),
                    "close the graph at both mounts",
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    // Recheck live inventory after taking both file locks.
    location(root, &from, graph)?;
    location(root, &to, graph)?;
    let bytes = std::fs::read(&source).map_err(|e| {
        Fail::Refused(refusal(
            "graph_missing",
            "graph",
            &format!("{}: {e}", source.display()),
            "save the source graph first",
        ))
    })?;
    // Refuse overwrites; write a complete temporary then publish atomically
    // with a hard link, which fails if another destination already exists.
    let temporary = destination.with_extension(format!("{}.tmp", std::process::id()));
    let write = (|| -> std::io::Result<()> {
        cardo_core::persist::write_durable(&temporary, &bytes)?;
        std::fs::hard_link(&temporary, &destination)?;
        std::fs::File::open(destination.parent().expect("graph directory"))?.sync_all()
    })();
    let _ = std::fs::remove_file(&temporary);
    write.map_err(|e| {
        Fail::Refused(refusal(
            "graph_move_failed",
            "graph",
            &e.to_string(),
            "choose an empty destination and check directory permissions",
        ))
    })?;
    out::print(
        &json!({"ok": true, "graph": graph, "source": source, "destination": destination, "bytes": bytes.len()}),
    );
    Ok(())
}
