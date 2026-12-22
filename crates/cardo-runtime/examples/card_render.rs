//! Test-only: renders a card from a discovery read on stdin, so the discovery
//! of a kernel built on another cardo version can be shown through this card
//! code.
//!
//! `card_render OWNER [MODULE] < discovery.json`, where the JSON is a whole
//! `registry.discover` result with optional `guides` (`{name, provider,
//! text}`) and `graphs` beside it. Prints the card's JSON.
use cardo_runtime::wire3::card;
use serde_json::Value;
use std::io::Read;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let owner = args.first().map_or("", String::as_str);
    let mut input = String::new();
    std::io::stdin()
        .read_to_string(&mut input)
        .expect("discovery on stdin");
    let catalog: Value = serde_json::from_str(&input).expect("discovery JSON");
    let guides: Vec<Value> = catalog["guides"].as_array().cloned().unwrap_or_default();
    let graphs: Vec<String> = catalog["graphs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|graph| graph.as_str().map(str::to_owned))
        .collect();
    let card = match args.get(1) {
        Some(module) => {
            card::module(owner, &catalog, &graphs, &guides, module).unwrap_or_else(|| {
                panic!("no module {module}; modules: {:?}", card::modules(&catalog))
            })
        }
        None => card::owner(owner, &catalog, &graphs, &guides),
    };
    println!("{}", card.to_json());
}
