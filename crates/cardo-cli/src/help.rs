//! `cardo help`: the base card, the authoring topics, and search over them and
//! every live kernel's discovery (`docs/cardo-lattice-v1.md` §6.3).
use crate::args::Words;
use crate::out::{self, Fail};
use crate::registry;
use cardo_client::Address;
use cardo_client::cli::Session;
use cardo_runtime::wire3::card;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

pub fn help(root: &Path, words: &[String]) -> Result<(), Fail> {
    match words {
        [] => {
            base(false);
            Ok(())
        }
        [verb] if verb == "search" => Err(Fail::missing("WORDS", "help search needs WORDS")),
        [topic] if crate::author::print(topic) => Ok(()),
        [verb, terms @ ..] if verb == "search" && !terms.is_empty() => search(root, terms),
        [verb] if crate::surface::mount_names().any(|name| name == verb) => {
            crate::surface::show_mount_help("<mount>", verb);
            Ok(())
        }
        [topic] => Err(Fail::bad(
            topic,
            format!(
                "help has no topic {topic:?}; its topics are {}. A kernel's own guides: cardo <kernel> help lists them, cardo <kernel> help NAME reads one; cardo help search WORDS searches both",
                crate::author::TOPICS.join(", ")
            ),
        )),
        [_, extra, ..] => Err(Fail::extra(extra, "help takes [TOPIC | search WORDS]")),
    }
}

pub fn base(force_json: bool) {
    let mut card = card::base().to_json();
    // The wire's card is for every client; how the CLI calls is added here.
    let text = card["text"].as_str().unwrap_or_default().replacen(
        "\naddress ",
        "\ncall     cardo <mount> op NAME 'ARGS-JSON' --fence TOKEN calls any operation; a read needs no --fence. cardo <mount> describe NAME prints the exact command.\naddress ",
        1,
    );
    card["tokens"] = json!(card::estimate_tokens(&text));
    card["text"] = json!(format!(
        "{}\n{}\nNames no kernel or module may have (commands, verbs, and words kept for later): {}",
        text,
        crate::dirs::ONCE_HELP,
        cardo_app::RESERVED_NAMES.join(", "),
    ));
    let help = json!({"card": card});
    if force_json {
        out::line(&help);
    } else {
        out::print(&help);
    }
}

pub fn card(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("card", words, &[], &[])?;
    let module = match words.positional.as_slice() {
        [] => None,
        [module] => Some(module.clone()),
        _ => {
            words.exactly("card", &["[MODULE]"])?;
            None
        }
    };
    let mut result = cardo_client::cli::session_card(s, module.as_deref())?.into_json();
    crate::call::on_card(s, &mut result, module.as_deref())?;
    out::print(&result);
    Ok(())
}

fn index_error(error: impl std::fmt::Display) -> Fail {
    out::refused(
        "help_index_failed",
        "help search",
        &error.to_string(),
        "check permissions and free space under <root>/run/cardo, then search again",
    )
}

fn search(root: &Path, terms: &[String]) -> Result<(), Fail> {
    // Quote each word as an FTS literal, never as an FTS operator or SQL.
    let words: Vec<&str> = terms.iter().flat_map(|t| t.split_whitespace()).collect();
    if words.is_empty() {
        return Err(Fail::bad(
            terms.join(" "),
            "help search needs non-blank WORDS",
        ));
    }
    let query = words
        .iter()
        .map(|w| format!("\"{}\"", w.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" AND ");
    let dir = root.join("run/cardo");
    std::fs::create_dir_all(&dir).map_err(index_error)?;
    let mut db = Connection::open(dir.join("help.sqlite3")).map_err(index_error)?;
    db.busy_timeout(Duration::from_secs(30))
        .map_err(index_error)?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS generations (
        scope TEXT PRIMARY KEY, incarnation TEXT NOT NULL, generation TEXT NOT NULL);
        CREATE VIRTUAL TABLE IF NOT EXISTS help_docs USING fts5(
            scope UNINDEXED, kind UNINDEXED, name, body, tokenize='unicode61');",
    )
    .map_err(index_error)?;
    // Serialize refreshes so concurrent searches cannot overwrite a newer
    // index with an older snapshot. Each scope is replaced atomically.
    let tx = db
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(index_error)?;
    tx.execute("DELETE FROM help_docs WHERE scope = ''", [])
        .map_err(index_error)?;
    tx.execute(
        "INSERT INTO help_docs VALUES ('', 'base', 'cardo', ?1)",
        [card::base().text],
    )
    .map_err(index_error)?;
    for topic in crate::author::TOPICS {
        tx.execute(
            "INSERT INTO help_docs VALUES ('', 'builtin', ?1, ?2)",
            params![topic, crate::author::topic(topic).expect("built-in topic")],
        )
        .map_err(index_error)?;
    }
    let mut live = BTreeSet::new();
    let mut errors = Vec::new();
    for entry in registry::list(root).into_iter().filter(|e| e.live) {
        let result = (|| -> Result<(), Fail> {
            let addr = Address::parse(&entry.mount)?;
            let mut s = Session::open(root, &addr)?;
            let listed = s.read("owner.list", json!({}), None)?.result;
            let app_scope = s.at(None);
            tx.execute_batch("SAVEPOINT refresh_app_scope")
                .map_err(index_error)?;
            match refresh(&tx, &mut s, None, &app_scope) {
                Ok(()) => {
                    tx.execute_batch("RELEASE refresh_app_scope")
                        .map_err(index_error)?;
                    live.insert(app_scope);
                }
                Err(Fail::Refused(error)) if error["code"] == "owner_required" => {
                    tx.execute_batch("ROLLBACK TO refresh_app_scope; RELEASE refresh_app_scope")
                        .map_err(index_error)?;
                }
                Err(error) => {
                    tx.execute_batch("ROLLBACK TO refresh_app_scope; RELEASE refresh_app_scope")
                        .map_err(index_error)?;
                    errors.push(json!({"address":app_scope,"error":error.error()}));
                }
            }
            for owner in listed["owners"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|o| o["name"].as_str())
            {
                let scope = s.at(Some(owner));
                tx.execute_batch("SAVEPOINT refresh_scope")
                    .map_err(index_error)?;
                let updated = refresh(&tx, &mut s, Some(owner), &scope);
                match updated {
                    Ok(()) => {
                        tx.execute_batch("RELEASE refresh_scope")
                            .map_err(index_error)?;
                        live.insert(scope);
                    }
                    Err(error) => {
                        tx.execute_batch("ROLLBACK TO refresh_scope; RELEASE refresh_scope")
                            .map_err(index_error)?;
                        errors.push(json!({"address": scope, "error": error.error()}))
                    }
                }
            }
            Ok(())
        })();
        if let Err(error) = result {
            errors.push(json!({"mount": entry.mount, "error": error.error()}));
        }
    }
    let scopes = {
        let mut stmt = tx
            .prepare("SELECT scope FROM generations")
            .map_err(index_error)?;
        stmt.query_map([], |r| r.get::<_, String>(0))
            .map_err(index_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(index_error)?
    };
    for scope in scopes.iter().filter(|scope| !live.contains(*scope)) {
        tx.execute("DELETE FROM help_docs WHERE scope = ?1", [scope])
            .map_err(index_error)?;
        tx.execute("DELETE FROM generations WHERE scope = ?1", [scope])
            .map_err(index_error)?;
    }
    tx.commit().map_err(index_error)?;
    // cardo's own topics first, then the kernels' guides, then their live
    // declarations; within each, by relevance. A kernel's default owner is
    // indexed under the kernel and under kernel@owner: an entry is listed
    // once, under the shorter address.
    let mut stmt = db
        .prepare(
            "SELECT scope, kind, name, snippet(help_docs, 3, '[', ']', ' … ', 32), body
        FROM help_docs WHERE help_docs MATCH ?1
        ORDER BY CASE WHEN scope = '' THEN 0 WHEN kind = 'guide' THEN 1 ELSE 2 END,
            bm25(help_docs), length(scope), scope, kind, name LIMIT 400",
        )
        .map_err(index_error)?;
    let rows = stmt
        .query_map([query], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })
        .map_err(index_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(index_error)?;
    let mut seen = BTreeSet::new();
    let hits: Vec<Value> = rows
        .into_iter()
        .filter(|(scope, kind, name, _, body)| {
            let kernel = scope.split('@').next().unwrap_or(scope).to_owned();
            seen.insert((kernel, kind.clone(), name.clone(), body.clone()))
        })
        .take(100)
        .map(|(scope, kind, name, snippet, _)| {
            let from = match (scope.as_str(), kind.as_str()) {
                ("", _) => "topic".to_owned(),
                (_, "guide") => format!("guide of {scope}"),
                _ => format!("{} of {scope}", singular(&kind)),
            };
            let (kind, address) = if scope.is_empty() {
                ("topic".to_owned(), "cardo".to_owned())
            } else {
                (kind, scope)
            };
            json!({"from": from, "address": address, "kind": kind, "name": name,
                "snippet": snippet})
        })
        .collect();
    out::print(&json!({"query": terms.join(" "), "matches": hits, "errors": errors}));
    Ok(())
}

/// A discovery family's one member: `operations` → `operation`.
fn singular(family: &str) -> String {
    match family {
        "hierarchies" => "hierarchy".into(),
        family => family.strip_suffix('s').unwrap_or(family).replace('_', " "),
    }
}

fn refresh(db: &Connection, s: &mut Session, owner: Option<&str>, scope: &str) -> Result<(), Fail> {
    let incarnation = match owner {
        Some(owner) => {
            s.read("resync", json!({}), Some(owner))?.result["host_incarnation"].to_string()
        }
        None => json!({"pid":s.entry.pid,"started_at":s.entry.raw["started_at"]}).to_string(),
    };
    let cached: Option<(String, String)> = db
        .query_row(
            "SELECT incarnation, generation FROM generations WHERE scope = ?1",
            [scope],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(index_error)?;
    if let Some((old_incarnation, generation)) = cached
        && incarnation == old_incarnation
    {
        let generation: u64 = generation.parse().map_err(index_error)?;
        let delta = s
            .read("registry.discover", json!({"since": generation}), owner)?
            .result;
        if delta["generation"].as_u64() == Some(generation) {
            return Ok(());
        }
    }
    // Fetch the whole scope before changing its index. A concurrent reload
    // cannot mix guide bodies from different generations into the cache.
    let catalog = s.read("registry.discover", json!({}), owner)?.result;
    let generation = catalog["generation"]
        .as_u64()
        .ok_or_else(|| index_error("discovery omitted generation"))?;
    let card = s
        .read("registry.discover", json!({"card": true}), owner)?
        .result;
    let mut docs = Vec::new();
    for family in [
        "providers",
        "operations",
        "node_types",
        "node_families",
        "hierarchies",
        "edit_kinds",
        "errors",
        "sources",
        "subscriptions",
    ] {
        for item in catalog[family].as_array().into_iter().flatten() {
            let name = item["name"]
                .as_str()
                .or_else(|| item["code"].as_str())
                .unwrap_or(family);
            docs.push((family.to_owned(), name.to_owned(), item.to_string()));
        }
    }
    // Requires the protocol 3 guide enumeration accompanying cards. Refuse
    // rather than cache an incomplete index when talking to an older host.
    let guides = card["guides"].as_array().ok_or_else(|| {
        out::refused(
            "help_guides_unavailable",
            "guides",
            "the kernel does not enumerate guides",
            "rebuild the kernel with protocol 3 guide enumeration, then search again",
        )
    })?;
    for guide in guides {
        let name = guide["name"]
            .as_str()
            .ok_or_else(|| index_error("guide omitted name"))?;
        let got = s
            .read("registry.discover", json!({"guide": name}), owner)?
            .result;
        if got["generation"].as_u64() != Some(generation) {
            return Err(index_error("registry moved during search; search again"));
        }
        docs.push((
            "guide".into(),
            name.to_owned(),
            got["guide"]["text"].as_str().unwrap_or_default().to_owned(),
        ));
    }
    if card["generation"].as_u64() != Some(generation) {
        return Err(index_error("registry moved during search; search again"));
    }
    db.execute("DELETE FROM help_docs WHERE scope = ?1", [scope])
        .map_err(index_error)?;
    for (kind, name, body) in docs {
        db.execute(
            "INSERT INTO help_docs VALUES (?1, ?2, ?3, ?4)",
            params![scope, kind, name, body],
        )
        .map_err(index_error)?;
    }
    db.execute(
        "INSERT OR REPLACE INTO generations VALUES (?1, ?2, ?3)",
        params![scope, incarnation, generation.to_string()],
    )
    .map_err(index_error)?;
    Ok(())
}

/// The owner's guide list, or one guide's full text.
pub fn guides(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let owner = s.addr.owner.clone();
    let args = match words {
        [] => json!({"card": true}),
        [topic] => json!({"guide": topic}),
        [_, extra, ..] => return Err(Fail::extra(extra, "help takes [TOPIC]")),
    };
    let result = match s.read("registry.discover", args, owner.as_deref()) {
        Ok(reply) => reply.result,
        // `help query` asks about the verb when the kernel has no such guide.
        Err(cardo_client::Failure::Refused(error))
            if error.code() == "unknown_declaration"
                && crate::surface::mount_names().any(|name| words == [name]) =>
        {
            let address = s.at(owner.as_deref());
            crate::surface::show_mount_help(&address, &words[0]);
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    if words.is_empty() {
        out::print(&json!({"guides": result["guides"], "generation": result["generation"]}));
    } else {
        out::print(&result);
    }
    Ok(())
}
