//! The card (design `cardo-lattice-v1.md` §6.3, wire v3 §4.2): the compact
//! description of one owner that an operator loads to operate a kernel, and
//! the base card that says, once, everything that is the same in every kernel.
//!
//! Both are generated from protocol 3 discovery, never written by hand. An
//! owner's card has one line per declared type, operation and guide, and one
//! line of its own error codes; built-ins are on the base card and base
//! errors are exposed separately by offline help. A card is measured with [`estimate_tokens`] against its budget
//! ([`owner_budget`], [`BASE_BUDGET`]); one over budget is served with each
//! description cut to its first sentence, and its first line says so.
//!
//! [`base`] builds the base card in process, from the base provider's
//! discovery, so the `cardo` binary prints it with no kernel running.

use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The base card's budget, in estimated tokens.
pub const BASE_BUDGET: usize = 1500;

/// An owner card's budget: 40 tokens per declared operation and type, plus 100.
pub fn owner_budget(operations: usize, types: usize) -> usize {
    40 * (operations + types) + 100
}

/// A generated card and its measure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Card {
    pub text: String,
    /// [`estimate_tokens`] of `text`.
    pub tokens: usize,
    pub budget: usize,
    /// Whether descriptions were cut to their first sentence to fit.
    pub cut: bool,
}

impl Card {
    pub fn to_json(&self) -> Value {
        json!({"text": self.text, "tokens": self.tokens, "budget": self.budget, "cut": self.cut})
    }
}

/// An estimate of the tokens a model reads for `text`, with no tokenizer: a
/// word (a run of letters and `_`) counts one per six characters (rounded
/// up), a run of digits one per three, and every other visible character
/// one. Whitespace is free. It errs high on punctuation-dense text, which is
/// the safe side of a budget.
pub fn estimate_tokens(text: &str) -> usize {
    let mut tokens = 0;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        let word = |c: char| c.is_alphabetic() || c == '_';
        let (per, alphabetic): (usize, bool) = if word(c) {
            (6, true)
        } else if c.is_ascii_digit() {
            (3, false)
        } else {
            tokens += 1;
            continue;
        };
        let mut run: usize = 1;
        while let Some(&next) = chars.peek() {
            let same = if alphabetic {
                word(next)
            } else {
                next.is_ascii_digit()
            };
            if !same {
                break;
            }
            run += 1;
            chars.next();
        }
        tokens += run.div_ceil(per);
    }
    tokens
}

/// The first sentence of `text`: up to and including the first `.`, `!` or
/// `?` that ends the text or is followed by whitespace.
pub fn first_sentence(text: &str) -> &str {
    let text = text.trim();
    let bytes = text.as_bytes();
    for (index, c) in text.char_indices() {
        if matches!(c, '.' | '!' | '?')
            && bytes
                .get(index + 1)
                .is_none_or(|next| next.is_ascii_whitespace())
        {
            return &text[..=index];
        }
    }
    text
}

/// A schema's top-level fields as a signature: required fields bare,
/// optional ones with `?`, a declared default as `=value`.
fn signature(schema: &Value) -> String {
    let Some(fields) = schema.get("fields").and_then(Value::as_object) else {
        return String::new();
    };
    let required: Vec<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|names| names.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let mut parts: Vec<String> = Vec::new();
    // Required first, each group in declaration (key) order.
    for want_required in [true, false] {
        for (name, field) in fields {
            if required.contains(&name.as_str()) != want_required {
                continue;
            }
            let mut part = name.clone();
            if !want_required {
                part.push('?');
            }
            if let Some(default) = field.get("default") {
                part.push('=');
                part.push_str(&default.to_string());
            }
            parts.push(part);
        }
    }
    parts.join(", ")
}

/// How far a card is cut to fit its budget. Each level is tried in order
/// and the first that fits is served.
#[derive(Clone, Copy, PartialEq)]
enum Cut {
    /// Everything as declared.
    None,
    /// Each description cut to its first sentence.
    Sentences,
    /// One name per line with a count of its fields and no description, so
    /// a catalogue of any width fits; `describe NAME` shows one in full.
    Names,
}

fn describe(text: &str, cut: Cut) -> String {
    let text = text.trim();
    match cut {
        Cut::None => text.to_owned(),
        Cut::Sentences => first_sentence(text).to_owned(),
        Cut::Names => String::new(),
    }
}

/// A schema's signature at a cut: its fields, or only how many at `Names`.
fn signature_at(schema: &Value, noun: &str, cut: Cut) -> String {
    if cut != Cut::Names {
        return signature(schema);
    }
    match schema
        .get("fields")
        .and_then(Value::as_object)
        .map_or(0, |f| f.len())
    {
        0 => String::new(),
        1 => format!("1 {noun}"),
        n => format!("{n} {noun}s"),
    }
}

/// One section: its label in a fixed column on the first line only.
fn section(out: &mut Vec<String>, label: &str, lines: Vec<String>) {
    for (index, line) in lines.into_iter().enumerate() {
        let head = if index == 0 { label } else { "" };
        out.push(format!("{head:<10} {line}").trim_end().to_owned());
    }
}

fn operation_line(op: &Value, cut: Cut) -> String {
    let name = op["name"].as_str().unwrap_or("");
    let mut tags = vec![op["effect"].as_str().unwrap_or("write").to_owned()];
    if op["kind"] == "ingest" {
        tags.push("ingest".into());
    }
    if op["fences_on"] == "none" {
        tags.push("no graph".into());
    }
    if op["holds"] == true {
        tags.push("holds".into());
    }
    let examples = op["examples"].as_array().map_or(0, Vec::len);
    if examples > 0 {
        tags.push(format!(
            "{examples} example{}",
            if examples == 1 { "" } else { "s" }
        ));
    }
    let description = describe(op["description"].as_str().unwrap_or(""), cut);
    format!(
        "{name}({}) {}  {description}",
        signature_at(&op["input"], "argument", cut),
        tags.join(", ")
    )
    .trim_end()
    .to_owned()
}

/// Declared address fields, including addresses nested in containers.
pub fn address_fields(schema: &Value) -> Vec<Value> {
    fn walk(schema: &Value, path: String, out: &mut Vec<Value>) {
        match schema["kind"].as_str() {
            Some("address") => out.push(json!({"field":path,"type":schema["type"]})),
            Some("object") => {
                for (key, child) in schema["fields"].as_object().into_iter().flatten() {
                    walk(
                        child,
                        if path.is_empty() {
                            key.clone()
                        } else {
                            format!("{path}.{key}")
                        },
                        out,
                    );
                }
            }
            Some("array") => walk(&schema["items"], format!("{path}[]"), out),
            Some("map") => walk(&schema["values"], format!("{path}.*"), out),
            Some("reference_or_literal") => {
                walk(&schema["literal"], format!("{path}.literal"), out)
            }
            _ => (),
        }
    }
    let mut out = Vec::new();
    walk(schema, String::new(), &mut out);
    out
}

fn type_line(node_type: &Value, cut: Cut) -> String {
    let name = node_type["name"].as_str().unwrap_or("");
    let mut line = format!(
        "{name}({})",
        signature_at(&node_type["payload"], "field", cut)
    );
    if cut == Cut::Names {
        return line;
    }
    for address in address_fields(&node_type["payload"]) {
        line.push_str(&format!(
            " {name}.{} -> address({})",
            address["field"].as_str().unwrap_or(""),
            address["type"].as_str().unwrap_or("*")
        ));
    }
    if let Some(key) = node_type["natural_key"]
        .as_array()
        .filter(|key| !key.is_empty())
    {
        let key: Vec<&str> = key.iter().filter_map(Value::as_str).collect();
        line.push_str(&format!(" key: {}", key.join(", ")));
    }
    if let Some(parents) = node_type["parents"]
        .as_object()
        .filter(|parents| !parents.is_empty())
    {
        let under: Vec<String> = parents
            .iter()
            .map(|(hierarchy, targets)| {
                let types: Vec<&str> = targets["types"]
                    .as_array()
                    .map(|types| types.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                format!("{hierarchy}: {}", types.join("|"))
            })
            .collect();
        line.push_str(&format!(" under {}", under.join(", ")));
    }
    if node_type["edits"] == "generic" {
        line.push_str(" generic");
    }
    let description = describe(node_type["description"].as_str().unwrap_or(""), cut);
    format!("{line}  {description}").trim_end().to_owned()
}

/// The first line of a guide's text.
fn guide_summary(text: &str) -> &str {
    text.lines()
        .map(|line| line.trim().trim_start_matches('#').trim())
        .find(|line| !line.is_empty())
        .unwrap_or("")
}

/// Generates the card at the first cut that fits `budget` (design §6.3):
/// as declared, then descriptions cut to first sentences, then names only.
/// A cut card says on its first line how it was cut.
fn fit(budget: usize, render: impl Fn(Cut) -> (String, Vec<String>)) -> Card {
    let join = |head: String, body: Vec<String>| {
        [head]
            .into_iter()
            .chain(body)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"
    };
    let (head, body) = render(Cut::None);
    let text = join(head, body);
    let full = estimate_tokens(&text);
    if full <= budget {
        return Card {
            text,
            tokens: full,
            budget,
            cut: false,
        };
    }
    let mut card = None;
    for (cut, how) in [
        (Cut::Sentences, "cut to first sentences"),
        (Cut::Names, "cut to names, describe NAME shows one in full"),
    ] {
        let (head, body) = render(cut);
        let text = join(format!("{head} · {how}: {full} tokens over {budget}"), body);
        let tokens = estimate_tokens(&text);
        card = Some(Card {
            text,
            tokens,
            budget,
            cut: true,
        });
        if tokens <= budget {
            break;
        }
    }
    card.expect("a cut was rendered")
}

/// An owner's card, from its protocol 3 discovery (`catalog`), its open
/// graphs and its guides (`{name, provider, text}`). Built-ins, base errors
/// and the base provider's types are left to the base card.
pub fn owner(owner: &str, catalog: &Value, graphs: &[String], guides: &[Value]) -> Card {
    let own = |family: &str| -> Vec<&Value> {
        catalog[family]
            .as_array()
            .map(|entries| {
                entries
                    .iter()
                    .filter(|entry| entry["provider"] != "cardo")
                    .collect()
            })
            .unwrap_or_default()
    };
    let operations = own("operations");
    let types = own("node_types");
    let errors = own("errors");
    let providers: Vec<String> = catalog["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|provider| provider["name"] != "cardo")
        .map(|provider| {
            format!(
                "{} {}",
                provider["name"].as_str().unwrap_or(""),
                provider["version"].as_str().unwrap_or("")
            )
        })
        .collect();
    let protocol = &catalog["protocol"];
    let head = format!(
        "{} · {} · protocol {}.{} · generation {} · graphs: {}",
        if providers.is_empty() {
            "(no providers)".to_owned()
        } else {
            providers.join(", ")
        },
        if owner.is_empty() {
            "Kernel".into()
        } else {
            format!("owner {owner}")
        },
        protocol["major"],
        protocol["minor"],
        catalog["generation"],
        if graphs.is_empty() {
            "none open".to_owned()
        } else {
            graphs.join(", ")
        },
    );
    fit(owner_budget(operations.len(), types.len()), |cut| {
        let mut body = Vec::new();
        for provider in catalog["providers"].as_array().into_iter().flatten() {
            let name = provider["name"].as_str().unwrap_or("");
            if name == "cardo" {
                continue;
            }
            let mut hints = Vec::new();
            if provider["metadata"].is_object() {
                hints.push("provider metadata: cardo <mount> op registry.discover");
            }
            if types
                .iter()
                .any(|t| t["provider"] == name && t["metadata"].is_object())
            {
                hints.push("type metadata: cardo <mount> describe <type>");
            }
            if !hints.is_empty() {
                body.push(format!("{name}: metadata exists; {}.", hints.join("; ")));
            }
        }
        section(
            &mut body,
            "types",
            types.iter().map(|t| type_line(t, cut)).collect(),
        );
        section(
            &mut body,
            "operations",
            operations
                .iter()
                .map(|op| operation_line(op, cut))
                .collect(),
        );
        section(
            &mut body,
            "guides",
            guides
                .iter()
                .map(|guide| {
                    let summary = guide_summary(guide["text"].as_str().unwrap_or(""));
                    let summary = describe(summary, cut);
                    let name = guide["name"].as_str().unwrap_or("");
                    if summary.is_empty() {
                        name.to_owned()
                    } else {
                        format!("{name}: {summary}")
                    }
                })
                .collect(),
        );
        if !errors.is_empty() {
            let codes: Vec<&str> = errors.iter().filter_map(|e| e["code"].as_str()).collect();
            section(&mut body, "errors", vec![codes.join(", ")]);
        }
        (head.clone(), body)
    })
}

/// What is the same in every kernel and is not in discovery: addressing,
/// fences, the refusal shape and the CLI's exit codes (design §5.1, §6.2).
const BASE_TEXT: &[&str] = &[
    "address  cardo <mount>[@<owner>][/<graph>] <verb>. @owner when a kernel has several owners and no default; /graph when the owner serves several graphs.",
    "create   cardo new DIR makes a module, handler and guide; cardo check DIR; cardo serve DIR. cardo new --help explains. Optional rules.py checks its graphs.",
    "learn    <mount> card: its types and operations; describe NAME: one in full, with examples; help TOPIC: a guide.",
    "author   cardo help types | cardo help operations | cardo help rules | cardo help checks; cardo help errors lists base refusals.",
    "fences   every read prints a fence and a write presents it (--fence TOKEN); a stale one is refused and nothing changes: read again.",
    "writes   a kernel's operations, or node.* on its generic types; a commit moves the revision by one and answers a receipt.",
    "refusal  {code, message, details: {violations: [{path, rule, message, fix}]}}, printed `code: path: message -- fix: ...`.",
    "exit     0 ok, 1 refused, 2 usage, 3 time bound, 4 script raised, 7 outcome unknown (read before retrying), 75 no live mount.",
];

/// The base card from the base provider's protocol 3 discovery (`catalog`):
/// the fixed text, built-ins grouped by family and one line per base type.
pub fn from_base(catalog: &Value) -> Card {
    let base = |family: &str| -> Vec<&Value> {
        catalog[family]
            .as_array()
            .map(|entries| {
                entries
                    .iter()
                    .filter(|entry| entry["provider"] == "cardo")
                    .collect()
            })
            .unwrap_or_default()
    };
    let protocol = &catalog["protocol"];
    let head = format!(
        "cardo base card · protocol {}.{}",
        protocol["major"], protocol["minor"]
    );
    fit(BASE_BUDGET, |cut| {
        let mut body: Vec<String> = BASE_TEXT.iter().map(|line| (*line).to_owned()).collect();
        let mut families: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for op in base("operations") {
            let name = op["name"].as_str().unwrap_or("");
            let (family, verb) = name.split_once('.').unwrap_or((name, ""));
            families.entry(family).or_default().push(verb);
        }
        section(
            &mut body,
            "built-ins",
            families
                .into_iter()
                .map(|(family, verbs)| {
                    if verbs == [""] {
                        family.to_owned()
                    } else {
                        format!("{family}.{{{}}}", verbs.join(", "))
                    }
                })
                .collect(),
        );
        section(
            &mut body,
            "types",
            base("node_types")
                .iter()
                .map(|t| type_line(t, cut))
                .collect(),
        );
        (head.clone(), body)
    })
}

/// The base card, built in process: what `cardo help` prints, with no kernel.
pub fn base() -> Card {
    from_base(&super::base_discovery())
}

/// Base refusal declarations for offline help, generated from discovery.
pub fn errors() -> Value {
    super::base_discovery()["errors"].clone()
}
