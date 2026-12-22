//! The card (`docs/cardo-lattice-v1.md` §6.3, wire v3 §4.2): the compact
//! description of one owner that an operator loads to operate a kernel, and
//! the base card that says, once, everything that is the same in every kernel.
//!
//! Both are generated from protocol 3 discovery, never written by hand. An
//! owner's card is a first line, then one section per module (by the
//! `module` discovery names, wire 3.11; a module with an entry program is one
//! section whichever provider its operations sit under) and one per provider
//! that is not a module. A section opens with `module <name> <version> ·
//! <first line of its guide>` or `provider <name> <version>`, then one line
//! per type, operation and other guide, and one line of its error codes.
//! Built-ins and the kernel's lifecycle operations are on the base card.
//!
//! Each section is fitted on its own against [`section_budget`] with
//! [`estimate_tokens`]: as declared, then first sentences, then first
//! sentences with field counts, then names. What the whole
//! ([`owner_budget`]) leaves unspent then restores the cut sections, cheapest
//! first, so one large section is cut without cutting the others, and its
//! first line names each section that was cut. [`module`] is one module's
//! card ([`module_budget`]); the base card is within [`BASE_BUDGET`].
//!
//! [`base`] builds the base card in process, from the base provider's
//! discovery and [`KERNEL_OPERATIONS`], so the `cardo` binary prints it with
//! no kernel running.

use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The base card's budget, in estimated tokens.
pub const BASE_BUDGET: usize = 1500;

/// One section's budget: 40 tokens per operation and type, plus 30 for its
/// heading.
pub fn section_budget(operations: usize, types: usize) -> usize {
    40 * (operations + types) + 30
}

/// An owner card's budget: its sections' budgets, plus 100 for its first
/// line.
pub fn owner_budget(operations: usize, types: usize, sections: usize) -> usize {
    40 * (operations + types) + 100 + 30 * sections
}

/// One module's card's budget: 40 tokens per operation and type, plus 100.
pub fn module_budget(operations: usize, types: usize) -> usize {
    40 * (operations + types) + 100
}

/// A generated card and its measure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Card {
    /// The card as an operator reads it.
    pub text: String,
    /// [`estimate_tokens`] of `text`.
    pub tokens: usize,
    /// The budget it was fitted to, in estimated tokens.
    pub budget: usize,
    /// Whether anything was left out to fit.
    pub cut: bool,
}

impl Card {
    /// The card as `{text, tokens, budget, cut}`.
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
    /// First sentences, with each signature cut to a count of its fields
    /// and a type's addresses, key and parents left to `describe NAME`.
    Counts,
    /// One name per line with a count of its fields and no description, so
    /// a catalogue of any width fits; `describe NAME` shows one in full.
    Names,
}

fn describe(text: &str, cut: Cut) -> String {
    let text = text.trim();
    match cut {
        Cut::None => text.to_owned(),
        Cut::Sentences | Cut::Counts => first_sentence(text).to_owned(),
        Cut::Names => String::new(),
    }
}

/// A schema's signature at a cut: its fields, or only how many at `Counts`
/// and `Names`.
fn signature_at(schema: &Value, noun: &str, cut: Cut) -> String {
    if !matches!(cut, Cut::Counts | Cut::Names) {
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
    if cut == Cut::Counts {
        let description = describe(node_type["description"].as_str().unwrap_or(""), cut);
        return format!("{line}  {description}").trim_end().to_owned();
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

/// Generates the card at the first [`Cut`] that fits `budget` (lattice §6.3),
/// or at the last when none fits.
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
        (Cut::Counts, "cut to first sentences and field counts"),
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

/// The provider of a kernel's lifecycle operations, which are on the base card.
pub const KERNEL_PROVIDER: &str = "kernel";

/// The lifecycle operations every cardo-app kernel serves under
/// [`KERNEL_PROVIDER`] (`cardo_app`'s `kernel_operation_names`). The base card
/// lists them, so an owner card leaves them out.
pub const KERNEL_OPERATIONS: &[&str] = &[
    "call.cancel",
    "call.list",
    "kernel.health",
    "kernel.load",
    "kernel.reload",
    "kernel.status",
    "kernel.stop",
    "kernel.unload",
];

/// Whether a discovery entry is the base card's: a built-in, or a kernel
/// lifecycle operation.
fn on_base(entry: &Value) -> bool {
    entry["provider"] == "cardo"
        || (entry["provider"] == KERNEL_PROVIDER
            && entry["name"]
                .as_str()
                .is_some_and(|name| KERNEL_OPERATIONS.contains(&name)))
}

/// One section of an owner card: a module, or a provider that is not one.
struct Section<'a> {
    /// `module` or `provider`.
    kind: &'static str,
    name: String,
    version: String,
    types: Vec<&'a Value>,
    operations: Vec<&'a Value>,
    guides: Vec<&'a Value>,
    errors: Vec<&'a Value>,
}

impl Section<'_> {
    fn budget(&self) -> usize {
        section_budget(self.operations.len(), self.types.len())
    }

    /// The guide the heading summarises: the one named after the section,
    /// or its first.
    fn heading_guide(&self) -> Option<&Value> {
        self.guides
            .iter()
            .find(|guide| guide["name"] == self.name.as_str())
            .or_else(|| self.guides.first())
            .copied()
    }

    /// `module <name> <version> · <first line of its guide>`, or `provider
    /// <name> <version>`; a part with nothing to say is left out.
    fn heading(&self, cut: Cut) -> String {
        let mut heading = format!("{} {}", self.kind, self.name);
        if !self.version.is_empty() {
            heading.push(' ');
            heading.push_str(&self.version);
        }
        if self.kind == "module"
            && let Some(guide) = self.heading_guide()
        {
            let summary = guide_summary(guide["text"].as_str().unwrap_or(""));
            let summary = if cut == Cut::None {
                summary
            } else {
                first_sentence(summary)
            };
            if !summary.is_empty() {
                heading.push_str(" · ");
                heading.push_str(summary);
            }
        }
        heading
    }

    /// The heading and the section's lines, in the owner card's line format.
    fn render(&self, cut: Cut) -> Vec<String> {
        let mut body = vec![self.heading(cut)];
        section(
            &mut body,
            "types",
            self.types.iter().map(|t| type_line(t, cut)).collect(),
        );
        section(
            &mut body,
            "operations",
            self.operations
                .iter()
                .map(|op| operation_line(op, cut))
                .collect(),
        );
        // The guide named after a module is its heading: `help MODULE`
        // reads it, so it takes no line of its own.
        let summarised = (self.kind == "module")
            .then(|| self.heading_guide())
            .flatten();
        section(
            &mut body,
            "guides",
            self.guides
                .iter()
                .filter(|guide| guide["name"] != self.name.as_str())
                .map(|guide| {
                    let name = guide["name"].as_str().unwrap_or("");
                    if summarised.is_some_and(|heading| heading == *guide) {
                        return name.to_owned();
                    }
                    let summary = guide_summary(guide["text"].as_str().unwrap_or(""));
                    let summary = describe(summary, cut);
                    if summary.is_empty() {
                        name.to_owned()
                    } else {
                        format!("{name}: {summary}")
                    }
                })
                .collect(),
        );
        if !self.errors.is_empty() {
            let codes: Vec<&str> = self
                .errors
                .iter()
                .filter_map(|e| e["code"].as_str())
                .collect();
            section(&mut body, "errors", vec![codes.join(", ")]);
        }
        body
    }
}

/// The section named by `key` (`(is a module, name)`), made when first named.
fn slot<'m, 'a>(
    modules: &'m mut BTreeMap<String, Section<'a>>,
    providers: &'m mut BTreeMap<String, Section<'a>>,
    key: Option<(bool, String)>,
) -> Option<&'m mut Section<'a>> {
    let (is_module, name) = key?;
    let (map, kind) = if is_module {
        (modules, "module")
    } else {
        (providers, "provider")
    };
    Some(map.entry(name.clone()).or_insert_with(|| Section {
        kind,
        name,
        version: String::new(),
        types: Vec::new(),
        operations: Vec::new(),
        guides: Vec::new(),
        errors: Vec::new(),
    }))
}

/// The owner's sections: one per module in name order, then one per
/// provider that is not a module. A provider's entries go to its module's
/// section when discovery names one (`module`, wire 3.11).
fn sections<'a>(catalog: &'a Value, guides: &'a [Value]) -> Vec<Section<'a>> {
    let mut module_of: BTreeMap<&str, &str> = BTreeMap::new();
    let mut versions: BTreeMap<&str, (&str, &str)> = BTreeMap::new();
    let mut modules: BTreeMap<String, Section<'a>> = BTreeMap::new();
    let mut providers: BTreeMap<String, Section<'a>> = BTreeMap::new();
    let blank = |kind, name: &str| Section {
        kind,
        name: name.to_owned(),
        version: String::new(),
        types: Vec::new(),
        operations: Vec::new(),
        guides: Vec::new(),
        errors: Vec::new(),
    };
    for provider in catalog["providers"].as_array().into_iter().flatten() {
        let name = provider["name"].as_str().unwrap_or("");
        if name == "cardo" {
            continue;
        }
        let version = provider["version"].as_str().unwrap_or("");
        match provider["module"].as_str() {
            Some(module) => {
                module_of.insert(name, module);
                // A module's version is its interface provider's, the
                // shortest of the providers that name it.
                let shorter = versions
                    .get(module)
                    .is_none_or(|(held, _)| name.len() < held.len());
                if shorter {
                    versions.insert(module, (name, version));
                }
                modules
                    .entry(module.to_owned())
                    .or_insert_with(|| blank("module", module));
            }
            None => {
                providers.entry(name.to_owned()).or_insert_with(|| {
                    let mut section = blank("provider", name);
                    section.version = version.to_owned();
                    section
                });
            }
        }
    }
    for (module, (_, version)) in versions {
        if let Some(section) = modules.get_mut(module) {
            section.version = version.to_owned();
        }
    }
    // The section an entry belongs to: its module's, or its provider's.
    let key = |entry: &Value, module: Option<&str>| -> Option<(bool, String)> {
        let provider = entry["provider"].as_str().unwrap_or("");
        match module.or_else(|| module_of.get(provider).copied()) {
            Some(module) => Some((true, module.to_owned())),
            None if provider.is_empty() => None,
            None => Some((false, provider.to_owned())),
        }
    };
    let family = |key: &str| catalog[key].as_array().into_iter().flatten();
    for op in family("operations").filter(|op| !on_base(op)) {
        if let Some(section) = slot(&mut modules, &mut providers, key(op, op["module"].as_str())) {
            section.operations.push(op);
        }
    }
    for node_type in family("node_types").filter(|t| !on_base(t)) {
        if let Some(section) = slot(&mut modules, &mut providers, key(node_type, None)) {
            section.types.push(node_type);
        }
    }
    for error in family("errors").filter(|e| !on_base(e)) {
        if let Some(section) = slot(&mut modules, &mut providers, key(error, None)) {
            section.errors.push(error);
        }
    }
    for guide in guides.iter().filter(|g| !on_base(g)) {
        if let Some(section) = slot(&mut modules, &mut providers, key(guide, None)) {
            section.guides.push(guide);
        }
    }
    let said = |section: &Section| {
        !(section.operations.is_empty()
            && section.types.is_empty()
            && section.guides.is_empty()
            && section.errors.is_empty())
    };
    // A module with nothing in it still takes its one line; a provider
    // with nothing to say is left out.
    modules
        .into_values()
        .chain(providers.into_values().filter(said))
        .collect()
}

/// The owner card's first line.
fn owner_head(owner: &str, catalog: &Value, graphs: &[String]) -> String {
    let protocol = &catalog["protocol"];
    format!(
        "{} · protocol {}.{} · generation {} · graphs: {}",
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
    )
}

/// An owner's card, from its protocol 3 discovery (`catalog`), its open
/// graphs and its guides (`{name, provider, text}`): a first line, then one
/// section per module and per provider that is not a module (wire v3 §4.2).
/// Each section is fitted to its own budget, so one large section is cut
/// without cutting the others. Built-ins, the kernel's lifecycle
/// operations, base errors and the base provider's types are left to the
/// base card.
pub fn owner(owner: &str, catalog: &Value, graphs: &[String], guides: &[Value]) -> Card {
    // A module with nothing under its heading gets no section of its own:
    // its name goes on one closing line, and `card MODULE` still shows it.
    let (sections, bare): (Vec<_>, Vec<_>) = sections(catalog, guides)
        .into_iter()
        .partition(|section| section.kind != "module" || section.render(Cut::None).len() > 1);
    let closing = (!bare.is_empty()).then(|| {
        let names: Vec<&str> = bare.iter().map(|section| section.name.as_str()).collect();
        format!("modules without operations: {}", names.join(", "))
    });
    let (operations, types) = sections.iter().fold((0, 0), |(o, t), s| {
        (o + s.operations.len(), t + s.types.len())
    });
    // Each folded module keeps its section's share, so folding only saves.
    let budget = owner_budget(operations, types, sections.len() + bare.len());
    let closing_tokens = closing.as_deref().map_or(0, estimate_tokens);
    let head = owner_head(owner, catalog, graphs);
    let levels = [Cut::None, Cut::Sentences, Cut::Counts, Cut::Names];
    let measure = |lines: &[String]| estimate_tokens(&lines.join("\n"));
    // Each section at the first level that fits its own budget.
    let mut fitted: Vec<(usize, Vec<String>, usize)> = sections
        .iter()
        .map(|section| {
            let mut level = 0;
            loop {
                let lines = section.render(levels[level]);
                let tokens = measure(&lines);
                if tokens <= section.budget() || level == levels.len() - 1 {
                    return (level, lines, tokens);
                }
                level += 1;
            }
        })
        .collect();
    let note = |fitted: &[(usize, Vec<String>, usize)]| {
        let mut groups = Vec::new();
        for (level, how) in [
            (1, "to first sentences"),
            (2, "to first sentences and field counts"),
            (3, "to names"),
        ] {
            let names: Vec<&str> = sections
                .iter()
                .zip(fitted)
                .filter(|(_, (at, _, _))| *at == level)
                .map(|(section, _)| section.name.as_str())
                .collect();
            if !names.is_empty() {
                groups.push(format!("{} {how}", names.join(", ")));
            }
        }
        if groups.is_empty() {
            head.clone()
        } else {
            format!("{head} · cut: {}", groups.join("; "))
        }
    };
    // A long first line can still put the whole over: cut the largest
    // section that can be cut further until it fits.
    loop {
        let total = estimate_tokens(&note(&fitted))
            + closing_tokens
            + fitted.iter().map(|(_, _, tokens)| tokens).sum::<usize>();
        let largest = fitted
            .iter()
            .enumerate()
            .filter(|(_, (level, _, _))| *level < levels.len() - 1)
            .max_by_key(|(_, (_, _, tokens))| *tokens)
            .map(|(index, _)| index);
        let Some(index) = largest.filter(|_| total > budget) else {
            break;
        };
        let level = fitted[index].0 + 1;
        let lines = sections[index].render(levels[level]);
        let tokens = measure(&lines);
        fitted[index] = (level, lines, tokens);
    }
    // What the total leaves unspent goes back to the cut sections: the one
    // whose next lesser cut costs least is restored first, while the whole
    // stays within budget. A section's own budget is its floor, not its cap.
    loop {
        let total = |fitted: &[(usize, Vec<String>, usize)]| {
            estimate_tokens(&note(fitted))
                + closing_tokens
                + fitted.iter().map(|(_, _, tokens)| tokens).sum::<usize>()
        };
        let mut best: Option<(usize, (usize, Vec<String>, usize))> = None;
        for (index, (level, _, tokens)) in fitted.iter().enumerate() {
            if *level == 0 {
                continue;
            }
            let lines = sections[index].render(levels[level - 1]);
            let restored = (level - 1, lines.clone(), measure(&lines));
            let mut trial = fitted.clone();
            trial[index] = restored.clone();
            let cost = restored.2.saturating_sub(*tokens);
            if total(&trial) <= budget
                && best
                    .as_ref()
                    .is_none_or(|(at, held)| cost < held.2.saturating_sub(fitted[*at].2))
            {
                best = Some((index, restored));
            }
        }
        let Some((index, restored)) = best else {
            break;
        };
        fitted[index] = restored;
    }
    let cut = fitted.iter().any(|(level, _, _)| *level > 0);
    let text = [note(&fitted)]
        .into_iter()
        .chain(fitted.into_iter().flat_map(|(_, lines, _)| lines))
        .chain(closing)
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    Card {
        tokens: estimate_tokens(&text),
        text,
        budget,
        cut,
    }
}

/// The modules an owner card has sections for, by name.
pub fn modules(catalog: &Value) -> Vec<String> {
    sections(catalog, &[])
        .into_iter()
        .filter(|section| section.kind == "module")
        .map(|section| section.name)
        .collect()
}

/// One module's card (`card MODULE`): the owner card's first line and that
/// module's section with its descriptions as declared, fitted against
/// [`module_budget`]. `None` when no module of that name is loaded.
pub fn module(
    owner: &str,
    catalog: &Value,
    graphs: &[String],
    guides: &[Value],
    name: &str,
) -> Option<Card> {
    let sections = sections(catalog, guides);
    let section = sections
        .iter()
        .find(|section| section.kind == "module" && section.name == name)?;
    let head = owner_head(owner, catalog, graphs);
    Some(fit(
        module_budget(section.operations.len(), section.types.len()),
        |cut| (head.clone(), section.render(cut)),
    ))
}

/// What is the same in every kernel and is not in discovery: addressing,
/// fences, the refusal shape and the CLI's exit codes (lattice §5.1, §6.2).
const BASE_TEXT: &[&str] = &[
    "address  cardo <mount>[@<owner>][/<graph>] <verb>. @owner when a kernel has several owners and no default; /graph when the owner serves several graphs.",
    "create   cardo new DIR makes a module, handler and guide; cardo check DIR; cardo serve DIR. cardo new --help explains. Optional rules.py checks its graphs.",
    "kernel   a kernel is one product's daemon; a module is a plugin directory it loads live (kernel.load).",
    "learn    <mount> card: each module and its operations; card MODULE: one module; describe NAME: one in full, with examples; help TOPIC: a guide.",
    "author   cardo help modules: a module from an empty directory to a call, its files and fields, status and log. Then cardo help types | operations | rules | checks; cardo help errors lists base refusals.",
    "fences   every read prints a fence and a write presents it (--fence TOKEN); a stale one is refused and nothing changes: read again.",
    "writes   a kernel's operations, or node.* on its generic types; a commit moves the revision by one and answers a receipt.",
    "refusal  {code, message, details: {violations: [{path, rule, message, fix}]}}, printed `code: path: message -- fix: ...`.",
    "exit     0 ok, 1 refused, 2 usage, 3 time bound, 4 script raised, 7 outcome unknown (read before retrying), 75 no live mount.",
];

/// The base card from the base provider's protocol 3 discovery (`catalog`):
/// the fixed text, built-ins and the kernel's lifecycle operations grouped
/// by family, and one line per base type.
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
        let names = base("operations")
            .into_iter()
            .filter_map(|op| op["name"].as_str())
            .chain(KERNEL_OPERATIONS.iter().copied());
        for name in names {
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
