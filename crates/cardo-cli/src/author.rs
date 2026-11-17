//! Offline topics generated from the enforcing schema and Python APIs.
use serde_json::{Value, json};

pub const TOPICS: &[&str] = &["types", "operations", "rules", "checks", "errors"];

pub fn topic(name: &str) -> Option<String> {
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
