//! The words after a verb: positionals and `--flag [value]`, checked
//! against what the verb takes.

use crate::out::Fail;
use serde_json::{Map, Value};

pub struct Words {
    pub positional: Vec<String>,
    flags: Vec<(String, Option<String>)>,
}

impl Words {
    /// Splits `words` into positionals and flags. `valued` flags take the
    /// next word (or `--flag=value`); `switches` take none. Any other word
    /// that starts with `--` is a usage error. `-` alone is a positional.
    pub fn parse(
        verb: &str,
        words: &[String],
        valued: &[&str],
        switches: &[&str],
    ) -> Result<Words, Fail> {
        let mut positional = Vec::new();
        let mut flags = Vec::new();
        let mut words = words.iter();
        while let Some(word) = words.next() {
            if !word.starts_with("--") || word == "--" {
                positional.push(word.clone());
                continue;
            }
            let (name, inline) = match word.split_once('=') {
                Some((name, value)) => (name.to_string(), Some(value.to_string())),
                None => (word.clone(), None),
            };
            if valued.contains(&name.as_str()) {
                let value = match inline {
                    Some(value) => value,
                    None => words.next().cloned().ok_or_else(|| {
                        Fail::usage(
                            "missing_argument",
                            &name,
                            format!("{verb}: {name} takes a value"),
                        )
                    })?,
                };
                flags.push((name, Some(value)));
            } else if switches.contains(&name.as_str()) {
                if let Some(value) = inline {
                    return Err(Fail::usage(
                        "bad_value",
                        value,
                        format!("{name} takes no value"),
                    ));
                }
                flags.push((name, None));
            } else {
                let takes = valued.iter().chain(switches).copied();
                let suggestion = crate::out::suggest(&name, takes.clone());
                let mut takes = takes.collect::<Vec<_>>();
                takes.sort_unstable();
                return Err(Fail::usage(
                    "unknown_flag",
                    &name,
                    format!(
                        "{verb} does not take {name}{suggestion}. It takes {}{}",
                        if takes.is_empty() {
                            "no flags".into()
                        } else {
                            takes.join(", ")
                        },
                        crate::surface::mount_usage(verb)
                            .map_or_else(String::new, |usage| format!("\n{usage}")),
                    ),
                ));
            }
        }
        Ok(Words { positional, flags })
    }

    /// The flag's value; a usage error when it is given twice.
    pub fn one(&self, name: &str) -> Result<Option<&str>, Fail> {
        let mut values = self.all(name).into_iter();
        let first = values.next();
        if values.next().is_some() {
            return Err(Fail::usage(
                "bad_value",
                name,
                format!("{name} is given twice"),
            ));
        }
        Ok(first)
    }

    pub fn all(&self, name: &str) -> Vec<&str> {
        self.flags
            .iter()
            .filter(|(flag, _)| flag == name)
            .filter_map(|(_, value)| value.as_deref())
            .collect()
    }

    pub fn has(&self, name: &str) -> bool {
        self.flags.iter().any(|(flag, _)| flag == name)
    }

    /// Exactly `names.len()` positionals, named in the usage error.
    pub fn exactly(&self, verb: &str, names: &[&str]) -> Result<Vec<String>, Fail> {
        let usage = || {
            format!(
                "{verb} takes {}",
                if names.is_empty() {
                    "no positional arguments".to_string()
                } else {
                    names.join(" ")
                }
            )
        };
        if let Some(extra) = self.positional.get(names.len()) {
            return Err(Fail::usage(
                "too_many_arguments",
                extra,
                format!("{}; {extra:?} is extra", usage()),
            ));
        }
        if let Some(missing) = names.get(self.positional.len()) {
            return Err(Fail::usage("missing_argument", *missing, usage()));
        }
        Ok(self.positional.clone())
    }

    /// A required number of seconds.
    pub fn seconds(&self, verb: &str, name: &str) -> Result<f64, Fail> {
        let Some(text) = self.one(name)? else {
            return Err(Fail::usage(
                "missing_argument",
                name,
                format!("{verb} needs {name} SECONDS"),
            ));
        };
        seconds(name, text)
    }

    /// An optional number of seconds, `default` when absent.
    pub fn seconds_or(&self, name: &str, default: f64) -> Result<f64, Fail> {
        self.one(name)?
            .map_or(Ok(default), |text| seconds(name, text))
    }
}

fn seconds(name: &str, text: &str) -> Result<f64, Fail> {
    match text.trim_end_matches('s').parse::<f64>() {
        Ok(value) if value >= 0.0 && value.is_finite() => Ok(value),
        _ => Err(Fail::usage(
            "bad_value",
            text,
            format!("{name} is a number of seconds, not {text:?}"),
        )),
    }
}

/// A value on the command line: JSON when it parses, else the string.
pub fn value(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_string()))
}

/// A JSON object argument: the text itself, or stdin for `-`.
pub fn object(what: &str, text: &str) -> Result<Map<String, Value>, Fail> {
    let word = text;
    let text = if text == "-" {
        let mut input = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut input).map_err(|error| {
            Fail::usage("bad_value", "-", format!("{what}: read stdin: {error}"))
        })?;
        input
    } else {
        text.to_string()
    };
    match serde_json::from_str(&text) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(_) => Err(Fail::usage(
            "bad_value",
            word,
            format!("{what} is a JSON object"),
        )),
        Err(error) => Err(Fail::usage(
            "bad_value",
            word,
            format!("{what} is not JSON: {error}"),
        )),
    }
}

/// `--where` values: each `path=value`, or one JSON object.
pub fn wheres(given: &[&str]) -> Result<Map<String, Value>, Fail> {
    let mut map = Map::new();
    for text in given {
        if text.trim_start().starts_with('{') {
            map.extend(object("--where", text)?);
            continue;
        }
        let Some((path, raw)) = text.split_once('=') else {
            return Err(Fail::usage(
                "bad_value",
                *text,
                format!("--where is path=value or a JSON object, not {text:?}"),
            ));
        };
        map.insert(path.to_string(), value(raw));
    }
    Ok(map)
}

/// `--fields a,b` (repeatable) as a list of paths.
pub fn fields(given: &[&str]) -> Vec<Value> {
    given
        .iter()
        .flat_map(|text| text.split(','))
        .filter(|path| !path.is_empty())
        .map(|path| Value::String(path.to_string()))
        .collect()
}
