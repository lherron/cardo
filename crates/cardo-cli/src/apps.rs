//! Installed app records and starting their binaries (§5.5).
use crate::{
    args::Words,
    life,
    out::{self, Fail},
    registry,
};
use cardo_client::Address;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    time::{Duration, Instant},
};

fn records(root: &Path) -> Result<BTreeMap<String, Value>, Fail> {
    let dir = root.join("state/cardo/apps");
    let entries = match std::fs::read_dir(&dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(Fail::Usage(format!("{}: {e}", dir.display()))),
    };
    let mut records = BTreeMap::new();
    for entry in entries {
        let path = entry.map_err(|e| Fail::Usage(e.to_string()))?.path();
        if path.extension().is_none_or(|e| e != "json") {
            continue;
        }
        let record: Value =
            serde_json::from_slice(&std::fs::read(&path).map_err(|e| Fail::Usage(e.to_string()))?)
                .map_err(|e| Fail::Usage(format!("{}: {e}", path.display())))?;
        let name = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        if record["app"].as_str() != Some(name) || record["binary"].as_str().is_none() {
            return Err(Fail::Usage(format!(
                "{} must declare its `app` name and binary",
                path.display()
            )));
        }
        records.insert(name.to_owned(), record);
    }
    Ok(records)
}

pub fn list(root: &Path, words: &[String]) -> Result<(), Fail> {
    Words::parse("apps", words, &[], &[])?.exactly("apps", &[])?;
    let installed = records(root)?;
    let mut apps = BTreeMap::new();
    for (app, record) in installed {
        apps.insert(
            app.clone(),
            json!({"app": app, "installed": true, "record": record, "live": []}),
        );
    }
    for record in registry::list(root).into_iter().filter(|e| e.live) {
        let app = record
            .mount
            .split(':')
            .next()
            .unwrap_or(&record.mount)
            .to_owned();
        let row = apps
            .entry(app.clone())
            .or_insert_with(|| json!({"app": app, "installed": false, "live": []}));
        row["live"]
            .as_array_mut()
            .unwrap()
            .push(json!({"mount": record.mount, "pid": record.pid, "state": record.state}));
    }
    out::print(&json!({"apps": apps.into_values().collect::<Vec<_>>()}));
    Ok(())
}

pub fn start(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    if addr.owner.is_some() || addr.graph.is_some() {
        return Err(Fail::Usage(
            "start takes a kernel or kernel:instance, without an owner or graph".into(),
        ));
    }
    let installed = records(root)?;
    let record = installed.get(addr.app()).ok_or_else(|| {
        out::refused(
            "app_not_installed",
            "app",
            &format!("{} has no installed kernel record", addr.app()),
            "install the kernel so it writes <root>/state/cardo/apps/<kernel>.json",
        )
    })?;
    let mut argv = vec![record["binary"].as_str().unwrap().to_owned()];
    if let Some(args) = record["start"].get("args") {
        for arg in args
            .as_array()
            .ok_or_else(|| Fail::Usage("start.args is an array of strings".into()))?
        {
            argv.push(
                arg.as_str()
                    .ok_or_else(|| Fail::Usage("start.args is an array of strings".into()))?
                    .to_owned(),
            );
        }
    }
    // Standard args are consumed by App; the product receives the remaining words unchanged.
    let mut addr = addr.clone();
    let (standard, _) = cardo_app::Args::parse(words).map_err(Fail::Usage)?;
    let instance = addr.instance().map(str::to_owned).or(standard.instance);
    let instance = match (instance, record["start"]["instance_from"].as_str()) {
        (Some(i), _) => Some(i),
        (None, None) => None,
        (None, Some("first_arg_stem")) => {
            let first = words.first().ok_or_else(|| {
                Fail::Usage(
                    "this kernel needs a path argument to name its instance; or pass --instance NAME"
                        .into(),
                )
            })?;
            // A flag is not a path: `start --help` must not name instance "help".
            if first.starts_with('-') {
                return Err(Fail::Usage(format!(
                    "the first argument {first:?} is a flag, not a path to name the instance from; \
                     put the file first, or pass --instance NAME"
                )));
            }
            Some(cardo_app::args::instance_from_path(Path::new(first)).map_err(Fail::Usage)?)
        }
        (_, Some(other)) => {
            return Err(Fail::Usage(format!(
                "unsupported instance_from {other:?}; use first_arg_stem or omit it"
            )));
        }
    };
    addr.mount = cardo_app::args::mount(addr.app(), instance.as_deref());
    if let Some(entry) = registry::read(root, &addr.mount).filter(|e| e.live) {
        return Err(out::refused(
            "already_running",
            "mount",
            &format!("{} is already live at pid {}", addr.mount, entry.pid),
            &format!(
                "use the live mount, stop it, or start another instance with --instance <name> \
                 (cardo {}:<name> start …)",
                addr.app()
            ),
        ));
    }
    argv.extend(words.iter().cloned());
    argv.extend([
        "--root".into(),
        root.to_string_lossy().into_owned(),
        "--started-by".into(),
        "start".into(),
    ]);
    if let Some(instance) = instance {
        // Validate before launching; the same parser is used by every App.
        cardo_app::Args::parse(&["--instance".into(), instance.clone()]).map_err(Fail::Usage)?;
        argv.extend(["--instance".into(), instance]);
    }
    let log = root.join("logs").join(addr.app()).join(format!(
        "{}.start.raw.log",
        addr.instance().unwrap_or("kernel")
    ));
    let previous = registry::read(root, &addr.mount)
        .map_or(Value::Null, |e| json!({"started_at": e.raw["started_at"]}));
    life::launch(
        root,
        &addr,
        life::Launch {
            argv: &argv,
            cwd: None,
            deadline: Instant::now() + Duration::from_secs(60),
            previous,
            log: &log,
            restart: false,
        },
    )
}
