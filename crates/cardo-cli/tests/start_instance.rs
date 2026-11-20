//! `cardo <app> start FILE` for an app installed with `instance_from:
//! first_arg_stem`: the mount's instance is `instance_from_path` of FILE,
//! and a start of a live mount refuses `already_running` with the
//! `--instance` remedy. Found by Arris stage 8 (T-13710).
//!
//! The live kernel is this test process: a registry record naming its pid
//! and a socket whose single-instance lock it holds, which is what
//! `registry::is_live` reads. Both starts refuse before any launch.
use cardo_app::record::{lock_path, record_path};
use serde_json::{Value, json};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Command;

fn root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("cardo-start-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("state/cardo/apps")).unwrap();
    std::fs::write(
        root.join("state/cardo/apps/probe.json"),
        json!({"app": "probe", "binary": "/usr/bin/false",
               "start": {"instance_from": "first_arg_stem"}})
        .to_string(),
    )
    .unwrap();
    root
}

/// A live record for `mount`; the returned lock keeps it live.
fn live(root: &Path, mount: &str) -> File {
    let socket = root.join(format!("run/probe/{mount}.sock"));
    std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
    let lock = File::create(lock_path(&socket)).unwrap();
    lock.try_lock().unwrap();
    let record = record_path(root, mount);
    std::fs::create_dir_all(record.parent().unwrap()).unwrap();
    std::fs::write(
        &record,
        json!({"name": mount, "socket": socket, "pid": std::process::id(),
               "protocol": {"major": 3, "minor": 9}, "state": "serving"})
        .to_string(),
    )
    .unwrap();
    lock
}

/// Exit code, stdout JSON (or null) and stderr of one `cardo` run.
fn cardo(root: &Path, args: &[&str]) -> (i32, Value, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_cardo"))
        .arg("--root")
        .arg(root)
        .args(args)
        .output()
        .unwrap();
    let stdout = serde_json::from_slice(&out.stdout).unwrap_or(Value::Null);
    (
        out.status.code().unwrap_or(-1),
        stdout,
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn a_spaced_capitalised_stem_names_the_mount_and_a_second_start_names_the_instance_remedy() {
    let root = root("stem");
    let _live = live(&root, "probe:my-board");
    let (code, out, err) = cardo(&root, &["probe", "start", "My Board.arris"]);
    assert_eq!(
        out["error"]["code"], "already_running",
        "{code} {out} {err}"
    );
    let violation = &out["error"]["details"]["violations"][0];
    assert!(
        violation["message"]
            .as_str()
            .unwrap()
            .starts_with("probe:my-board is already live"),
        "{violation}"
    );
    let fix = violation["fix"].as_str().unwrap();
    for remedy in ["live mount", "stop it", "--instance <name>"] {
        assert!(fix.contains(remedy), "fix {fix:?} lacks {remedy:?}");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_stem_with_no_letter_or_digit_refuses_before_launch_with_the_instance_remedy() {
    let root = root("empty");
    let (code, out, err) = cardo(&root, &["probe", "start", "!!!.arris"]);
    assert_eq!(code, 2, "{out} {err}");
    assert!(err.contains("pass --instance NAME"), "{err}");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_flag_first_never_names_an_instance() {
    // `cardo probe start --help` named instance "help" and launched it.
    for flag in ["--help", "--empty", "-h"] {
        let root = root("flag");
        let (code, out, err) = cardo(&root, &["probe", "start", flag]);
        assert_eq!(code, 2, "{flag}: {out} {err}");
        assert!(
            err.contains("is a flag") && err.contains("--instance NAME"),
            "{flag}: {err}"
        );
        assert!(
            !root.join("run").join("probe:help").exists()
                && !root.join("run").join("probe:empty").exists(),
            "{flag} launched an instance"
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[test]
fn a_failed_start_captures_raw_output_outside_the_json_log_name() {
    // The child's stdout and stderr are not JSON lines; logging L2 exempts
    // a `.raw.` file, and the refusal reads back from that same path.
    let root = root("raw");
    let (code, out, err) = cardo(&root, &["probe", "start", "board.arris"]);
    assert_eq!(code, 1, "{out} {err}");
    let dir = root.join("logs/probe");
    assert!(dir.join("board.start.raw.log").exists(), "{out} {err}");
    assert!(!dir.join("board.start.log").exists(), "{out} {err}");
    assert!(out.to_string().contains("board.start.raw.log"), "{out}");
    let _ = std::fs::remove_dir_all(&root);
}
