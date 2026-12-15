//! The worked examples of `cardo help modules` work as printed: each is
//! cut from the topic's own text and run by bash against a scratch kernel
//! started with a modules directory, from an empty directory to a call,
//! and every `# → OUTPUT` line it shows is a line the call printed.
//! The examples are POSIX shell, so this runs on Unix only.
#![cfg(unix)]
use serde_json::Value;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const CARDO: &str = env!("CARGO_BIN_EXE_cardo");

/// The interpreter and package the kernel's handlers run on: `just
/// check`'s, else this tree's package under the `python3` on PATH.
fn python() -> (String, PathBuf) {
    let package = std::env::var_os("CARDO_PROOF_PACKAGE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../cardo-execution/python"));
    let executable = std::env::var("CARDO_PROOF_PYTHON").unwrap_or_else(|_| {
        let out = Command::new("python3")
            .args(["-c", "import sys; print(sys.executable)"])
            .output()
            .expect("python3 is on PATH");
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    });
    (executable, package)
}

/// The example blocks: the lines indented four spaces under each
/// `Example N:` line, dedented.
fn examples(text: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut lines = text.lines().peekable();
    while let Some(line) = lines.next() {
        if !line.starts_with("Example ") {
            continue;
        }
        let mut script = Vec::new();
        while let Some(next) = lines.peek()
            && let Some(body) = next.strip_prefix("    ")
        {
            script.push(body);
            lines.next();
        }
        out.push((line.to_owned(), script.join("\n") + "\n"));
    }
    out
}

struct Kernel {
    child: Child,
    root: PathBuf,
}

impl Drop for Kernel {
    fn drop(&mut self) {
        let _ = Command::new(CARDO)
            .arg("--root")
            .arg(&self.root)
            .args(["app", "stop"])
            .output();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn every_worked_example_of_help_modules_runs_as_printed() {
    let (executable, package) = python();
    // AF_UNIX socket paths are short: keep the root under /tmp.
    let base = PathBuf::from(format!("/tmp/cardo-hm-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let (root, mods, bin) = (base.join("root"), base.join("mods"), base.join("bin"));
    for dir in [&root, &mods, &bin] {
        std::fs::create_dir_all(dir).unwrap();
    }
    let cardo = |args: &[&str]| {
        Command::new(CARDO)
            .current_dir(&base)
            .env("CARDO_PYTHON", &executable)
            .env("CARDO_PYTHON_PACKAGE", &package)
            .args(args)
            .output()
            .unwrap()
    };
    let help = cardo(&["help", "modules"]);
    assert!(help.status.success(), "{help:?}");
    let topic: Value = serde_json::from_slice(&help.stdout).unwrap();
    let blocks = examples(topic["text"].as_str().unwrap());
    assert_eq!(blocks.len(), 2, "the topic prints two worked examples");

    let new = cardo(&["new", "app"]);
    assert!(new.status.success(), "{new:?}");
    let mut child = Command::new(CARDO)
        .current_dir(&base)
        .env("CARDO_PYTHON", &executable)
        .env("CARDO_PYTHON_PACKAGE", &package)
        .args(["serve", "app", "--modules-dir"])
        .arg(&mods)
        .arg("--root")
        .arg(&root)
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(base.join("serve.err")).unwrap())
        .spawn()
        .unwrap();
    // Keep the kernel's stdout open for its life, past the ready line.
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut ready = String::new();
    stdout.read_line(&mut ready).unwrap();
    let kernel = Kernel {
        child,
        root: root.clone(),
    };
    assert!(
        ready.contains("\"serving\""),
        "kernel ready: {ready} {}",
        std::fs::read_to_string(base.join("serve.err")).unwrap_or_default()
    );
    // `cardo` in an example is this build, under the scratch root.
    std::fs::write(
        bin.join("cardo"),
        format!("#!/bin/sh\nexec {CARDO} --root {} \"$@\"\n", root.display()),
    )
    .unwrap();
    Command::new("chmod")
        .arg("+x")
        .arg(bin.join("cardo"))
        .status()
        .unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());

    for (i, (title, script)) in blocks.iter().enumerate() {
        let work = base.join(format!("work{i}"));
        std::fs::create_dir_all(&work).unwrap();
        let mut run = Command::new("bash")
            .args(["-e", "-c", script])
            .current_dir(&work)
            .env("PATH", &path)
            .env("K", "app")
            .env("MODS", &mods)
            .env("CARDO_PYTHON", &executable)
            .env("CARDO_PYTHON_PACKAGE", &package)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let started = Instant::now();
        while run.try_wait().unwrap().is_none() {
            if started.elapsed() > Duration::from_secs(60) {
                let _ = run.kill();
                let status = cardo(&["--root", root.to_str().unwrap(), "app", "status"]);
                panic!(
                    "{title}: still running after 60 s\nstatus: {}\nkernel: {}",
                    String::from_utf8_lossy(&status.stdout),
                    std::fs::read_to_string(base.join("serve.err")).unwrap_or_default()
                );
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let out = run.wait_with_output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success(),
            "{title}\n{script}\nstdout: {stdout}\nstderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let shown: Vec<&str> = script
            .lines()
            .filter_map(|line| line.strip_prefix("# → "))
            .collect();
        assert!(!shown.is_empty(), "{title} shows what its call prints");
        for line in shown {
            assert!(
                stdout.lines().any(|printed| printed == line),
                "{title}: the example shows {line}, and the call printed:\n{stdout}"
            );
        }
    }
    drop(kernel);
    drop(stdout);
    let _ = std::fs::remove_dir_all(&base);
}
