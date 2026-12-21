use std::{env, path::Path, path::PathBuf, process::Command};
fn main() {
    for source in [
        "build.rs",
        "../../scripts/author_help.py",
        "../cardo-core/src/schema.rs",
        "../cardo-core/src/registry/declarations.rs",
        "../cardo-app/src/authoring.rs",
        "../cardo-execution/python/cardo",
    ] {
        println!("cargo:rerun-if-changed={source}");
    }
    let output = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("author-help.json");
    let status = Command::new("python3")
        .args(["../../scripts/author_help.py"])
        .arg(output)
        .status()
        .expect("Python 3 generates help from the enforcing declarations");
    assert!(status.success(), "author help generation failed");
    version();
}

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    let text = String::from_utf8(out.stdout).ok()?.trim().to_owned();
    (out.status.success() && !text.is_empty()).then_some(text)
}

/// `cardo --version`: the lattice tag this build is, from `git describe`.
/// A build host that has the commit but not the tags (a remote build mirror)
/// reads `lattice-describe`, which `just install-cli` writes beside this
/// file, when it names the same commit. Outside a checkout the tag is
/// `unknown`.
fn version() {
    let stamp = Path::new("lattice-describe");
    println!("cargo:rerun-if-changed=lattice-describe");
    // A local checkout moves through its refs; a remote build mirror rewrites a
    // detached HEAD on every sync, which must not rebuild every time.
    if let Some(head) = git(&["symbolic-ref", "-q", "HEAD"]) {
        for path in ["HEAD", head.as_str(), "packed-refs", "refs/tags"] {
            if let Some(path) = git(&["rev-parse", "--git-path", path])
                && Path::new(&path).exists()
            {
                println!("cargo:rerun-if-changed={path}");
            }
        }
    }
    let full = git(&["rev-parse", "HEAD"]);
    let commit = git(&["rev-parse", "--short", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let tag = git(&["describe", "--tags", "--match", "lattice-v*"]).or_else(|| {
        let text = std::fs::read_to_string(stamp).ok()?;
        let mut lines = text.lines();
        let (tag, sha) = (lines.next()?.trim(), lines.next()?.trim());
        (Some(sha) == full.as_deref() && !tag.is_empty()).then(|| tag.to_owned())
    });
    println!(
        "cargo:rustc-env=CARDO_LATTICE={}",
        tag.unwrap_or_else(|| "unknown".into())
    );
    println!("cargo:rustc-env=CARDO_COMMIT={commit}");
}
