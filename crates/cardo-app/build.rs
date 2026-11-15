//! Stamps the registry record's `cardo` member with the commit this crate
//! was built at (design `cardo-lattice-v1.md` §4).

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .filter(|text| !text.is_empty())
}

fn main() {
    for path in ["HEAD", "logs/HEAD"] {
        if let Some(path) = git(&["rev-parse", "--git-path", path]) {
            println!("cargo:rerun-if-changed={path}");
        }
    }
    let sha = git(&["rev-parse", "HEAD"])
        .unwrap_or_else(|| format!("unknown ({})", env!("CARGO_PKG_VERSION")));
    println!("cargo:rustc-env=CARDO_APP_GIT_SHA={sha}");
}
