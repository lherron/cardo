use std::{env, path::PathBuf, process::Command};
fn main() {
    for source in [
        "build.rs",
        "../../scripts/author_help.py",
        "../cardo-core/src/schema.rs",
        "../cardo-core/src/registry.rs",
        "../cardo-app/src/dir.rs",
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
}
