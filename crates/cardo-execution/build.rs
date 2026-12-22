use std::{env, fs, path::Path};
fn collect(root: &Path, dir: &Path, entries: &mut Vec<(String, String)>) {
    let mut paths: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    paths.sort();
    for path in paths {
        if path.file_name().unwrap() == "__pycache__" {
            continue;
        }
        if path.is_dir() {
            collect(root, &path, entries);
        } else {
            entries.push((
                path.strip_prefix(root).unwrap().to_str().unwrap().into(),
                path.canonicalize().unwrap().to_str().unwrap().into(),
            ));
        }
    }
}
fn main() {
    let root = Path::new("python/cardo");
    println!("cargo:rerun-if-changed={}", root.display());
    let mut entries = Vec::new();
    collect(root, root, &mut entries);
    let mut code = String::from(
        "/// The embedded `cardo` Python package: each file's path and its bytes.\npub const PACKAGE: &[(&str, &[u8])] = &[\n",
    );
    for (name, path) in entries {
        code.push_str(&format!("({name:?}, include_bytes!({path:?})),\n"));
    }
    code.push_str("];\n");
    fs::write(
        Path::new(&env::var_os("OUT_DIR").unwrap()).join("package.rs"),
        code,
    )
    .unwrap();
}
