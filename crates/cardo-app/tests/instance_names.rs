//! `cardo_app::args::instance_from_path`: the instance a path's file stem
//! gives. Whatever characters the file name holds, the standard arguments
//! accept the result as `--instance`.
use cardo_app::Args;
use cardo_app::args::instance_from_path;
use std::path::Path;

fn derive(path: &str) -> Result<String, String> {
    instance_from_path(Path::new(path))
}

#[test]
fn a_file_stem_becomes_a_valid_instance_name() {
    for (path, name) in [
        ("My Board.json", "my-board"),
        ("/boards/My Board.json", "my-board"),
        ("Q3  Plan -- Final.json", "q3-plan----final"),
        ("Café Board.json", "caf-board"),
        ("板 board.json", "board"),
        (".hidden.json", "hidden"),
        (".board", "board"),
        ("__init__.json", "init__"),
        ("v1.2 draft!.json", "v1.2-draft"),
        ("plain.json", "plain"),
    ] {
        let derived = derive(path).unwrap_or_else(|e| panic!("{path}: {e}"));
        assert_eq!(derived, name, "{path}");
        // The standard arguments accept what the derivation gives.
        Args::parse(&["--instance".into(), derived.clone()])
            .unwrap_or_else(|e| panic!("{path} -> {derived}: {e}"));
    }
}

#[test]
fn a_stem_that_gives_no_usable_name_refuses_with_the_instance_remedy() {
    for path in ["Default.json", "!!!.json", "板.json", "---.json", "/", ""] {
        let refusal = derive(path).expect_err(path);
        assert!(refusal.contains("--instance NAME"), "{path}: {refusal}");
    }
}
