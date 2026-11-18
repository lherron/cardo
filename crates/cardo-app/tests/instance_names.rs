//! `cardo_app::args::instance_from_path`: the instance a path's file stem
//! gives under `--instance`'s alphabet (docs/cardo-cli.md, `instance_from`).
//! Found by Arris stage 8 (T-13710): "My Board.arris" gave an instance the
//! standard arguments refuse.
use cardo_app::Args;
use cardo_app::args::instance_from_path;
use std::path::Path;

fn derive(path: &str) -> Result<String, String> {
    instance_from_path(Path::new(path))
}

#[test]
fn a_file_stem_becomes_a_valid_instance_name() {
    for (path, name) in [
        ("My Board.arris", "my-board"),
        ("/boards/My Board.arris", "my-board"),
        ("Q3  Plan -- Final.arris", "q3-plan----final"),
        ("Café Board.arris", "caf-board"),
        ("板 board.arris", "board"),
        (".hidden.arris", "hidden"),
        (".board", "board"),
        ("__init__.arris", "init__"),
        ("v1.2 draft!.arris", "v1.2-draft"),
        ("plain.arris", "plain"),
    ] {
        let derived = derive(path).unwrap_or_else(|e| panic!("{path}: {e}"));
        assert_eq!(derived, name, "{path}");
        // The standard arguments accept what the derivation gives.
        Args::parse(&["--instance".into(), derived.clone()])
            .unwrap_or_else(|e| panic!("{path} -> {derived}: {e}"));
    }
}

#[test]
fn a_stem_with_no_letter_or_digit_refuses_with_the_instance_remedy() {
    for path in ["!!!.arris", "板.arris", "---.arris", "/", ""] {
        let refusal = derive(path).expect_err(path);
        assert!(refusal.contains("--instance NAME"), "{path}: {refusal}");
    }
}
