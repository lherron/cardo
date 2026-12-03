//! One script in the operator's pinned interpreter (lattice §5.7).
use crate::{args::Words, out::Fail};
use std::path::Path;
use std::process::Command;

pub fn run(root: &Path, words: &[String]) -> Result<(), Fail> {
    if words == ["--help"] {
        println!(
            "cardo run [SCRIPT | -] [--timeout SECONDS] [--max-output BYTES] [-- ARG…]\n\
                  Pinned Python with cardo; stdin by default. Default: 120 s, 65536 bytes.\n\
                  Words after -- are the script's own arguments (sys.argv[1:]).\n\
                  Runs: <root>/run/cardo/runs/ (last 50). Exit: 0 success, 1 refusal, 3 timeout, 4 exception."
        );
        return Ok(());
    }
    // Everything after the first `--` belongs to the script, flags included.
    let (words, script_args) = match words.iter().position(|word| word == "--") {
        Some(at) => (&words[..at], &words[at + 1..]),
        None => (words, &[][..]),
    };
    let words = Words::parse("run", words, &["--timeout", "--max-output"], &[])?;
    if words.positional.len() > 1 {
        return Err(Fail::Usage(
            "run takes one script path, or - for stdin; put the script's own arguments after --"
                .into(),
        ));
    }
    let seconds = words.seconds_or("--timeout", 120.0)?;
    let cap: u64 = words
        .one("--max-output")?
        .unwrap_or("65536")
        .parse()
        .map_err(|_| Fail::Usage("--max-output is a nonnegative byte count".into()))?;
    let pin = cardo_app::environment::pinned()
        .map_err(|v| Fail::Refused(serde_json::json!({"code": v["rule"], "message": v["message"], "details": {"violations": [v]}})))?;
    let config = pin.worker("cardo.run", &[]);
    let cli = std::env::current_exe().map_err(|e| Fail::Usage(e.to_string()))?;
    let status = Command::new(config.executable)
        .args(["-u", "-m", "cardo.run", "--root"])
        .arg(root)
        .args([
            "--timeout",
            &seconds.to_string(),
            "--max-output",
            &cap.to_string(),
        ])
        .arg(words.positional.first().map(String::as_str).unwrap_or("-"))
        .arg("--")
        .args(script_args)
        .env("PYTHONPATH", config.python_path)
        .env("CARDO_RUN_CLI", cli)
        .status()
        .map_err(|e| Fail::Usage(format!("run: {e}; check the pinned Python interpreter")))?;
    if status.success() {
        Ok(())
    } else {
        Err(Fail::Script(status.code().unwrap_or(4).clamp(0, 255) as u8))
    }
}
