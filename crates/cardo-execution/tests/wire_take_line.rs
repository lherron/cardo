//! The Python wire client returns the same lines however their bytes arrive.

use std::process::Command;

const SCRIPT: &str = r#"
import sys
sys.path.insert(0, sys.argv[1])
from cardo import wire

def receive(data, size):
    transport, lines = wire._Transport(-1, -1, None, lambda: None), []
    for at in range(0, len(data), size):
        transport.buffer += data[at:at + size]
        line = transport.take_line()
        while line is not None:
            lines.append(line)
            line = transport.take_line()
    assert transport.take_line() is None, "a line was left behind"
    return lines, bytes(transport.buffer)

def rows(n):
    return b'{"rows":[' + b",".join(b'{"id":"r%d","text":"Gr\xc3\xbc\xc3\x9fe"}' % i for i in range(n)) + b']}'

large, small = rows(20000), rows(500)
for size in (4096, 8192, 65536, len(large) + 1):
    assert receive(large + b"\n", size) == ([large], b""), size
for size in (1, 7):
    assert receive(small + b"\n", size) == ([small], b""), size

two = b'{"id":1,"ok":true}\n{"id":2,"text":"Gr\xc3\xbc\xc3\x9fe"}\n'
assert receive(two, len(two)) == ([b'{"id":1,"ok":true}', b'{"id":2,"text":"Gr\xc3\xbc\xc3\x9fe"}'], b"")

mixed = two + large + b"\n" + two + b'{"partial"'
for size in (3, 8192, len(mixed)):
    lines, rest = receive(mixed, size)
    assert lines == mixed.split(b"\n")[:-1] and rest == b'{"partial"', size
"#;

#[test]
fn take_line_returns_each_line_whether_it_arrives_in_many_chunks_or_shares_one() {
    let python = std::env::var("CARDO_PROOF_PYTHON").unwrap_or_else(|_| "python3".into());
    let output = Command::new(&python)
        .args([
            "-I",
            "-c",
            SCRIPT,
            concat!(env!("CARGO_MANIFEST_DIR"), "/python"),
        ])
        .output()
        .unwrap_or_else(|error| panic!("could not run {python}: {error}"));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn windows_registry_never_signals_a_process() {
    let live = include_str!("../python/cardo/live.py");
    assert!(!live.contains("os.kill("));
    let registry = include_str!("../python/cardo/_registry.py");
    let (windows, _) = registry.split_once("\nelse:\n    import fcntl").unwrap();
    assert!(!windows.contains("os.kill("));
}
