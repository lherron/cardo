//! The workspace's one bundled SQLite carries FTS5 and JSON1 (pre-HRC A4,
//! docs/cardo-embedding-guide.md §8). HRC's `transcript_turns_fts` and every product that
//! embeds cardo depend on both, so a rusqlite or libsqlite3-sys bump that
//! drops either one fails here.
use rusqlite::Connection;

#[test]
fn bundled_sqlite_has_fts5_and_json1() {
    let db = Connection::open_in_memory().unwrap();

    let options: Vec<String> = db
        .prepare("PRAGMA compile_options")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        options.iter().any(|o| o == "ENABLE_FTS5"),
        "bundled SQLite lacks FTS5: {options:?}"
    );

    // FTS5: an external-content-shaped table like transcript_turns_fts,
    // queried with MATCH and ranked by bm25.
    db.execute_batch(
        "CREATE VIRTUAL TABLE turns_fts USING fts5(session_id UNINDEXED, body);
         INSERT INTO turns_fts(session_id, body) VALUES
           ('s1', 'the projector replays hrc events from the ledger'),
           ('s2', 'a durable timer fires once on start'),
           ('s3', 'replay past the ring for durable sources');",
    )
    .unwrap();
    let hits: Vec<(String, f64)> = db
        .prepare("SELECT session_id, bm25(turns_fts) FROM turns_fts WHERE turns_fts MATCH ?1 ORDER BY session_id")
        .unwrap()
        .query_map(["replay*"], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let ids: Vec<&str> = hits.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, ["s1", "s3"]);
    assert!(hits.iter().all(|(_, rank)| *rank < 0.0), "{hits:?}");
    let snippet: String = db
        .query_row(
            "SELECT snippet(turns_fts, 1, '[', ']', '…', 4) FROM turns_fts WHERE turns_fts MATCH 'timer'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(snippet.contains("[timer]"), "{snippet}");

    // JSON1: scalar extraction, table-valued json_each, and the -> / ->> operators.
    let (kind, seq): (String, i64) = db
        .query_row(
            "SELECT json_extract(?1, '$.kind'), ?1 ->> '$.seq'",
            [r#"{"kind":"turn.appended","seq":42,"tags":["a","b"]}"#],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((kind.as_str(), seq), ("turn.appended", 42));
    let tags: Vec<String> = db
        .prepare("SELECT value FROM json_each(?1, '$.tags') ORDER BY key")
        .unwrap()
        .query_map([r#"{"tags":["a","b"]}"#], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(tags, ["a", "b"]);
    let valid: bool = db
        .query_row(
            "SELECT json_valid('{\"x\":1}') AND NOT json_valid('{x')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(valid);
}
