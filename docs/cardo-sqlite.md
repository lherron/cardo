# One SQLite: the pin rule for products that embed cardo

cardo links exactly one SQLite: the copy that `rusqlite` builds from source with the `bundled` feature. Products that embed cardo (foundry today, HRC and ACP after their ports) link that same copy. This note is the rule that keeps it that way (pre-HRC item A4, T-11410).

## What the workspace pins

- `rusqlite = { version = "0.41", features = ["bundled"] }` in the workspace `Cargo.toml`. This resolves to `libsqlite3-sys` 0.39, which compiles **SQLite 3.54.1**. (0.39 / 0.37 / 3.51.3 until 2026-11-13; moved because Codex 0.169.0, which arris links, requires `libsqlite3-sys` ^0.39.1.)
- The `bundled` build always compiles in **FTS5**, **JSON1**, FTS3, R*Tree, STAT4 and the dbstat vtab (`libsqlite3-sys` `build.rs`, `bundled` arm). No extra feature or `cfg` is needed for FTS5 or JSON1; JSON1 is also built into every SQLite since 3.38.
- `crates/cardo-agent/tests/sqlite_features.rs` creates and queries an FTS5 table (`MATCH`, `bm25`, `snippet`) and uses JSON1 (`json_extract`, `->>`, `json_each`, `json_valid`). A bump that loses either one fails `just check`.

## The rule for an embedding product

1. **Declare `rusqlite` at cardo's version with `features = ["bundled"]`**, and nothing that links another SQLite: no `sqlite3-sys` or system-library build, no `libsqlite3-sys` at a different version, no `bundled-sqlcipher`. Foundry's `Cargo.toml` already follows this.
2. **Change SQLite compile-time options only in cardo.** Cargo unifies features, so a product that turns on a `libsqlite3-sys` feature which changes the C build (`session`, `preupdate_hook`, `unlock_notify`, `column_metadata`, `sqlcipher`) changes the SQLite cardo runs on. Propose the feature in cardo's workspace and add it to the test above. `rusqlite` features that only add Rust API (`functions`, `vtab`, `serde_json`) are fine for a product to add.
3. **Bump in one window.** A `rusqlite` bump lands in cardo first; each embedding product moves its cardo rev and its `rusqlite` line in the same change. `libsqlite3-sys` declares `links = "sqlite3"`, so a product whose `rusqlite` line has drifted to another major fails to resolve. Drift shows up at build time, never at runtime.
4. **A product's other readers need the same features.** Processes outside the daemon that open the product's file (HRC's CLI, prune job and capture verifier; item E4) bring their own SQLite. Before a store uses FTS5 tables, JSON1 in views, indexes or `CHECK` constraints, or a newer file-format feature, check that every reader's SQLite supports it. HRC's TypeScript readers use `bun:sqlite`, which already reads `transcript_turns_fts`.

## Checking a product

`cargo tree -i libsqlite3-sys` in the product shows one `libsqlite3-sys v0.39.x`, reached through both the product's `rusqlite` and cardo's crates.
