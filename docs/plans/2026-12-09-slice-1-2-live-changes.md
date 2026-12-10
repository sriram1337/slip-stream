# Slice 1.2: Live Changes from Postgres to a File Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `slip-stream run` follows one Postgres table through logical replication and appends every committed change to a JSON-lines file, in commit order, exactly once, across crashes and restarts.

**Architecture:** A Postgres source (`pgwire-replication` for the connection, our own `pgoutput` decoder) runs startup checks on a gated replication session, then turns the stream into Arrow change batches. A generic engine loop moves source events into a destination and confirms positions back to the source only after the destination has flushed them. The Postgres source implements the `Source` trait, and nothing outside `src/source/postgres/` names it except the one `match` on the source kind in `run.rs`, so another source with the same shape plugs in there. The `jsonl` destination owns the file: it locks it, recovers its tail, writes lines, and reports what it durably holds.

**Tech Stack:** Rust 1.100 (edition 2024); existing clap, toml, url, percent-encoding, strsim; new: pgwire-replication 0.5, tokio 1, arrow-array 60 and arrow-schema 60, serde_json 1, bytes 1. Dev: tempfile 3.27, postgres 0.19 (test setup only).

**Spec:** `docs/specs/2026-12-09-slice-1-2-live-changes-design.md`

## Global Constraints

- Cargo is not on the agent shell's PATH. Start every shell with `export PATH="$HOME/.cargo/bin:$PATH"`.
- Rust 1.100 stable, edition 2024, `rust-version = "1.100"`. No `rust-toolchain.toml`.
- New `[dependencies]`, exactly: `pgwire-replication = "0.5"` (default features), `tokio = { version = "1", features = ["rt-multi-thread", "macros", "time", "signal", "sync"] }`, `arrow-array = "60"`, `arrow-schema = "60"` (DataFusion 56 uses arrow 60.1), `serde_json = "1"`, `bytes = "1"`. New `[dev-dependencies]`: `postgres = "0.19"`, used only by tests to set up the throwaway server and write workloads. No `tokio-postgres` or DataFusion in `[dependencies]`. No logging crate: log lines are `eprintln!`.
- slip-stream never runs SQL that changes the source. Its only statements are `SELECT`, `SHOW`, `IDENTIFY_SYSTEM`, and `START_REPLICATION`.
- No secret appears in stdout, stderr, an error message, or `Debug` output (rules from slice 1.1 stand). Messages never quote a value read from the environment, a password, or a URL value. They may quote key names, section labels, valid variable names, slot, publication and table names, positions, paths from the config file, and server error text (Postgres never repeats a password).
- Never call `std::env::set_var`. Library tests pass a `HashMap<String, OsString>` as the environment; binary tests use `Command::env_clear().envs(..)`.
- Tests are Unix-only. Tests that need Postgres find its programs through `SLIP_STREAM_PG_BIN`, else `pg_config --bindir` on the `PATH`, and fail (never skip) when neither works, with a message naming `SLIP_STREAM_PG_BIN`.
- Minimum Postgres version 14 (`server_version_num >= 140000`). The suite must pass on 14 and on a current version (18 or later).
- The source connection pins `-c DateStyle=ISO -c IntervalStyle=postgres -c TimeZone=UTC -c extra_float_digits=3 -c bytea_output=hex` through the startup `options`, sets `application_name` to `slip-stream` unless the URL names one, uses `start_lsn` `Lsn::ZERO`, and sets `status_interval` to 1 second.
- Timings: flush no later than 100 ms after the first unflushed marker; write a progress marker after 10 s without a commit marker. Change batches hold at most 1024 rows. The tail recovery scan gives up after 1,000,000 markers above the slot's position.
- Each task ends with `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` passing.
- Commit messages: a short imperative sentence, like the existing history, ending with the Co-Authored-By trailer your session supplies.

## Review Focus

1. Table and schema names that need quoting in SQL (`"Order Lines"`, `Sales.Orders`): config matching is exact, catalog queries use escaped literals, and every SQL fix in a message quotes identifiers that need it. Tests: `sql_quotes_identifiers_only_when_needed` (Task 1), `a_table_whose_name_needs_quoting_streams` (Task 10).
2. A single transaction of tens of thousands of rows: lines are written as they arrive, batches stay at 1024 rows, and a crash in the middle leaves a tail that recovery cuts without a byte cap. Tests: `a_large_transaction_streams_in_batches` (Task 10), `a_long_partial_transaction_is_cut_without_a_byte_cap` (Task 9).
3. The walsender connection killed mid-stream (`pg_terminate_backend`): the process exits 1 with the lost-stream message, and a restart resumes without duplicates. Test: `a_killed_walsender_exits_1_and_a_restart_resumes` (Task 10).
4. Values and names with quotes, backslashes, newlines, and non-ASCII text: every change stays one valid JSON line. Tests: `special_characters_stay_on_one_valid_line` (Task 8), `typed_and_text_values_are_written_as_specified` (Task 10).
5. A new (moved-aside) file with a slot that has already advanced: the file starts at the slot's position with a fresh header and is not treated as a gap. Test: `a_new_file_starts_at_the_slots_position` (Task 10).
6. The source contract is the `Source` trait and its doc comments, not Postgres behavior: the engine and `run_with` use only the trait; the `Begin`, `Commit` and `Progress` position rules are written on `SourceEvent`; and only `run_pipeline`'s source-kind `match` names `PostgresSource`. Check: the `grep` in Task 12, Step 5.

---

## File Structure

```
Cargo.toml                          new dependencies
.gitignore                          + /example/changes.jsonl
example/pipeline.toml               jsonl destination; table, publication, slot
src/lib.rs                          + position, change, source, dest, engine, run
src/main.rs                         runs the pipeline on a tokio runtime; signals; exit codes
src/position.rs                     Position: an ordered source position, shown as X/Y
src/change.rs                       Arrow change format: ChangeBatch, builder, Op, ValueRef
src/config/names.rs                 + TableName, slot and publication name rules, sql quoting
src/config/postgres.rs              + Tls, SslMode, RootCert, URL parameters, application_name
src/config/mod.rs                   + PostgresSourceConfig (table, publication, slot)
src/summary.rs                      + sslmode column, table line
src/source/mod.rs                   Source contract: Source, SourceEvent, StreamIdentity
src/source/postgres/mod.rs          PostgresSource: connect + checks; Source (start, next, confirm, shutdown)
src/source/postgres/connect.rs      ReplicationConfig from config; error classification
src/source/postgres/checks.rs       catalog queries and CheckError (S1–S17)
src/source/postgres/pgoutput.rs     pgoutput protocol 1 decoder
src/source/postgres/mapper.rs       ChangeMapper: replication events -> SourceEvents; StreamError
src/dest/mod.rs                     Destination contract
src/dest/jsonl/mod.rs               JsonlFile: lock, open, write, flush; FileError (F1–F7)
src/dest/jsonl/lines.rs             line encoding and parsing; RFC 3339 timestamps
src/dest/jsonl/recover.rs           tail recovery
src/engine.rs                       generic stream loop, Timings, EngineError
src/run.rs                          run_pipeline: picks the source by kind (the only code outside src/source/postgres that names it); run_with: the generic run; RunError
tests/support/mod.rs                + config fixture keys; pub mod pg; pub mod stream
tests/support/pg.rs                 throwaway Postgres servers
tests/support/stream.rs             pipeline fixture for a server; file reading helpers
tests/checks.rs                     startup checks against real servers
tests/source.rs                     PostgresSource against a real server
tests/stream.rs                     end-to-end runs of the binary
tests/kill.rs                       the kill test
docs/postgres-source-setup.md       the source-setup guide
```

---

### Task 1: Source settings: table, publication, slot

**Files:**
- Modify: `src/config/names.rs`, `src/config/mod.rs`, `src/summary.rs`, `example/pipeline.toml`, `.gitignore`
- Test: `src/config/names.rs`, `src/summary.rs`, `tests/support/mod.rs`, `tests/support/cases.rs`, `tests/load.rs`, `tests/cli.rs`

**Interfaces:**
- Produces (`src/config/names.rs`, re-exported from `config`):
  - `#[derive(Debug, Clone, PartialEq, Eq, Hash)] pub struct TableName { pub schema: String, pub name: String }`
  - `TableName::parse(text: &str) -> Option<TableName>`: one part means schema `public`; two parts split on the only `.`; each part 1 to 63 bytes; more than one `.` or an empty part is `None`.
  - `impl Display for TableName`: `{schema}.{name}`, unquoted.
  - `TableName::sql(&self) -> String`: each part passed through `quote_ident`, joined by `.`.
  - `pub fn quote_ident(part: &str) -> String`: unchanged when it matches `[a-z_][a-z0-9_]*`, else wrapped in `"` with inner `"` doubled.
  - `pub fn is_valid_slot_name(name: &str) -> bool`: 1 to 63 bytes of `[a-z0-9_]` (Postgres's rule; a digit may come first).
- Produces (`src/config/mod.rs`):
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct PostgresSourceConfig { pub conn: PostgresConn, pub table: TableName, pub publication: String, pub slot: String }`
  - `SourceKind::Postgres(PostgresSourceConfig)` (was `PostgresConn`).
  - `parse_postgres` gains a parameter `extra_keys: &[&str]` that is added to the keys `finish` allows. The source passes `["table", "publication", "slot"]`; destinations pass `[]`.

Messages (exact), each at the value's span:
- ``"`slot` in {label} is not a valid slot name: use lowercase letters, digits, or underscores, at most 63 characters"``
- ``"`publication` in {label} is not a valid publication name: use lowercase letters, digits, or underscores, at most 63 characters"`` (same character rule as slots)
- ``"`table` in {label} must be `table` or `schema.table`, each part at most 63 bytes"``

Summary: a line after `destination`: `  {"table":<13}{table}  publication {publication}  slot {slot}`.

- [ ] **Step 1: Write the failing tests**

In `src/config/names.rs`:

```rust
#[test]
fn table_names_parse_with_public_as_the_default_schema() {
    let t = TableName::parse("orders").unwrap();
    assert_eq!((t.schema.as_str(), t.name.as_str()), ("public", "orders"));
    assert_eq!(TableName::parse("Sales.Order Lines").unwrap().to_string(), "Sales.Order Lines");
    for bad in ["", ".x", "x.", "a.b.c", &"x".repeat(64)] {
        assert!(TableName::parse(bad).is_none(), "{bad}");
    }
}

#[test]
fn sql_quotes_identifiers_only_when_needed() {
    assert_eq!(TableName::parse("public.orders").unwrap().sql(), "public.orders");
    assert_eq!(TableName::parse("Sales.Order \"Lines\"").unwrap().sql(), "\"Sales\".\"Order \"\"Lines\"\"\"");
}

#[test]
fn slot_names_follow_postgres() {
    assert!(is_valid_slot_name("slip_stream_app") && is_valid_slot_name("1slot"));
    for bad in ["", "Slot", "my-slot", &"x".repeat(64)] {
        assert!(!is_valid_slot_name(bad), "{bad}");
    }
}
```

In `tests/support/mod.rs`, add to the source block of `VALID_CONFIG`, after `password_env` (new lines 11 to 13), and to `SOURCE_BLOCK`:

```toml
table        = "public.orders"
publication  = "slip_stream"
slot         = "slip_stream_app"
```

Every expected `line N` with `N >= 11` in `tests/support/cases.rs`, `tests/load.rs`, and `tests/cli.rs` moves by 3, and the doc comments on `SOURCE_BLOCK` and `DESTINATION_BLOCK` become "Lines 4 to 14" and "Lines 15 to 17". Add cases to `cases.rs`:

```rust
Case { name: "invalid slot name", setup: |f| f.replace("\"slip_stream_app\"", "\"my-slot\""),
       expect: "line 13: `slot` in [source.app] is not a valid slot name: use lowercase letters, digits, or underscores, at most 63 characters" },
Case { name: "invalid publication name", setup: |f| f.replace("\"slip_stream\"\n", "\"Slip\"\n"),
       expect: "line 12: `publication` in [source.app] is not a valid publication name: use lowercase letters, digits, or underscores, at most 63 characters" },
Case { name: "invalid table", setup: |f| f.replace("\"public.orders\"", "\"a.b.c\""),
       expect: "line 11: `table` in [source.app] must be `table` or `schema.table`, each part at most 63 bytes" },
Case { name: "missing slot", setup: |f| f.replace("slot         = \"slip_stream_app\"\n", ""),
       expect: "line 4: [source.app] is missing required key `slot`" },
Case { name: "table on a destination", setup: |f| f.replace("url_env = \"SEARCH_DATABASE_URL\"\n", "url_env = \"SEARCH_DATABASE_URL\"\ntable = \"t\"\n"),
       expect: "line 18: unknown key `table` in [destination.search]" },
```

In `tests/load.rs` `the_valid_fixture_loads`, expect `SourceKind::Postgres(PostgresSourceConfig { conn: …as before…, table: TableName { schema: "public".into(), name: "orders".into() }, publication: "slip_stream".into(), slot: "slip_stream_app".into() })`.

In `src/summary.rs` and `tests/cli.rs`, every expected summary gains `"  table        public.orders  publication slip_stream  slot slip_stream_app\n"` after the destination line. `sample()` in `summary.rs` uses the same three values.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test`
Expected: FAIL: compile errors for `TableName`, `PostgresSourceConfig`, `is_valid_slot_name`.

- [ ] **Step 3: Implement**

Add the types and checks above. `load_source` reads `table`, `publication`, `slot` with `required_string` and reports the messages above. Update `summary::render` for the table line. Update `example/pipeline.toml`: keep the source, add the three keys, and replace the destination with `[destination.out]`, `kind = "jsonl"`, `path = "./changes.jsonl"`. Add `/example/changes.jsonl` to `.gitignore`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test && cargo run -q -- run --config example/pipeline.toml`
Expected: all pass. The example prints a summary with the `table` line (with `APP_PG_PASSWORD` set in the shell).

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Add table, publication, and slot to the source config"
```

---

### Task 2: TLS settings and URL parameters

**Files:**
- Modify: `src/config/postgres.rs`, `src/config/mod.rs`, `src/summary.rs`
- Test: `src/config/postgres.rs`, `src/summary.rs`, `tests/support/cases.rs`, `tests/load.rs`, `tests/cli.rs`

**Interfaces:**
- Produces (`src/config/postgres.rs`, re-exported from `config`):
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)] pub enum SslMode { Disable, #[default] Prefer, Require, VerifyCa, VerifyFull }`. `Display` gives `disable`, `prefer`, `require`, `verify-ca`, `verify-full`. `SslMode::parse(&str) -> Option<SslMode>`.
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub enum RootCert { File(PathBuf), System }`
  - `#[derive(Debug, Clone, PartialEq, Eq, Default)] pub struct Tls { pub mode: SslMode, pub root_cert: Option<RootCert> }`
  - `PostgresConn` loses `params` and gains `pub tls: Tls` and `pub application_name: Option<String>`.
  - `parse_postgres(ctx, section, env, base: &Path, extra_keys)`. `base` resolves relative `sslrootcert` paths against the config file's folder.
- `POSTGRES_KEYS` gains `sslmode` and `sslrootcert`.

Rules:
- **Fields form:** keys `sslmode` and `sslrootcert`. **URL forms:** query parameters of the same names. The keys used with a URL form are an error.
- **Honored parameters:** `sslmode`, `sslrootcert`, `application_name`, and, in `url_env` URLs only, `password`. A `password` parameter is the password and overrides one in the user part. Any other parameter is an error, including `sslpassword` in `url_env`. In `url`, the existing "contains a password" message still wins for `password` and `sslpassword`.
- Check the URL's host, user, and database (the existing 1.1 messages) before its parameters.
- **TLS rules:**
  - `require` with an `sslrootcert` is kept as given and mapped to verify-ca in Task 5.
  - `verify-ca` and `verify-full` need an `sslrootcert`.
  - `sslrootcert` `system` needs `verify-full`; with no `sslmode` given, `system` sets it.
  - An `sslrootcert` with `disable` or `prefer` is an error.
  - An `sslrootcert` file must be readable.

Where-phrase `{W}`: `{label}` (fields form), ``the `url` in {label}``, or ``{VAR} (named by `url_env` in {label})``. Messages (exact), at the key's span (fields form) or the `url`/`url_env` value's span:
- ``"`sslmode` in {label} only works with `host`, `database`, and `user`: with a URL, use its `sslmode` parameter"`` (same with `sslrootcert`)
- ``"{W} has an sslmode that is not one of: disable, prefer, require, verify-ca, verify-full"``
- ``"{W} has parameter `{name}`, which slip-stream does not support"``
- ``"{W} sets sslmode {mode}, which needs `sslrootcert`: a PEM file of trusted root certificates, or `system`"``
- ``"{W} sets sslrootcert system, which needs sslmode verify-full"``
- ``"{W} sets `sslrootcert` with sslmode {mode}, where it has no effect: use require, verify-ca, or verify-full"``
- ``"`sslrootcert` {path} in {label} cannot be read: {error}"`` (fields form and `url`, with the resolved path). For `url_env`: ``"{W} names an `sslrootcert` file that cannot be read"``.

Summary: postgres rows gain a fifth column `sslmode {mode}`. Widths are computed over the first four columns, as for the first three today. The jsonl row leaves it empty.

- [ ] **Step 1: Write the failing tests**

Replace the two 1.1 tests that read `params`:

```rust
#[test]
fn url_env_takes_the_whole_connection_from_the_environment() {
    let url = "postgres://app%40corp:p%40ss@[::1]:6543/my%20db?sslmode=require&password=q&application_name=a+b%2Bc%20d";
    let (c, p) = conn("kind = \"postgres\"\nurl_env = \"DB_URL\"\n", &[("DB_URL", url)]);
    assert!(p.is_empty(), "{p:?}");
    let c = c.unwrap();
    assert_eq!((c.user.as_str(), c.host.as_str(), c.port, c.database.as_str()), ("app@corp", "[::1]", 6543, "my db"));
    assert_eq!(c.password.as_ref().map(Secret::expose), Some("q"));
    assert_eq!(c.tls, Tls { mode: SslMode::Require, root_cert: None });
    assert_eq!(c.application_name.as_deref(), Some("a+b+c d"));
    let debug = format!("{c:?}");
    assert!(!debug.contains("p@ss") && !debug.contains("\"q\""), "{debug}");
}

#[test]
fn parameters_slip_stream_does_not_act_on_are_refused() {
    for (param, name) in [("sslpassword=x", "sslpassword"), ("flag", "flag"), ("connect_timeout=5", "connect_timeout")] {
        let (c, p) = conn("kind = \"postgres\"\nurl_env = \"DB_URL\"\n", &[("DB_URL", &format!("postgres://u@h/d?{param}"))]);
        assert!(c.is_none());
        assert_eq!(p, [format!("line 2: DB_URL (named by `url_env` in [source.app]) has parameter `{name}`, which slip-stream does not support")]);
    }
}

#[test]
fn tls_follows_libpq_where_it_can_and_refuses_the_rest() {
    // fields form, sslrootcert relative to the config folder (the test's `base`)
    // verify-full + file -> Tls { VerifyFull, Some(File(base/ca.pem)) }
    // sslrootcert = "system" without sslmode -> Tls { VerifyFull, Some(System) }
    // require + file -> Tls { Require, Some(File(..)) }
    // verify-ca without sslrootcert -> "line 2: [source.app] sets sslmode verify-ca, which needs `sslrootcert`: a PEM file of trusted root certificates, or `system`"
    // system with require -> "… sets sslrootcert system, which needs sslmode verify-full"
    // file with prefer -> "… sets `sslrootcert` with sslmode prefer, where it has no effect: use require, verify-ca, or verify-full"
    // sslmode = "verify_full" -> "line 2: [source.app] has an sslmode that is not one of: disable, prefer, require, verify-ca, verify-full"
    // missing file -> "line 2: `sslrootcert` {base}/missing.pem in [source.app] cannot be read: No such file or directory (os error 2)"
    // url form with sslmode key -> "line 3: `sslmode` in [source.app] only works with `host`, `database`, and `user`: with a URL, use its `sslmode` parameter"
}
```

Write that last test as one assertion per commented line. The `conn` helper gains a `base` tempdir holding `ca.pem`.

In `tests/support/cases.rs` add one case per new message. In `tests/load.rs`, expect the destination `tls: Tls { mode: SslMode::Require, root_cert: None }` and the source `Tls::default()`. In `summary.rs` and `tests/cli.rs`, the spec example becomes:

```
  source       app     postgres  replicator@db.internal:5432/app    password from $APP_PG_PASSWORD  sslmode prefer
  destination  search  postgres  search@pg.example.com:5432/search  from $SEARCH_DATABASE_URL       sslmode require
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test`
Expected: FAIL: compile errors for `Tls`, `SslMode`, `application_name`.

- [ ] **Step 3: Implement**

`parse_url` returns the parameters as plain `(String, String)` pairs. A new function applies the honored parameters and reports the rest. TLS rules are checked in one place for all three forms, with the where-phrase passed in. Keep `query_params`'s libpq decoding (keeps `+`).

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Add TLS settings and refuse URL parameters slip-stream does not act on"
```

---

### Task 3: Positions and the Arrow change format

**Files:**
- Create: `src/position.rs`, `src/change.rs`
- Modify: `Cargo.toml` (arrow-array, arrow-schema), `src/lib.rs`

**Interfaces:**
- Produces (`src/position.rs`):
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)] pub struct Position(pub u64)`
  - `Display`: `{high32:X}/{low32:X}`, as Postgres writes LSNs. `FromStr` parses the same form (hex either case). The error type is `ParsePositionError`.
- Produces (`src/change.rs`):
  - `pub const OP_COLUMN: &str = "_slip_stream_op";` with type `UInt8`. `pub const KEY_METADATA: &str = "slip_stream.key";` is field metadata on each key column, valued at its 0-based place in key order.
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq)] #[repr(u8)] pub enum Op { Upsert = 0, Delete = 1 }`
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum ValueKind { Int16, Int32, Int64, Boolean, Text }`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct ColumnSpec { pub name: String, pub kind: ValueKind }`
  - `#[derive(Debug, Clone, Copy, PartialEq)] pub enum ValueRef<'a> { Null, Int(i64), Bool(bool), Text(&'a str) }`
  - `pub struct ChangeBatchBuilder`, with:
    - `new(columns: &[ColumnSpec], key: &[usize]) -> Self`: `key` holds column indices in key order;
    - `push(&mut self, op: Op, values: &[ValueRef<'_>])`: one value per column; panics on a kind mismatch;
    - `len(&self) -> usize`, `is_empty(&self) -> bool`;
    - `finish(&mut self, table: &TableName) -> ChangeBatch`: resets the builder.
  - `#[derive(Debug, Clone)] pub struct ChangeBatch { pub table: TableName, pub batch: RecordBatch }`, with:
    - `num_rows(&self) -> usize`, `op(&self, row: usize) -> Op`;
    - `columns(&self) -> Vec<&str>`: table columns, without the op column;
    - `key(&self) -> Vec<usize>`: table-column indices, in key order, read from the metadata;
    - `value(&self, column: usize, row: usize) -> ValueRef<'_>`: `column` indexes table columns.
  - `pub const BATCH_ROWS: usize = 1024;`

- [ ] **Step 1: Write the failing tests**

```rust
// src/position.rs
#[test]
fn positions_print_and_parse_like_postgres_lsns() {
    assert_eq!(Position(0x16B3748).to_string(), "0/16B3748");
    assert_eq!(Position((0x1 << 32) | 0xA).to_string(), "1/A");
    assert_eq!("0/16b3748".parse::<Position>().unwrap(), Position(0x16B3748));
    assert!("16B3748".parse::<Position>().is_err() && "0/".parse::<Position>().is_err());
    assert!(Position(1) < Position(2));
}

// src/change.rs
#[test]
fn a_batch_holds_ops_typed_columns_and_its_key() {
    let cols = [spec("id", ValueKind::Int64), spec("flag", ValueKind::Boolean), spec("name", ValueKind::Text), spec("n", ValueKind::Int16)];
    let mut b = ChangeBatchBuilder::new(&cols, &[0]);
    b.push(Op::Upsert, &[ValueRef::Int(42), ValueRef::Bool(true), ValueRef::Text("Ada"), ValueRef::Null]);
    b.push(Op::Delete, &[ValueRef::Int(17), ValueRef::Null, ValueRef::Null, ValueRef::Null]);
    let batch = b.finish(&TableName::parse("public.t").unwrap());
    assert!(b.is_empty());
    assert_eq!((batch.num_rows(), batch.op(0), batch.op(1)), (2, Op::Upsert, Op::Delete));
    assert_eq!(batch.columns(), ["id", "flag", "name", "n"]);
    assert_eq!(batch.key(), [0]);
    assert_eq!(batch.value(2, 0), ValueRef::Text("Ada"));
    assert_eq!(batch.value(3, 0), ValueRef::Null);
    assert_eq!(batch.batch.schema().field(0).name(), OP_COLUMN);
    assert_eq!(batch.batch.schema().field(4).data_type(), &arrow_schema::DataType::Int16);
}

#[test]
fn a_compound_key_keeps_its_order() {
    // columns a, b, c with key [2, 0] -> key() == [2, 0]
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test position change`
Expected: FAIL: modules do not exist.

- [ ] **Step 3: Implement** both modules with the interfaces above, using `arrow_array` builders (`UInt8Builder`, `Int16Builder`, `Int32Builder`, `Int64Builder`, `BooleanBuilder`, `StringBuilder`). Every field is nullable except the op column.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test position change`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Add source positions and the Arrow change format"
```

---

### Task 4: Decoding pgoutput

**Files:**
- Create: `src/source/mod.rs` (module declarations only for now), `src/source/postgres/mod.rs` (declarations), `src/source/postgres/pgoutput.rs`
- Modify: `Cargo.toml` (bytes), `src/lib.rs`

**Interfaces:**
- Produces (`src/source/postgres/pgoutput.rs`). These are messages of `pgoutput` protocol version 1 that arrive as `XLogData` payloads. Begin, Commit and logical messages are parsed by `pgwire-replication` and never reach this decoder.
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub enum Datum { Null, Unchanged, Text(Bytes) }`
  - `pub type Tuple = Vec<Datum>;`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub enum OldTuple { Key(Tuple), Full(Tuple) }`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct RelColumn { pub name: String, pub type_oid: u32, pub is_key: bool }`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct Relation { pub id: u32, pub namespace: String, pub name: String, pub replica_identity: u8, pub columns: Vec<RelColumn> }`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub enum Message { Relation(Relation), Insert { rel: u32, new: Tuple }, Update { rel: u32, old: Option<OldTuple>, new: Tuple }, Delete { rel: u32, old: OldTuple }, Truncate { rels: Vec<u32> }, Ignored }`. Type (`Y`) and Origin (`O`) messages are `Ignored`.
  - `pub fn decode(data: &Bytes) -> Result<Message, String>`: the error text says what was malformed. It never includes value bytes.

Wire format, all integers big-endian:
- **Relation** `R`: `u32` id, cstring namespace, cstring name, `u8` replica identity, `u16` column count. Each column: `u8` flags (bit 1 = key), cstring name, `u32` type oid, `i32` typmod.
- **Insert** `I`: `u32` rel, `N`, tuple.
- **Update** `U`: `u32` rel, an optional (`K` or `O`, tuple), then `N`, tuple.
- **Delete** `D`: `u32` rel, `K` or `O`, tuple.
- **Truncate** `T`: `u32` count, `u8` options, then that many `u32` rels.
- **Tuple:** `u16` count, then each column is `n` (null), `u` (unchanged), or `t` followed by `u32` length and that many bytes. `b` (binary) is an error, since binary mode is never requested.

- [ ] **Step 1: Write the failing tests**

Build payloads with a small test-only encoder in the test module (`fn rel(...) -> Bytes`, `fn tuple(&[Option<&str>]) -> Vec<u8>` with a `"\u{0}unchanged"` marker for `u`, and so on).

```rust
#[test] fn decodes_a_relation_with_key_flags()                   // id, namespace, name, b'f', two columns, is_key true/false
#[test] fn decodes_insert_update_delete_and_truncate()           // one of each; Update with O old tuple, with K old tuple, and with none
#[test] fn decodes_null_unchanged_and_text_datums()              // [Null, Unchanged, Text("é\n\"")]
#[test] fn type_and_origin_messages_are_ignored()
#[test] fn truncated_and_unknown_messages_are_errors() {
    // every prefix of a valid Insert payload -> Err; tag b'Z' -> Err("unknown pgoutput message type 'Z'")
    // a 'b' datum -> Err containing "binary"
}
```

- [ ] **Step 2: Run the tests to verify they fail.** Run: `cargo test pgoutput`. Expected: FAIL (no module).
- [ ] **Step 3: Implement `decode`** with a cursor over the bytes. Use `Bytes::slice` for text datums so values are not copied.
- [ ] **Step 4: Run the tests to verify they pass.** Run: `cargo test pgoutput`. Expected: PASS.
- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Add a pgoutput protocol 1 decoder"
```

---

### Task 5: Connecting, server checks, and the throwaway Postgres

**Files:**
- Create: `src/source/postgres/connect.rs`, `src/source/postgres/checks.rs` (S1–S5 now), `src/run.rs`, `tests/support/pg.rs`, `tests/support/stream.rs`, `tests/checks.rs`
- Modify: `Cargo.toml` (pgwire-replication, tokio, postgres dev-dep), `src/lib.rs`, `src/main.rs`, `src/source/mod.rs`, `src/source/postgres/mod.rs`, `tests/support/mod.rs`, `tests/cli.rs`

**Interfaces:**
- Produces (`src/source/mod.rs`):
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct StreamIdentity { pub names: Vec<(&'static str, String)>, pub timeline: u32, pub confirmed: Position }`. For Postgres, `names` is `[("system_id", …), ("database", …), ("table", "public.orders"), ("slot", …)]` and `confirmed` is the slot's `confirmed_flush_lsn`.
- Produces (`src/source/postgres/mod.rs`): `pub struct PostgresSource`, with:
  - `pub async fn connect(config: &PostgresSourceConfig) -> Result<PostgresSource, CheckError>`: the server checks for now; Task 6 adds the rest;
  - `pub fn endpoint(&self) -> &Endpoint` and `pub fn server_version(&self) -> &str`.
- Produces (`src/run.rs`):
  - `#[derive(Debug)] pub enum RunError { DestinationNotSupported { name: String }, Source(Box<dyn std::error::Error + Send + Sync>) }`. Task 10 adds `File`. `Source` holds any source's error, its startup checks included, so `RunError` names no Postgres type. `Display` delegates; `DestinationNotSupported` reads `[destination.{name}] is a postgres destination, which slip-stream cannot write to yet: use a jsonl destination`.
  - `pub async fn run_pipeline(pipeline: &Pipeline) -> Result<(), RunError>`: refuses a non-jsonl destination, then `match`es `pipeline.source.kind`. The `SourceKind::Postgres(config)` arm calls `PostgresSource::connect(config)`, boxing a `CheckError` into `RunError::Source`, and returns `Ok`. This `match` is the only code outside `src/source/postgres/` that names the Postgres source; a new source kind adds an arm. Task 10 gives it the rest.
- Produces (`tests/support/mod.rs`): `pub fn assert_no_secrets(out: &Output)`, moved from `tests/cli.rs`. `SECRETS` gains `PG_PASSWORD`.
- Produces (`src/source/postgres/connect.rs`):
  - `pub fn replication_config(source: &PostgresSourceConfig) -> ReplicationConfig`
    - TLS mapping:
      - `Disable` → `TlsConfig::disabled()`;
      - `Prefer` → `TlsConfig { mode: Prefer, ..Default::default() }`;
      - `Require` without a root → `TlsConfig::require()`;
      - `Require` with a file → `TlsConfig::verify_ca(Some(file))`;
      - `VerifyCa` with a file → `TlsConfig::verify_ca(Some(file))`;
      - `VerifyFull` with a file → `TlsConfig::verify_full(Some(file))`;
      - `VerifyFull` with `System` → `TlsConfig::verify_full(None)`.
    - A host that starts with `/` uses `ReplicationConfig::unix`.
    - Also applies the startup options, `application_name`, `status_interval` and `start_lsn` from Global Constraints.
  - `pub struct Endpoint { pub user: String, pub host: String, pub port: u16, pub database: String }` with `Display` `{user}@{host}:{port}/{database}`.
  - `pub fn sqlstate(error: &PgWireError) -> Option<&str>`: for `PgWireError::Server(text)`, the code in its trailing `(SQLSTATE xxxxx)`.
  - `pub fn classify_connect(error: PgWireError, at: &Endpoint) -> CheckError`:
    - `Server` with 28P01 or 28000, and `Auth`, → `LoginRejected`;
    - `Server` with 42501 → `NoReplicationRole`;
    - anything else → `CannotConnect`, with the error's `Display` as the reason.
- Produces (`src/source/postgres/checks.rs`): `#[derive(Debug)] pub enum CheckError` with all variants from the table below. Task 6 fills in S6 to S17. `impl Display` uses the exact templates; `impl std::error::Error`.
  - `pub fn sql_literal(text: &str) -> String`: wraps in `'` and doubles inner `'`.
  - `pub fn check_version(version_num: u32, at: &Endpoint, version: &str) -> Result<(), CheckError>`: below 140000 is `ServerTooOld`.
- Produces (`tests/support/pg.rs`):
  - `pub struct PgServer { pub port: u16, pub dir: PathBuf, pub version_num: u32, … }`;
  - `PgServer::shared() -> &'static PgServer`: one server per test binary, started once through `OnceLock`;
  - `PgServer::start(initdb_args: &[&str], settings: &[(&str, &str)]) -> PgServer`: a dedicated server, stopped on drop;
  - `admin(&self) -> postgres::Client`: superuser `postgres` over the Unix socket, database `slip`;
  - `admin_db(&self, db: &str) -> postgres::Client`;
  - `bin(&self, program: &str) -> PathBuf`;
  - `system_id(&self) -> String`.
  - `pub const PG_PASSWORD: &str = "pw-pg-5e1d";` is added to `SECRETS`.

| Code | Variant | Message (exact; `{at}` is the Endpoint) |
|---|---|---|
| S1 | `CannotConnect { at, reason }` | `cannot connect to {at}: {reason}` |
| S2 | `LoginRejected { at, reason }` | `{at} rejected the login: {reason}` (reason without its `(SQLSTATE …)` suffix) |
| S3 | `NoReplicationRole { at, user }` | `role {user} cannot open a replication connection to {at}\n  ALTER ROLE {user} WITH REPLICATION;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md` |
| S4 | `ServerTooOld { at, version }` | `{at} runs Postgres {version}; slip-stream needs Postgres 14 or later` |
| S5 | `WalLevel { at, value }` | `{at} has wal_level = {value}; slip-stream needs wal_level = logical, which takes a server restart` |
| S6 | `NoTable { table, database, near: Option<String> }` | `table {table} does not exist in database {database}` + ` (did you mean {near}?)` |
| S7 | `NotATable { table, kind: &'static str }` | `{table} is a {kind}; slip-stream follows ordinary tables only`; kind is one of `view`, `materialized view`, `foreign table`, `partitioned table`, `partition`, or `relation of another kind` |
| S8 | `NoKey { table }` | `{table} has no key: it needs a primary key, or a replica identity that names a unique index\n  ALTER TABLE {sql} ADD PRIMARY KEY (<columns>);\n  or: ALTER TABLE {sql} REPLICA IDENTITY USING INDEX <unique index>;` |
| S8 | `IdentityNothing { table }` | `{table} has REPLICA IDENTITY NOTHING, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE {sql} REPLICA IDENTITY DEFAULT;` |
| S9 | `LargeValues { table, columns: Vec<String>, index: Option<String>, slot }` | `{table} has columns that can hold large values ({columns, comma-separated}); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL` + (`\n  ALTER TABLE {sql} ADD PRIMARY KEY USING INDEX {quote_ident(index)};` when `index` is `Some`) + `\n  ALTER TABLE {sql} REPLICA IDENTITY FULL;\n  If slot {slot} already exists, drop and recreate it after this change.` |
| S10 | `NoPublication { publication, table, slot }` | `publication {publication} does not exist\n  CREATE PUBLICATION {publication} FOR TABLE {sql};\n  If slot {slot} already exists, drop and recreate it after creating the publication.` |
| S11 | `PublishOps { publication, missing: Vec<&'static str> }` | `publication {publication} does not publish {missing joined by ", "}\n  ALTER PUBLICATION {publication} SET (publish = 'insert, update, delete, truncate');` |
| S12 | `NotPublished { publication, table }` | `publication {publication} does not include {table}\n  ALTER PUBLICATION {publication} ADD TABLE {sql};` |
| S13 | `Filtered { publication, table, what: &'static str }` | `publication {publication} publishes only some {what} of {table}; slip-stream needs the whole table\n  ALTER PUBLICATION {publication} DROP TABLE {sql};\n  ALTER PUBLICATION {publication} ADD TABLE {sql};`; what is `rows`, `columns`, or `rows and columns` |
| S14 | `NoSlot { slot }` | `replication slot {slot} does not exist\n  SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');` |
| S15 | `WrongSlot { slot, database, problem: String }` | `replication slot {slot} {problem}; slip-stream needs a logical slot using pgoutput in database {database}`; problem is `is a physical slot`, `uses the {plugin} plugin`, or `belongs to database {other}` |
| S16 | `SlotInUse { slot, pid: i32 }` | `replication slot {slot} is in use by process {pid}` |
| S17 | `SlotInvalidated { slot }` | `replication slot {slot} has been invalidated, so the changes it held are lost. The usual cause is max_slot_wal_keep_size. Start over with a new slot and a new change file:\n  SELECT pg_drop_replication_slot('{slot}');\n  SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');` |
| — | `Query { purpose: &'static str, reason: String }` | `cannot check {purpose}: {reason}` |

`{sql}` is `table.sql()`. `{table}` is the unquoted `Display` form.

Throwaway server, decided here because it is easy to get wrong:
- `initdb -D {dir}/data -U postgres --auth-local=trust --auth-host=scram-sha-256 --pwfile={dir}/pw` with `PG_PASSWORD`, plus `initdb_args`. `dir` comes from `tempfile::tempdir()?.keep()`.
- Start it with a shell wrapper whose stdin is a pipe the `PgServer` holds. When the test process exits, or a dedicated server is dropped, the pipe closes. The wrapper then stops Postgres and deletes the folder:
  `sh -c 'bin=$0; dir=$1; shift; "$bin/postgres" -D "$dir/data" "$@" >"$dir/log" 2>&1 & pg=$!; read _; kill -INT $pg; wait $pg; rm -rf "$dir"' {bin} {dir} -p {port} -k {dir} -c listen_addresses=127.0.0.1 -c wal_level=logical -c max_replication_slots=64 -c max_wal_senders=64 -c wal_sender_timeout=6s {settings as -c k=v}`.
- Pick the port by binding `127.0.0.1:0` and dropping the listener. Wait for readiness by retrying `admin` for up to 30 s, then show `{dir}/log` on failure. Create database `slip`. Read `version_num` from `SHOW server_version_num`.

Test config for a server (in `tests/support/stream.rs`, used from this task on):
- `host = "127.0.0.1"`, `port`, `database = "slip"`, `user = "postgres"`, `password_env = "SLIP_TEST_PG_PASSWORD"`, `sslmode = "disable"`;
- the test's `table`, `publication` and `slot`;
- destination `[destination.out]` jsonl at `{fixture dir}/changes.jsonl`;
- one model file.

Helpers:
- `StreamFixture::new(server, table, publication, slot)`;
- `run_binary(&self, timeout: Duration) -> Output`: runs `slip-stream run`, waits up to `timeout`, then sends SIGTERM;
- `spawn(&self) -> Child`;
- `config_path()`.

- [ ] **Step 1: Write the failing tests**

Unit tests in `checks.rs` and `connect.rs`:

```rust
#[test] fn versions_below_14_are_refused() {
    let at = Endpoint { user: "u".into(), host: "h".into(), port: 5432, database: "d".into() };
    assert!(check_version(140000, &at, "14.0").is_ok());
    assert_eq!(check_version(130012, &at, "13.12").unwrap_err().to_string(),
               "u@h:5432/d runs Postgres 13.12; slip-stream needs Postgres 14 or later");
}
#[test] fn sqlstate_is_read_from_server_errors()      // Server("password authentication failed for user \"u\" (SQLSTATE 28P01)") -> Some("28P01"); Io -> None
#[test] fn login_and_privilege_errors_are_classified() // 28P01 -> LoginRejected without the suffix; 42501 -> NoReplicationRole; Io -> CannotConnect
#[test] fn tls_settings_map_to_the_client()           // each mapping listed above, and a socket host disabling TLS
#[test] fn the_connection_pins_text_formats()          // options == "-c DateStyle=ISO -c IntervalStyle=postgres -c TimeZone=UTC -c extra_float_digits=3 -c bytea_output=hex"; status_interval 1 s
```

End-to-end in `tests/checks.rs`, each running the binary (not `cargo run`):

```rust
#[test] fn refused_connection_is_s1()      // port with nothing listening -> exit 1, stderr starts "error: cannot connect to postgres@127.0.0.1:{port}/slip: "
#[test] fn tls_failure_is_s1()             // sslmode = "require" against the non-TLS server -> "error: cannot connect to"
#[test] fn wrong_password_is_s2()          // SLIP_TEST_PG_PASSWORD = "hunter2" -> "rejected the login: password authentication failed"; "hunter2" appears nowhere
#[test] fn role_without_replication_is_s3() // CREATE ROLE norepl LOGIN PASSWORD '<PG_PASSWORD>' -> contains "ALTER ROLE norepl WITH REPLICATION;"
#[test] fn wal_level_replica_is_s5()       // PgServer::start(&[], &[("wal_level", "replica")]) -> contains "has wal_level = replica"
```

Every test asserts exit code 1 and `assert_no_secrets`.

- [ ] **Step 2: Run the tests to verify they fail.** Run: `cargo test --test checks; cargo test connect checks`. Expected: FAIL.
- [ ] **Step 3: Implement** `replication_config`, `classify_connect`, `check_version`, and the server checks.
  - Add `PostgresSource::connect` (in `src/source/postgres/mod.rs`), which for now runs only the server checks:
    1. `ReplicationClient::connect_gated(replication_config(..))`;
    2. `identify_system()`, mapping errors with `classify_connect`;
    3. `SHOW server_version_num` and `SHOW server_version` → S4;
    4. `SHOW wal_level` → S5.
  - Add `run_pipeline` as in Interfaces. `main` builds a multi-thread tokio runtime after printing the summary and runs `run_pipeline`. On an error it prints `error: {e}` to stderr and exits 1.
  - The 1.1 CLI test `run_prints_the_pipeline_it_loaded` now expects exit 1 after the summary, with stderr ``error: [destination.search] is a postgres destination, which slip-stream cannot write to yet: use a jsonl destination``, because its destination is postgres.
- [ ] **Step 4: Run the tests to verify they pass.** Run: `cargo test`. Expected: PASS.
- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Connect to the source and check the server, with a throwaway Postgres for tests"
```

---

### Task 6: Table, publication, and slot checks

**Files:**
- Modify: `src/source/postgres/checks.rs`, `src/source/postgres/mod.rs`
- Test: `tests/checks.rs`

**Interfaces:**
- Produces (`src/source/postgres/checks.rs`):
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct CatalogColumn { pub name: String, pub type_oid: u32 }`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct TableInfo { pub table: TableName, pub oid: u32, pub columns: Vec<CatalogColumn>, pub key: Vec<String>, pub full: bool }`. `key` holds column names in key order, and `full` is `relreplident = 'f'`.
  - `pub async fn check_table(client: &mut ReplicationClient, table: &TableName, database: &str, slot: &str) -> Result<TableInfo, CheckError>` covers S6–S9.
  - `pub async fn check_publication(client, publication: &str, table: &TableInfo, slot: &str, version_num: u32) -> Result<(), CheckError>` covers S10–S13.
  - `pub async fn check_slot(client, slot: &str, database: &str, version_num: u32) -> Result<Position, CheckError>` covers S14–S17 and returns `confirmed_flush_lsn`.
- `PostgresSource::connect(config: &PostgresSourceConfig) -> Result<PostgresSource, CheckError>` now runs every check in the order server, table, publication, slot. It keeps `identity: StreamIdentity`, `table: TableInfo`, `server_version: String` and `endpoint: Endpoint`.

Queries, through `simple_query`, with names passed through `sql_literal`:
- **S6:** the table's row by `nspname` and `relname`: `oid`, `relkind`, `relispartition`, `relreplident`. When there's no row, the near name comes from `suggest()` over `relname`s in that schema with `relkind` in `('r','p','v','m','f')`.
- **S7:** relkind `r` with `relispartition` is `partition`; `p`, `v`, `m` and `f` take their names; anything else is `relation of another kind`.
- **S8 and the key:**
  - the primary key is the `pg_index` row with `indisprimary`;
  - the replica identity index is the one with `indisreplident`;
  - `indkey` (space-separated attnums) is mapped to names through the column list;
  - `relreplident` `n` → `IdentityNothing`;
  - `d` without a primary key, `f` without a primary key, or `i` without an index → `NoKey`;
  - the key is the index columns for `i`, otherwise the primary key.
- **S9:** columns `attnum > 0 and not attisdropped`, in `attnum` order. A column can hold large values when `attlen = -1 and attstorage <> 'p'`. If any can and `relreplident <> 'f'`, the result is `LargeValues`. `index` is the replica identity index's name when there is no primary key.
- **S10/S11:** `pg_publication` by name: `pubinsert`, `pubupdate`, `pubdelete`, `pubtruncate`. List the missing ones in the order `insert, update, delete, truncate`.
- **S12:** a row in `pg_publication_tables` for the publication, schema, and table.
- **S13** (only when `version_num >= 150000`): `pg_publication_rel` joined to `pg_publication` for this publication and table oid, reading `prqual is not null` and `prattrs is not null`.
- **S14–S17:** `pg_replication_slots` by name: `slot_type`, `plugin`, `database`, `active`, `active_pid`, `wal_status`, `confirmed_flush_lsn`. A slot is invalidated when `wal_status = 'lost'`. Add `or invalidation_reason is not null` on 17 and later, and `or conflicting` on 16. An active slot with a pid is `SlotInUse`.

- [ ] **Step 1: Write the failing tests** in `tests/checks.rs`. Each sets up its own names on `PgServer::shared()` (or a dedicated server where noted), runs the binary, and asserts exit 1, the listed pieces in stderr, and `assert_no_secrets`. Shared setup for a passing table: `create table {t} (id bigint primary key, note text); alter table {t} replica identity full; create publication {p} for table {t};` then `select pg_create_logical_replication_slot('{s}', 'pgoutput')`.

```rust
#[test] fn missing_table_is_s6_with_a_near_name()      // config table "public.ordrs" with "orders" present -> "table public.ordrs does not exist in database slip (did you mean public.orders?)"
#[test] fn a_view_is_s7()                              // "is a view; slip-stream follows ordinary tables only"
#[test] fn a_partitioned_table_is_s7()                 // "is a partitioned table"
#[test] fn a_table_without_a_key_is_s8()               // "has no key"
#[test] fn replica_identity_nothing_is_s8()            // primary key + REPLICA IDENTITY NOTHING -> "REPLICA IDENTITY DEFAULT;"
#[test] fn large_values_without_full_is_s9()           // default identity, text column -> "(note)" and "ALTER TABLE public.{t} REPLICA IDENTITY FULL;"
#[test] fn large_values_on_an_index_identity_asks_for_a_primary_key() // unique index identity -> "ADD PRIMARY KEY USING INDEX {index};"
#[test] fn a_table_without_large_values_needs_no_full()  // (id bigint primary key, n int) at default identity, publication and slot set up -> run_binary(5 s) exits 0 and stderr has no "error:"
#[test] fn missing_publication_is_s10()                // contains "CREATE PUBLICATION {p} FOR TABLE public.{t};" and "drop and recreate it"
#[test] fn publication_without_truncate_is_s11()       // with (publish = 'insert, update, delete') -> "does not publish truncate"
#[test] fn publication_without_the_table_is_s12()
#[test] fn filtered_publication_is_s13()               // only when version_num >= 150000: FOR TABLE {t} WHERE (id > 0) -> "only some rows"; on 14 assert nothing
#[test] fn missing_slot_is_s14()                       // contains "SELECT pg_create_logical_replication_slot('{s}', 'pgoutput');"
#[test] fn physical_slot_is_s15()                      // pg_create_physical_replication_slot -> "is a physical slot"
#[test] fn test_decoding_slot_is_s15()                 // -> "uses the test_decoding plugin"
#[test] fn slot_in_another_database_is_s15()           // create database other; slot created there -> "belongs to database other"
#[test] fn slot_in_use_is_s16()                        // pg_recvlogical --slot {s} --start -f /dev/null -d slip ... running -> "is in use by process"
#[test] fn invalidated_slot_is_s17()                   // PgServer::start(&["--wal-segsize=1"], &[("max_slot_wal_keep_size", "1MB")]); write ~8 MB, pg_switch_wal() and checkpoint until wal_status = 'lost' -> "has been invalidated"
#[test] fn checks_run_in_order_server_table_publication_slot() // a setup missing both the publication and the slot reports S10, not S14
```

- [ ] **Step 2: Run the tests to verify they fail.** Run: `cargo test --test checks`. Expected: the new tests FAIL.
- [ ] **Step 3: Implement** the three check functions and wire them into `PostgresSource::connect`. Build `StreamIdentity` from `identify_system()`: `system_id`, the configured `database`, `table.to_string()`, the slot, `timeline`, and the slot's `confirmed` position.
- [ ] **Step 4: Run the tests to verify they pass.** Run: `cargo test --test checks`. Expected: PASS.
- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Check the table, publication, and slot before streaming"
```

---

### Task 7: Turning the stream into source events

**Files:**
- Create: `src/source/postgres/mapper.rs`, `tests/source.rs`
- Modify: `src/source/mod.rs`, `src/source/postgres/mod.rs`

**Interfaces:**
- Produces (`src/source/mod.rs`):
  - `SourceEvent` and the `Source` trait, with these doc comments. They are the source contract that the engine relies on, so a second source can be written from them without reading the Postgres code:
    ```rust
    /// One step of a source's stream. Transactions arrive whole and in commit order:
    /// `Begin`, then any number of `Changes` and `Truncate`, then `Commit`.
    #[derive(Debug, Clone)]
    pub enum SourceEvent {
        /// A transaction's first event. `commit` places the transaction: at or after the
        /// previous transaction's `Commit.end`, and strictly before this transaction's own
        /// `Commit.end`. The engine skips a transaction whose `commit` is below the
        /// destination's position, so `commit` must never be the transaction's own end:
        /// the last transaction written would then be written again after every restart.
        /// Postgres uses the commit record's start (`final_lsn`).
        Begin { commit: Position, committed_at: SystemTime },
        /// Rows of the tracked table, at most `BATCH_ROWS`.
        Changes(ChangeBatch),
        /// The tracked table was emptied. Rows sent earlier in the transaction come first.
        Truncate { table: TableName },
        /// A transaction's last event. `end` values strictly increase, and `end` is the
        /// position the engine confirms once the destination holds the transaction.
        Commit { end: Position, committed_at: SystemTime },
        /// Only between transactions: every transaction still to come has a `Begin.commit`
        /// at or after `position`. Values below the last `Commit.end` are allowed and ignored.
        Progress { position: Position },
    }

    /// A source of committed changes for one table.
    pub trait Source {
        type Error: std::error::Error + Send + Sync + 'static;
        /// What this stream is. The destination compares it with what it holds.
        fn identity(&self) -> &StreamIdentity;
        /// Starts the stream after `after`, the destination's position, or from the
        /// source's confirmed position (`identity().confirmed`) when it is `None`. The source
        /// may still yield transactions at or before `after`; the engine skips them.
        fn start(&mut self, after: Option<Position>) -> impl Future<Output = Result<(), Self::Error>> + Send;
        /// The next event, or `None` when the stream has ended for good. Must be
        /// cancel-safe: the engine polls it in `select!` and drops it when a timer fires.
        fn next(&mut self) -> impl Future<Output = Result<Option<SourceEvent>, Self::Error>> + Send;
        /// The destination holds everything up to `position`. The source treats nothing
        /// after it as consumed. It may send the confirmation later.
        fn confirm(&mut self, position: Position);
        /// Delivers the last confirmation, if it has not gone out yet, then closes. Errors
        /// are dropped: the destination already holds everything that was confirmed.
        fn shutdown(self) -> impl Future<Output = ()> + Send;
    }
    ```
- Produces (`src/source/postgres/mapper.rs`):
  - `pub struct ChangeMapper` with `new(table: TableInfo) -> Self` and `on_event(&mut self, event: ReplicationEvent, out: &mut VecDeque<SourceEvent>) -> Result<(), StreamError>`.
  - `#[derive(Debug)] pub enum StreamError` with `impl Display` (exact):

| Code | Variant | Message |
|---|---|---|
| R1 | `Lost { at: String, reason: String }` | `lost the replication stream from {at}: {reason}` |
| R2 | `MissingValue { table, column, position }` | `{table}: a change at {position} left out the value of {column}, and slip-stream has no copy of it, so this change cannot be recovered. Set REPLICA IDENTITY FULL on {table}, then start over with a new slot and a new change file.` |
| R3 | `Decode { position, detail }` | `cannot decode a change from the replication stream at {position}: {detail}` |
| R4 | `KeyChanged { table, column }` | `{table}: key column {column} was dropped or changed while slip-stream was running; this is not supported yet` |
| R5 | `SlotBeforePublication { slot, publication }` | `replication slot {slot} was created before publication {publication}, so Postgres cannot read it past that point. Recreate the slot:\n  SELECT pg_drop_replication_slot('{slot}');\n  SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');\n  If the change file already has changes, start a new file too.` |

- `PostgresSource` implements `Source` with `Error = StreamError`:
  - `start(after)` calls `client.start()` then `wait_started()`, and then `update_applied_lsn(after)` when it is `Some`.
  - `next()` pops a queued event first. Otherwise it awaits `client.recv()`, which must be its only await point, so that `next` is cancel-safe. The result goes through the mapper, and the loop repeats until the queue has an event.
  - Errors from `recv()`: a 42704 whose text contains `publication` → `SlotBeforePublication`; anything else → `Lost`. `Ok(None)` → `Lost` with reason `the stream ended`.
  - `confirm(p)` → `update_applied_lsn(Lsn(p.0))`. The library sends it within `status_interval`.
  - `shutdown(self)`: the library's `stop()` does not send a final confirmation, so this first polls `client.metrics().last_applied_lsn()` every 50 ms, for at most 2 s, until it reaches the last confirmed position. It then calls `client.shutdown()` and ignores its error.

The mapper, decided here because the spec's rules meet in it:
- **Value kinds by type oid:** 21 is `Int16`, 23 `Int32`, 20 `Int64`, 16 `Boolean`; everything else is `Text`. Integers parse from their decimal text and booleans from `t`/`f`. Text must be UTF-8, else `Decode`.
- **Relation** for `table.oid`:
  - Rebuild the column list and a `ChangeBatchBuilder`, flushing any pending rows first as `Changes`.
  - If a column named in `table.key` is missing, or its type oid differs from the catalog's, → `KeyChanged`.
  - Relations for other oids are ignored, as are changes to them.
- **Begin:** remember `commit = final_lsn` and the commit time (Postgres epoch micros + 946,684,800,000,000 → Unix). Emit nothing yet.
- **First tracked change or truncate in a transaction:** emit `Begin` once, before it.
- **Insert:** upsert the new tuple.
- **Update:**
  - Fill `Unchanged` datums from an `OldTuple::Full`. An `Unchanged` datum with no full old tuple → `MissingValue` at the transaction's `commit`.
  - If the old tuple's key datums (from `Key` or `Full`) differ from the new tuple's, push a delete of the old key, then an upsert.
  - Otherwise push an upsert.
- **Delete:** push a delete of the old tuple's key, with all non-key values `Null`.
- **Truncate** naming the oid: emit pending rows as `Changes`, then `Truncate`.
- **When a builder reaches `BATCH_ROWS`:** emit `Changes`.
- **Commit:** emit pending rows. If `Begin` was emitted, emit `Commit { end: end_lsn }`; otherwise emit `Progress { position: end_lsn }`.
- **KeepAlive outside a transaction, with `wal_end` > 0:** `Progress { position: wal_end }`. Inside a transaction it is ignored. `Message` and `StoppedAt` are ignored.

- [ ] **Step 1: Write the failing tests**

Unit tests in `mapper.rs`. Build `ReplicationEvent::XLogData { data, .. }` with the Task 4 test encoder; make it `pub(crate)` under `#[cfg(test)]`.

```rust
#[test] fn an_insert_becomes_begin_changes_commit()               // Begin{commit: 0/10}, Changes(1 upsert), Commit{end: 0/20}
#[test] fn an_update_that_keeps_the_key_is_one_upsert()
#[test] fn an_update_that_changes_the_key_is_a_delete_then_an_upsert() // with a K old tuple, and with an O old tuple
#[test] fn unchanged_values_are_taken_from_the_full_old_row()
#[test] fn an_unchanged_value_without_an_old_row_is_r2()          // error text names the column and position
#[test] fn a_delete_carries_only_the_key()
#[test] fn a_truncate_of_the_table_is_its_own_event()             // pending rows come first
#[test] fn other_tables_are_ignored_and_their_transactions_become_progress()
#[test] fn keepalives_between_transactions_are_progress_and_inside_are_ignored()
#[test] fn batches_split_at_1024_rows()                           // 2500 inserts -> Changes of 1024, 1024, 452
#[test] fn a_new_non_key_column_is_followed()                     // second Relation adds a column; later rows have it
#[test] fn a_changed_key_column_is_r4()
#[test] fn integers_booleans_and_text_get_their_kinds()           // int2/int4/int8/bool/numeric
```

End-to-end in `tests/source.rs` (`#[tokio::test(flavor = "multi_thread")]`): connect and start a `PostgresSource` against `PgServer::shared()`. Insert one row, update it, and delete it in three transactions. Then assert the event sequence: three `Begin`/`Changes`/`Commit` groups with increasing positions, and the values.

- [ ] **Step 2: Run the tests to verify they fail.** Run: `cargo test mapper; cargo test --test source`. Expected: FAIL.
- [ ] **Step 3: Implement** the mapper and `Source` for `PostgresSource`.
- [ ] **Step 4: Run the tests to verify they pass.** Run: `cargo test`. Expected: PASS.
- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Turn the replication stream into source events"
```

---

### Task 8: JSON lines

**Files:**
- Create: `src/dest/mod.rs` (declarations), `src/dest/jsonl/mod.rs` (declarations), `src/dest/jsonl/lines.rs`
- Modify: `Cargo.toml` (serde_json), `src/lib.rs`

**Interfaces:**
- Produces (`src/dest/jsonl/lines.rs`). Each `write_*` appends one complete line, ending in `\n`, to `out: &mut Vec<u8>`:
  - `write_change(batch: &ChangeBatch, row: usize, out)`:
    - upsert: `{"table":"…","op":"upsert","key":{…},"row":{…}}`;
    - delete: `{"table":"…","op":"delete","key":{…}}`;
    - `key` in key order, `row` in table order;
    - `Int` → JSON number, `Bool` → `true`/`false`, `Null` → `null`, `Text` → JSON string. Escaping uses `serde_json::to_writer` on `&str`, so field names and values never break a line.
  - `write_truncate(table: &TableName, out)`: `{"table":"…","op":"truncate"}`
  - `write_commit(end: Position, committed_at: SystemTime, out)`: `{"commit":"X/Y","committed_at":"YYYY-MM-DDTHH:MM:SS.ffffffZ"}`
  - `write_progress(position: Position, out)`: `{"progress":"X/Y"}`
  - `write_header(identity: &StreamIdentity, out)`, in the spec's order: `{"slip_stream":"changes","version":1,`, then the first `names` pair (the source's system id), then `"timeline":N`, then the other `names` pairs, then `"slot_start":"X/Y"}`. Names are string fields. `slot_start` is `identity.confirmed`.
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct Header { pub names: Vec<(String, String)>, pub timeline: u32, pub slot_start: Position }`
  - `pub fn parse_header(line: &[u8]) -> Option<Header>`: requires `"slip_stream":"changes"` and `"version":1`. Every string field other than `slip_stream` and `slot_start` is a name, kept in file order.
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum Line { Change, Commit(Position), Progress(Position) }`
  - `pub fn parse_line(line: &[u8]) -> Option<Line>`: `None` when the line is not valid JSON, or not an object with `commit` (string position), `progress` (string position), or both `table` and `op`.
  - `pub fn rfc3339_micros(t: SystemTime) -> String`: UTC, from Unix microseconds, by the days-to-civil algorithm. No date crate.

- [ ] **Step 1: Write the failing tests**

```rust
#[test] fn upserts_deletes_and_truncates_match_the_spec() {
    // batch for public.orders: columns id (Int64, key), customer_id (Int32), total (Text), note (Text)
    // upsert(42, 7, "129.50", Null) and delete(17)
    // -> {"table":"public.orders","op":"upsert","key":{"id":42},"row":{"id":42,"customer_id":7,"total":"129.50","note":null}}\n
    // -> {"table":"public.orders","op":"delete","key":{"id":17}}\n
    // truncate -> {"table":"public.orders","op":"truncate"}\n
}
#[test] fn markers_and_the_header_match_the_spec() {
    // commit 0/16B3748 at Unix 1796824991.204517 s -> {"commit":"0/16B3748","committed_at":"2026-12-09T14:03:11.204517Z"}\n
    // progress -> {"progress":"0/16C0000"}\n
    // identity (system_id 7381234567890123456, database app, table public.orders, slot slip_stream_app; timeline 1; confirmed 0/16B0000) ->
    // {"slip_stream":"changes","version":1,"system_id":"7381234567890123456","timeline":1,"database":"app","table":"public.orders","slot":"slip_stream_app","slot_start":"0/16B0000"}\n
    // and that line round-trips through parse_header
}
#[test] fn special_characters_stay_on_one_valid_line() {
    // column "we\"ird\nname", value "line1\nline2 \"q\" \\ é 😀" -> exactly one '\n' at the end; serde_json parses it back to the same strings
}
#[test] fn parse_line_classifies_and_rejects() {
    // Change / Commit / Progress; b"\0\0\0", b"{\"commit\":", b"{}" -> None
}
#[test] fn rfc3339_handles_epoch_leap_days_and_micros() {
    // 0 -> "1970-01-01T00:00:00.000000Z"; 951782400_000_000 us -> "2000-02-29T00:00:00.000000Z"; 4102444799_999_999 -> "2099-12-31T23:59:59.999999Z"
}
```

- [ ] **Step 2: Run the tests to verify they fail.** Run: `cargo test lines`. Expected: FAIL.
- [ ] **Step 3: Implement** `lines.rs`.
- [ ] **Step 4: Run the tests to verify they pass.** Run: `cargo test lines`. Expected: PASS.
- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Encode and parse change file lines"
```

---

### Task 9: The change file: lock, recover, write, flush

**Files:**
- Create: `src/dest/jsonl/recover.rs`
- Modify: `src/dest/mod.rs`, `src/dest/jsonl/mod.rs`

**Interfaces:**
- Produces (`src/dest/mod.rs`):
  ```rust
  pub trait Destination {
      type Error: std::error::Error;
      /// Checks the destination against the source and returns the last position it durably holds.
      fn open(&mut self, identity: &StreamIdentity) -> Result<Option<Position>, Self::Error>;
      fn changes(&mut self, batch: &ChangeBatch) -> Result<(), Self::Error>;
      fn truncate(&mut self, table: &TableName) -> Result<(), Self::Error>;
      fn commit(&mut self, end: Position, committed_at: SystemTime) -> Result<(), Self::Error>;
      fn progress(&mut self, position: Position) -> Result<(), Self::Error>;
      /// Makes everything received durable; returns the last marker position now durable.
      fn flush(&mut self) -> Result<Option<Position>, Self::Error>;
  }
  ```
- Produces (`src/dest/jsonl/mod.rs`):
  - `pub struct JsonlFile` with `pub fn lock(path: &Path) -> Result<JsonlFile, FileError>`:
    1. open with read, write and create;
    2. `File::try_lock()` (std, exclusive); `WouldBlock` → `Locked`;
    3. read the first line. An empty file is new. A file with no `\n` that starts with `{"slip_stream":` is a header cut short by a crash, and is new. A first line that `parse_header` rejects → `NotOurs`, and the file is not touched.
  - `impl Destination for JsonlFile` with `Error = FileError`:
    - **`open`, new file:** truncate to 0, write the header, `sync_data`, fsync the parent folder, return `Ok(None)`.
    - **`open`, existing file:** compare `names` → `OtherStream` (the first that differs); compare `timeline` → `Timeline`; run `recover`. On success, truncate to its cut, seek to the end, and return its position.
    - **Writes:** `changes`, `truncate`, `commit` and `progress` append through a `BufWriter`.
    - **`flush`:** flush the writer, `sync_data`, and return the last marker written or recovered: `None` only while the file has no marker.
  - `#[derive(Debug)] pub enum FileError` (exact messages):

| Code | Variant | Message |
|---|---|---|
| F1 | `NotOurs { path }` | `{path} is not a slip-stream change file; slip-stream will not write to it` |
| F2 | `OtherStream { path, field, file_value, source_value }` | `{path} was written for {field} {file_value}, but the source has {field} {source_value}` |
| F3 | `Locked { path }` | `{path} is in use by another slip-stream process` |
| F4 | `SlotPastFile { path, confirmed, last }` | `the source has confirmed position {confirmed}, past the end of {path} at {last}; the changes in between are missing from the file` |
| F5 | `Io { path, action: &'static str, error }` | `cannot {action} {path}: {error}` (action: `open`, `read`, `write`, `flush`) |
| F6 | `SlotReplaced { path, confirmed }` | `the source's confirmed position {confirmed} is behind {path} but is not a position the file recorded, so the slot was probably replaced, for example after a restore; continuing would skip changes. Start a new change file.` |
| F7 | `Timeline { path, file, source }` | `the source is on timeline {source}, but {path} was written on timeline {file}: the source failed over or was restored, and the file may hold changes the source no longer has. Start over with a new slot and a new change file.` |

- Produces (`src/dest/jsonl/recover.rs`):
  - `pub struct Recovery { pub cut: u64, pub position: Option<Position> }`
  - `pub enum Fault { SlotPastFile { last: Position }, SlotReplaced }`
  - `pub fn recover(file: &mut (impl Read + Seek), len: u64, header_end: u64, header: &Header, confirmed: Position) -> Result<Result<Recovery, Fault>, io::Error>`
  - `pub const MAX_MARKERS_ABOVE_CONFIRMED: usize = 1_000_000;`

The recovery algorithm (spec "Confirming progress and resuming"), decided here because it is the subtle part. Let C be `confirmed`.

1. **Backward scan.** Read lines backward from `len` to `header_end` in 64 KiB chunks; the last segment may lack `\n`. Count markers (`parse_line` gives `Commit` or `Progress`) whose position is above C. Stop at the first marker at or below C (the anchor), or at `header_end` (no anchor). If the count exceeds `MAX_MARKERS_ABOVE_CONFIRMED`, stop and return `Fault::SlotReplaced`. Non-marker lines and lines that don't parse don't stop the scan.
2. **Forward pass.** Start at the anchor's end, or at `header_end` without an anchor. Parse each line while it is complete (ends in `\n`) and `parse_line` accepts it. Stop at the first line that isn't. Track the last marker passed. `cut` is the end offset of that last marker, or of the anchor, or `header_end`. `position` is that marker's position, or the anchor's, or `None`.
3. **Decide.** Let L be `position`, or `header.slot_start` when `position` is `None`.
   - The anchor's position equals C, or there is no anchor and C equals `header.slot_start`: `Ok(Recovery)`.
   - Otherwise, if C > L: `Fault::SlotPastFile { last: L }`.
   - Otherwise: `Fault::SlotReplaced`.

Nothing is truncated unless the result is `Ok`.

- [ ] **Step 1: Write the failing tests.** Unit tests in `recover.rs` work on `Cursor<Vec<u8>>` built with Task 8's writers. Tests in `mod.rs` work on temp files.

```rust
// recover.rs
#[test] fn a_clean_file_whose_last_marker_is_confirmed_resumes_there()
#[test] fn a_file_ahead_of_the_slot_resumes_at_its_last_marker()            // markers 0/10, 0/20, 0/30; C = 0/20 -> position 0/30
#[test] fn a_partial_transaction_and_a_partial_line_are_cut()               // ..., commit 0/30, change, change, b"{\"tab" -> cut after commit 0/30
#[test] fn damage_after_the_last_flush_is_cut_back_to_a_marker()            // commit 0/30, change, b"\0\0\0\n", commit 0/40 -> position 0/30
#[test] fn a_long_partial_transaction_is_cut_without_a_byte_cap()           // 200,000 change lines after the last marker -> cut after it
#[test] fn a_never_confirmed_slot_matches_slot_start()                      // header slot_start 0/5, C = 0/5, markers 0/10.. -> Ok, position = last marker
#[test] fn a_header_only_file_resumes_with_no_position()                    // C == slot_start -> Ok(None position)
#[test] fn a_slot_past_the_last_marker_is_f4()                              // markers up to 0/30, C = 0/40 -> SlotPastFile{last: 0/30}
#[test] fn a_slot_past_slot_start_with_no_markers_is_f4()
#[test] fn a_slot_between_markers_is_f6()                                   // markers 0/10, 0/30; C = 0/20 -> SlotReplaced
#[test] fn a_slot_below_slot_start_is_f6()
#[test] fn too_many_markers_above_the_slot_is_f6()                          // use a test-only lower cap via a parameterized inner fn

// mod.rs
#[test] fn a_new_file_gets_a_durable_header()                // lock + open(identity) -> file == header line; returns None
#[test] fn a_file_that_is_not_ours_is_f1_and_untouched()    // "hello\n" -> NotOurs; bytes unchanged
#[test] fn a_cut_short_header_counts_as_new()               // b"{\"slip_stream\":\"cha" -> open writes a fresh header
#[test] fn a_second_lock_is_f3()
#[test] fn another_table_or_slot_is_f2()                    // header table public.a, identity table public.b -> message names table
#[test] fn another_timeline_is_f7()
#[test] fn writes_are_appended_and_flush_returns_the_last_marker() // changes, commit 0/10, progress 0/20 -> flush() == Some(0/20); reopen resumes at 0/20
#[test] fn faults_leave_the_file_unchanged()                // F4/F6 cases: bytes identical before and after
```

- [ ] **Step 2: Run the tests to verify they fail.** Run: `cargo test jsonl`. Expected: FAIL.
- [ ] **Step 3: Implement** `recover.rs` and `JsonlFile`. `recover` takes the cap as a parameter internally, so the test can use a small one.
- [ ] **Step 4: Run the tests to verify they pass.** Run: `cargo test jsonl`. Expected: PASS.
- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Add the change file destination with locking and tail recovery"
```

---

### Task 10: The engine, `run`, and end-to-end streaming

**Files:**
- Create: `src/engine.rs`, `tests/stream.rs`
- Modify: `src/run.rs`, `src/main.rs`, `src/lib.rs`, `tests/cli.rs`, `tests/support/stream.rs`

**Interfaces:**
- Produces (`src/engine.rs`):
  - `#[derive(Debug, Clone, Copy)] pub struct Timings { pub flush_delay: Duration, pub quiet: Duration }`. `Default` is 100 ms and 10 s.
  - `#[derive(Debug)] pub enum EngineError<S, D> { Source(S), Destination(D) }`
  - `pub async fn stream<S: Source, D: Destination>(source: &mut S, dest: &mut D, resume: Position, timings: Timings, stop: impl Future<Output = ()>) -> Result<Position, EngineError<S::Error, D::Error>>`. On a clean stop it returns the last marker, or `resume` when nothing was written.
- Produces (`src/run.rs`), extending Task 5:
  - `RunError` gains `File(FileError)`. Stream errors go into `RunError::Source`, boxed, like check errors.
  - `pub async fn run_pipeline(pipeline: &Pipeline, timings: Timings, stop: impl Future<Output = ()>) -> Result<(), RunError>`, in this order:
    1. jsonl, else `DestinationNotSupported`;
    2. `JsonlFile::lock`;
    3. `match pipeline.source.kind`. The `SourceKind::Postgres(config)` arm:
       1. `PostgresSource::connect(config)`;
       2. logs `info: connected to {endpoint} (Postgres {version})` and `info: source checks passed for {table}, publication {publication}, slot {slot}`, using `PostgresSource`'s own `endpoint()` and `server_version()`;
       3. returns `run_with(source, dest, timings, stop).await`.
  - `pub async fn run_with<S: Source>(mut source: S, mut dest: JsonlFile, timings: Timings, stop: impl Future<Output = ()>) -> Result<(), RunError>`: the run itself, using only the `Source` trait. It names no Postgres type and logs no Postgres words. In this order:
    1. `let file_position = dest.open(source.identity())?`;
    2. log `info: resuming after {p}` when it is `Some`, else `info: starting at the source's confirmed position {confirmed}`;
    3. `source.start(file_position)`;
    4. `engine::stream` with `resume = file_position.unwrap_or(identity.confirmed)`. A new file therefore never records a position at or below `slot_start`, which recovery would read as a gap. Map `EngineError::Source` to `RunError::Source` and `EngineError::Destination` to `RunError::File`;
    5. log `info: stopped cleanly at {p}`;
    6. `source.shutdown().await`, on a clean stop only. After an error the source is dropped, and a confirmation it had not sent yet is lost. That is safe: the file is then ahead of the source, which recovery expects.
- Produces (`tests/support/stream.rs`):
  - `pub fn wait_for(fixture: &StreamFixture, pred: impl Fn(&[serde_json::Value]) -> bool, timeout: Duration) -> Vec<serde_json::Value>`: polls the file's lines;
  - `pub fn wait_slot_inactive(server: &PgServer, slot: &str)`: polls `pg_replication_slots.active` for up to 10 s, because the server notices a closed connection a moment after the client exits. Call it before every restart, or the restart can fail with S16.
- `main` prints the summary, then runs `run_pipeline` on a multi-thread runtime with `Timings::default()`. `stop` resolves on SIGINT or SIGTERM (`tokio::signal::unix`). Exit code 0 on `Ok`, 1 on `Err` with `error: {e}` on stderr.

The engine loop, decided here because the ordering rules live in it:
```
state: last_marker = resume; in_txn = false; skipping = false
       first_unflushed: Option<Instant> = None; last_marker_at = now; pending_progress: Option<Position> = None
loop select! (biased, in this order):
  stop -> flush_and_confirm; return Ok(last_marker)
  sleep_until(first_unflushed + flush_delay), if first_unflushed is Some -> flush_and_confirm
  sleep_until(last_marker_at + quiet), if !in_txn and pending_progress is Some ->
        p = pending_progress.take(); dest.progress(p); last_marker = p; last_marker_at = now; flush_and_confirm
  source.next() -> match event:
        None                  -> flush_and_confirm; return Ok(last_marker)   (PostgresSource never ends; it returns Lost)
        Begin { commit, .. }  -> in_txn = true; skipping = commit < resume
        Changes(b)            -> unless skipping: dest.changes(&b)
        Truncate { table }    -> unless skipping: dest.truncate(&table)
        Commit { end, at }    -> unless skipping: dest.commit(end, at); last_marker = end; last_marker_at = now;
                                 first_unflushed.get_or_insert(now); drop pending_progress if it is <= end.
                                 Then in_txn = false; skipping = false
        Progress { position } -> if position > last_marker: pending_progress = max(pending_progress, position)
flush_and_confirm: if let Some(p) = dest.flush()? { source.confirm(p) }; first_unflushed = None
```
- `commit < resume` is the spec's "end position at or before the file's position", by the rules on `SourceEvent` (Task 7). Every resume position is a `Commit.end` or a `Progress` position. A transaction already written has `commit` below its own end, which is at or below `resume`. A transaction not yet written has `commit` at or above the end before it, or at or above a progress position, so at or above `resume`. The engine never uses `Commit.end` to skip, because a source can't know it until the transaction's changes have already gone by.
- `!in_txn` keeps progress markers out of a transaction's lines. A marker there would let recovery cut the file in the middle of a transaction.

- [ ] **Step 1: Write the failing tests**

Unit tests in `engine.rs` with a fake `Source` (a `VecDeque<SourceEvent>`, a recorded `confirm` list, then pending forever; `shutdown` does nothing) and a fake `Destination` (a recorded call list). The fake source lives in the test module, not in `src/source/`, and sets `Begin.commit` below `Commit.end` as the trait's rules require:

```rust
#[tokio::test(start_paused = true)] async fn transactions_at_or_before_resume_are_skipped()
#[tokio::test(start_paused = true)] async fn confirmations_follow_flushes_and_never_lead_them()
#[tokio::test(start_paused = true)] async fn a_quiet_table_gets_a_progress_marker_after_the_quiet_period()
#[tokio::test(start_paused = true)] async fn progress_inside_the_quiet_period_writes_nothing()
#[tokio::test(start_paused = true)] async fn progress_never_lands_inside_a_transaction() // Begin, Changes, Progress, 20 s of silence, Commit -> no progress call before the commit
#[tokio::test(start_paused = true)] async fn stop_flushes_and_confirms_the_last_marker()
#[tokio::test(start_paused = true)] async fn a_destination_error_stops_without_confirming()
```

End-to-end in `tests/stream.rs`. Each test uses its own table, publication and slot on `PgServer::shared()` and runs the binary. It waits for lines with `wait_for` and stops the binary with SIGTERM. It asserts the exit code (0 after SIGTERM, 1 for the error cases) and `assert_no_secrets`:

```rust
#[test] fn each_kind_of_change_reaches_the_file()               // insert, update, key-changing update, delete, truncate: exact JSON lines, one marker per transaction
#[test] fn typed_and_text_values_are_written_as_specified()     // smallint, int, bigint, bool, numeric, timestamptz, jsonb, bytea, text with "line1\nline2 \"q\" \\ é 😀", NULLs:
                                                                  // numbers, true/false, "2026-01-02 03:04:05.123456+00", "\\x0102", the exact string
#[test] fn unchanged_large_values_are_filled_from_the_old_row() // 5000-char value with STORAGE EXTERNAL; update another column -> row carries the full value
#[test] fn interleaved_transactions_arrive_in_commit_order()    // A begins and inserts 1; B inserts 2 and commits; A commits -> 2 before 1
#[test] fn rolled_back_and_other_tables_never_appear()          // publication has t and other; a rollback on t; changes on other only -> no lines, no marker
#[test] fn a_large_transaction_streams_in_batches()             // 50,000 inserts in one transaction -> 50,000 upserts, one marker
#[test] fn a_stop_and_restart_resume_without_duplicates()       // SIGTERM -> exit 0 and the slot's confirmed_flush_lsn equals the file's last marker; more writes while stopped;
                                                                  // start again -> "info: resuming after", every change once, header unchanged
#[test] fn a_new_file_starts_at_the_slots_position()            // run, write rows, stop; move the file aside; write more rows; start -> header slot_start = the old file's last marker,
                                                                  // "info: starting at the source's confirmed position", and exactly the rows written while stopped
#[test] fn a_quiet_tables_slot_moves_forward()                  // in-process run_pipeline with quiet = 200 ms; activity on an unpublished table -> a progress line, and confirmed_flush_lsn passes the last commit marker
#[test] fn a_killed_walsender_exits_1_and_a_restart_resumes()   // pg_terminate_backend(active_pid) -> exit 1, "lost the replication stream"; restart -> no duplicates
#[test] fn a_table_whose_name_needs_quoting_streams()           // table "Order Lines" in schema public -> lines use "public.Order Lines"
#[test] fn a_new_column_is_followed()                           // ALTER TABLE ADD COLUMN while running -> later rows carry it
#[test] fn a_large_column_added_without_full_is_r2()            // table (id bigint primary key, n int) at default identity; while running add text column STORAGE EXTERNAL, insert 5000 chars, update n -> exit 1, R2 message
#[test] fn a_slot_made_before_its_publication()                 // table, then slot, then insert a row, then the publication; start; insert another row ->
                                                                  // below 180000: exit 1 with R5; 18 and later: the second row streams
#[test] fn a_foreign_file_is_f1()                               // "hello\n" -> F1, file unchanged
#[test] fn a_file_for_another_table_is_f2()                     // a real header (system id from PgServer::system_id) with "table" changed -> names the field and both values
#[test] fn a_locked_file_is_f3()                                // a second process while the first runs
#[test] fn a_slot_past_the_file_is_f4()                         // run, write, stop; write more; pg_replication_slot_advance(slot, pg_current_wal_lsn()) -> both positions
#[test] fn an_unwritable_file_is_f5()                           // destination folder made read-only, no file yet -> "cannot open"
#[test] fn a_replaced_slot_is_f6()                              // a real header with slot_start 0/1 and one commit marker above the slot's position
#[test] fn another_timeline_is_f7()                             // a real header with timeline 2 -> both timelines
#[test] fn a_postgres_destination_is_refused_after_the_summary()  // exit 1, stdout has the summary, stderr the DestinationNotSupported message
```

- [ ] **Step 2: Run the tests to verify they fail.** Run: `cargo test engine; cargo test --test stream`. Expected: FAIL.
- [ ] **Step 3: Implement** `engine.rs`, `run.rs`, and `main.rs` as specified. Call `dest.flush()` directly. The fsync briefly blocks one worker of the multi-thread runtime, and the replication connection keeps running on the others. Don't use `block_in_place`: it panics on the current-thread runtime that the paused-time engine tests use.
- [ ] **Step 4: Run the tests to verify they pass.** Run: `cargo test`. Expected: PASS.
- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Stream changes from the source into the change file"
```

---

### Task 11: The kill test

**Files:**
- Create: `tests/kill.rs`
- Modify: `tests/support/stream.rs` (replay helper, seeded RNG)

**Interfaces:**
- Consumes: `PgServer`, `StreamFixture` (Tasks 5 and 10).
- Produces, in `tests/support/stream.rs`:
  - `pub fn replay(path: &Path) -> (BTreeMap<String, Vec<Option<String>>>, Vec<Position>)`: applies only complete transactions (lines up to the last marker), and returns the rows by key text plus the commit positions in file order. Each value converts to what `::text` gives: numbers as `to_string`, `true`/`false` as `"true"`/`"false"`, strings as they are, `null` as `None`.
  - `pub struct Rng(u64)`: xorshift64*, seeded from `SLIP_STREAM_TEST_SEED`, else the time. The seed is printed so a failure can be repeated.

- [ ] **Step 1: Write the test**

```rust
#[test]
fn kills_at_random_points_lose_and_repeat_nothing() {
    // table kill_t (id bigint primary key, n int, s text, amount numeric, flag bool), REPLICA IDENTITY FULL,
    // s STORAGE EXTERNAL; publication; slot created last.
    // writer thread: 600 transactions of 1–20 statements: inserts (ON CONFLICT DO UPDATE) over ids 1..=300,
    //   updates (1 in 10 change the key to an unused id), deletes, 1 in 100 a TRUNCATE, 1 in 20 rolled back,
    //   1 in 10 values of s 3000–6000 chars; then a final transaction inserting id -1.
    // killer: start the binary, SIGKILL after 50–500 ms, wait_slot_inactive, restart; 8 kills; then run until a commit marker
    //   follows an upsert of key -1; SIGTERM; assert exit 0.
    // verify: replay(file) == rows of `select id::text, n::text, s, amount::text, flag::text from kill_t`
    //   (excluding nothing; id -1 is in both); commit positions strictly increasing; no duplicates.
}
```

- [ ] **Step 2: Run it.** Run: `cargo test --test kill -- --nocapture`. Expected: PASS. If it fails, rerun with the printed seed and use superpowers:systematic-debugging before changing code.
- [ ] **Step 3: Run it 5 times with different seeds.** Run: `for i in 1 2 3 4 5; do cargo test -q --test kill || break; done`. Expected: 5 passes.
- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "Add the kill-and-restart test"
```

---

### Task 12: The source-setup guide and final verification

**Files:**
- Create: `docs/postgres-source-setup.md`

The guide covers what the spec's "The source-setup guide" section lists, in that order, ending with creating the slot. Check every fact against the current Postgres documentation (postgresql.org), not memory. In particular check:
- `max_slot_wal_keep_size`: version 13 and later, reload, per-slot limit, invalidation;
- `pg_replication_slots` columns for how much WAL a slot holds (`wal_status`, `safe_wal_size`, `pg_current_wal_lsn() - restart_lsn`);
- that a published table without a replica identity rejects updates and deletes.

Also include:
- the TLS settings from the spec, including that `sslrootcert = system` means the bundled Mozilla roots;
- a minimal pipeline file;
- retiring a pipeline.

- [ ] **Step 1: Write the guide.**
- [ ] **Step 2: Follow it by hand** on a fresh local cluster (`initdb` into a scratch folder, the guide's settings and SQL, the example config pointed at it). Insert, update, and delete a row, and confirm the file gets the three changes. Fix the guide wherever following it fails.
- [ ] **Step 3: Run the whole suite on Postgres 14.** Run: `SLIP_STREAM_PG_BIN=/opt/homebrew/opt/postgresql@14/bin cargo test`. Expected: PASS.
- [ ] **Step 4: Run the whole suite on the current version.** Ask the project owner to install it if it is missing (`brew install postgresql@18`). Run: `SLIP_STREAM_PG_BIN=/opt/homebrew/opt/postgresql@18/bin cargo test`. Expected: PASS.
- [ ] **Step 5: Run fmt and clippy, and check the source boundary.** Run: `cargo fmt --check && cargo clippy --all-targets -- -D warnings`. Expected: no output. Then run: `grep -rlE 'source::postgres|PostgresSource|CheckError|StreamError|ReplicationClient|pgwire_replication' src | grep -v '^src/source/postgres/'`. Expected: `src/run.rs` only. In `src/run.rs`, those names appear only in the `use` lines and in `run_pipeline`'s `SourceKind::Postgres` arm, never in `run_with`. Fix any other hit before committing.
- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "Add the Postgres source-setup guide"
```
