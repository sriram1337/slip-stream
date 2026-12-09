# Slice 1.1: Project Skeleton and Configuration Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `slip-stream` binary that loads a pipeline config file, checks it, prints what it loaded, and gives every kind of config mistake its own clear message.

**Architecture:** A library crate (`slip_stream`) holds the loader and the summary; a thin binary parses the command line and sets exit codes. The loader parses TOML into a span-carrying tree (`toml::de::DeTable`), walks it by hand, and collects every problem with its line number instead of stopping at the first. Secrets are read from the environment at load time and held in a type that never prints.

**Tech Stack:** Rust 1.100 (edition 2024), clap 4.6, toml 1.2, url 2.5, percent-encoding 2.3, strsim 0.11; tempfile 3.27 for tests.

**Spec:** `docs/specs/2026-12-09-slice-1-1-config-design.md`

## Global Constraints

- Cargo is not on the agent shell's PATH. Start every shell with `export PATH="$HOME/.cargo/bin:$PATH"`.
- Rust 1.100 stable, edition 2024, `rust-version = "1.100"` in `Cargo.toml`. No `rust-toolchain.toml`.
- Dependencies are exactly: `clap` 4.6 (features `derive`, `env`), `toml` 1.2 (default features), `url` 2.5, `percent-encoding` 2.3, `strsim` 0.11. Dev: `tempfile` 3.27. No DataFusion, Arrow, Postgres client, async runtime, or logging crate.
- No secret appears in stdout, stderr, an error message, or `Debug` output. Messages never quote the value of `url`, `password`, an invalid `_env` value, or anything read from the environment. They may quote key names, section labels, valid environment variable names, `kind` values, entry names, and file paths.
- Every problem message is pinned by a test below. Use the strings exactly.
- Name rule (sources, destinations, models): a lowercase ASCII letter, then lowercase ASCII letters, digits, or underscores, at most 63 bytes.
- The config file path is resolved with `std::fs::canonicalize`. Paths inside the config are `std::path::absolute(config_dir.join(value))`, never canonicalized.
- Never call `std::env::set_var` (it is `unsafe` in edition 2024). Library tests pass a `HashMap<String, OsString>` as the environment; binary tests use `Command::env_clear().envs(..)`.
- Tests are Unix-only (file permissions, non-UTF-8 bytes). Permission tests first check that permissions are enforced (they are not for root) and return early if not.
- Each task ends with `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` passing.
- Commit messages: a short imperative sentence, like the existing history, ending with the Co-Authored-By trailer your session supplies.

## Review Focus

1. Running from another folder with a relative `--config ../pipeline.toml`: paths must resolve against the config file's folder, not the working folder. Test: `relative_config_path_resolves_against_the_config_folder` (Task 5).
2. Sections written as inline tables or dotted keys (`source = { app = {...} }`, `destination.search.kind = ...`) must load exactly like `[source.app]` headers. Test: `inline_and_dotted_sections_load_like_headers` (Task 4).
3. Connection URLs from the environment with percent-encoding, IPv6 hosts, and secrets in query parameters: fields are decoded, and nothing secret shows in `Debug`. Test: `url_env_takes_the_whole_connection_from_the_environment` (Task 2).
4. `--config` pointing at a folder must give a read error, not a crash or a TOML error. Test: `a_config_path_that_is_a_folder_cannot_be_read` (Task 4).
5. Config files saved with Windows line endings must still report correct line numbers. Test: `line_and_column_count_from_one` (Task 1).

---

## File Structure

```
Cargo.toml
.gitignore
src/lib.rs                  module declarations
src/main.rs                 command line, exit codes
src/summary.rs              render(&Pipeline) -> String
src/config/mod.rs           Pipeline types, load()
src/config/problem.rs       Problem, LoadError, line/column helpers, suggest()
src/config/doc.rs           TOML parsing, Ctx (problem collector), Section (key walker)
src/config/secret.rs        Secret, Env, ProcessEnv, read_env_secret()
src/config/postgres.rs      PostgresConn, parse_postgres()
src/config/names.rs         name rule
src/config/models.rs        Model, discover_models()
tests/support/mod.rs        Fixture and shared constants
tests/support/cases.rs      one case per kind of config mistake
tests/load.rs               library-level tests of load()
tests/cli.rs                tests that run the binary
example/pipeline.toml       example pipeline
example/models/*.sql        example models
```

---

### Task 1: TOML reading layer

**Files:**
- Create: `Cargo.toml`, `.gitignore`, `src/lib.rs`, `src/config/mod.rs`, `src/config/problem.rs`, `src/config/doc.rs`

**Interfaces:**
- Produces (`src/config/problem.rs`):
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct Problem { pub line: Option<usize>, pub message: String }`
  - `Problem::at(line: usize, message: impl Into<String>) -> Problem`, `Problem::general(message: impl Into<String>) -> Problem`
  - `impl Display for Problem`: `line {n}: {message}`, or just `{message}` when `line` is `None`
  - `pub fn line_of(src: &str, offset: usize) -> usize` and `pub fn column_of(src: &str, offset: usize) -> usize`, both 1-based; column counts chars since the last `\n`
  - `pub fn suggest<'a>(word: &str, candidates: &[&'a str]) -> Option<&'a str>`: the candidate with the smallest `strsim::damerau_levenshtein` distance, if that distance is at most 2; the first candidate wins a tie
  - `#[derive(Debug)] pub enum LoadError { Read { path: PathBuf, error: std::io::Error }, NotUtf8 { path: PathBuf }, Problems { path: PathBuf, problems: Vec<Problem> } }`
  - `impl Display for LoadError`: `cannot read {path}: {error}` / `{path} is not valid UTF-8` / `{path} has {n} problem(s)` followed by `\n  {problem}` for each problem ("problem" when n is 1), no trailing newline
- Produces (`src/config/doc.rs`):
  - `pub struct Field<T> { pub value: T, pub span: std::ops::Range<usize> }`
  - `pub fn parse(src: &str) -> Result<toml::de::DeTable<'_>, Problem>`: wraps `DeTable::parse`, returns the inner table; a syntax error becomes `Problem::at(line, "TOML syntax error at column {c}: {error.message()}")` from `error.span()`, or `Problem::general("TOML syntax error: {message}")` when there is no span
  - `pub struct Ctx<'s>` with `new(src: &'s str)`, `report(&mut self, span: &Range<usize>, message: impl Into<String>)` (line from `span.start`), `report_general(&mut self, message: impl Into<String>)`, `into_problems(self) -> Vec<Problem>` (stable-sorted by line, problems without a line last)
  - `pub struct Section<'a, 'i>` over `&'a DeTable<'i>`, with:
    - `new(label: impl Into<String>, span: Option<Range<usize>>, table: &'a DeTable<'i>) -> Self` (`span` is the header's span, `None` for the top level)
    - `label(&self) -> &str`, `has(&self, key: &str) -> bool`, `key_span(&self, key: &str) -> Option<Range<usize>>`
    - `string(&self, ctx: &mut Ctx<'_>, key: &str) -> Option<Field<&'a str>>`: `None` without a problem when absent
    - `required_string(&self, ctx, key) -> Option<Field<&'a str>>`: as `string`, plus `missing()` when absent
    - `port(&self, ctx, key) -> Option<Field<u16>>`: parse with `i64::from_str_radix(int.as_str(), int.radix())`
    - `table(&self, ctx, key) -> Option<Field<&'a DeTable<'i>>>`
    - `missing(&self, ctx, key)`: reported at the section's line, or as general when `span` is `None`
    - `finish(&self, ctx, allowed: &[&str])`: reports each key not in `allowed`, at the key's span

Messages (exact): ``"`{key}` in {label} must be a string"``, ``"`{key}` in {label} must not be empty"``, ``"`{key}` in {label} must be a whole number from 1 to 65535"``, ``"`{key}` in {label} must be a table"``, ``"{label} is missing required key `{key}`"``, ``"unknown key `{key}` in {label}"`` plus `` " (did you mean `{s}`?)"`` when `suggest` finds one among `allowed`. Value-type problems are reported at the value's span.

- [ ] **Step 1: Create the package**

`Cargo.toml`: package `slip-stream`, version `0.1.0`, edition `2024`, `rust-version = "1.100"`, `publish = false`, dependencies `toml = "1.2"` and `strsim = "0.11"`. `.gitignore`: `/target` and `/example/state/`. `src/lib.rs`: `pub mod config;`. `src/config/mod.rs`: `pub mod doc; pub mod problem; pub use problem::{LoadError, Problem};`.

- [ ] **Step 2: Write the failing tests**

In `src/config/problem.rs`:

```rust
#[test]
fn line_and_column_count_from_one() {
    let src = "a = 1\nbb = 2\r\nc = 3\n";
    assert_eq!(line_of(src, 0), 1);
    assert_eq!(line_of(src, 6), 2);
    assert_eq!(column_of(src, 9), 4);
    assert_eq!(line_of(src, 14), 3);
    assert_eq!(column_of(src, 14), 1);
}

#[test]
fn suggest_picks_the_closest_word_within_two_edits() {
    assert_eq!(suggest("pasword_env", &["password_env", "port"]), Some("password_env"));
    assert_eq!(suggest("postgress", &["jsonl", "postgres"]), Some("postgres"));
    assert_eq!(suggest("colour", &["state_dir", "models_dir"]), None);
}

#[test]
fn problems_display_with_and_without_a_line() {
    assert_eq!(Problem::at(7, "x").to_string(), "line 7: x");
    assert_eq!(Problem::general("y").to_string(), "y");
}

#[test]
fn load_error_lists_problems_under_the_file() {
    let two = LoadError::Problems { path: "/p/pipeline.toml".into(), problems: vec![Problem::at(2, "a"), Problem::general("b")] };
    assert_eq!(two.to_string(), "/p/pipeline.toml has 2 problems\n  line 2: a\n  b");
    let one = LoadError::Problems { path: "/p/pipeline.toml".into(), problems: vec![Problem::general("b")] };
    assert_eq!(one.to_string(), "/p/pipeline.toml has 1 problem\n  b");
}
```

In `src/config/doc.rs`:

```rust
fn check(src: &str, f: impl FnOnce(&mut Ctx<'_>, &Section<'_, '_>)) -> Vec<String> {
    let table = parse(src).unwrap();
    let mut ctx = Ctx::new(src);
    f(&mut ctx, &Section::new("[t]", Some(0..0), &table));
    ctx.into_problems().iter().map(ToString::to_string).collect()
}

#[test]
fn syntax_error_gives_line_and_column() {
    let problem = parse("a = 1\n[t\n").unwrap_err();
    assert_eq!(problem.to_string(), "line 2: TOML syntax error at column 3: unclosed table, expected `]`");
}

#[test]
fn string_reads_strings_and_rejects_other_types_and_empty_values() {
    let problems = check("a = \"x\"\nb = 5\nc = \"\"\n", |ctx, s| {
        assert_eq!(s.string(ctx, "a").map(|f| f.value), Some("x"));
        assert!(s.string(ctx, "b").is_none());
        assert!(s.string(ctx, "c").is_none());
        assert!(s.string(ctx, "absent").is_none());
    });
    assert_eq!(problems, ["line 2: `b` in [t] must be a string", "line 3: `c` in [t] must not be empty"]);
}

#[test]
fn required_string_reports_a_missing_key_at_the_section_line() {
    let problems = check("a = \"x\"\n", |ctx, s| assert!(s.required_string(ctx, "z").is_none()));
    assert_eq!(problems, ["line 1: [t] is missing required key `z`"]);
}

#[test]
fn a_missing_key_at_the_top_level_has_no_line() {
    let table = parse("a = 1\n").unwrap();
    let mut ctx = Ctx::new("a = 1\n");
    Section::new("the config file", None, &table).missing(&mut ctx, "state_dir");
    assert_eq!(ctx.into_problems()[0].to_string(), "the config file is missing required key `state_dir`");
}

#[test]
fn port_accepts_whole_numbers_from_1_to_65535() {
    let src = "p = 5432\nhex = 0x10\nzero = 0\nbig = 70000\ntext = \"1\"\nhuge = 99999999999999999999\n";
    let problems = check(src, |ctx, s| {
        assert_eq!(s.port(ctx, "p").map(|f| f.value), Some(5432));
        assert_eq!(s.port(ctx, "hex").map(|f| f.value), Some(16));
        for key in ["zero", "big", "text", "huge"] {
            assert!(s.port(ctx, key).is_none());
        }
    });
    assert_eq!(problems, [
        "line 3: `zero` in [t] must be a whole number from 1 to 65535",
        "line 4: `big` in [t] must be a whole number from 1 to 65535",
        "line 5: `text` in [t] must be a whole number from 1 to 65535",
        "line 6: `huge` in [t] must be a whole number from 1 to 65535",
    ]);
}

#[test]
fn table_rejects_non_tables() {
    let problems = check("a = 1\n[b]\nc = 1\n", |ctx, s| {
        assert!(s.table(ctx, "b").is_some());
        assert!(s.table(ctx, "a").is_none());
    });
    assert_eq!(problems, ["line 1: `a` in [t] must be a table"]);
}

#[test]
fn finish_reports_unknown_keys_in_line_order_with_suggestions() {
    let src = "pasword_env = \"x\"\ncolour = \"red\"\nport = 1\n";
    let problems = check(src, |ctx, s| s.finish(ctx, &["password_env", "port"]));
    assert_eq!(problems, [
        "line 1: unknown key `pasword_env` in [t] (did you mean `password_env`?)",
        "line 2: unknown key `colour` in [t]",
    ]);
}
```

- [ ] **Step 3: Run the tests and confirm they fail**

Run: `cargo test --lib config`
Expected: compile errors for the missing items.

- [ ] **Step 4: Implement `problem.rs` and `doc.rs` per the Interfaces block**

`DeTable` iterates in key order, not file order, so `into_problems` sorting by line is what puts problems in file order.

- [ ] **Step 5: Run the tests and confirm they pass**

Run: `cargo test --lib config && cargo fmt --check && cargo clippy --all-targets -- -D warnings`
Expected: all tests pass and there are no warnings.

- [ ] **Step 6: Commit**

```bash
git add Cargo.toml Cargo.lock .gitignore src
git commit -m "Add TOML reading layer with line-numbered problems"
```

---

### Task 2: Postgres connections and secrets

**Files:**
- Create: `src/config/secret.rs`, `src/config/postgres.rs`
- Modify: `src/config/mod.rs` (add `pub mod secret; pub mod postgres;` and re-export `Env`, `ProcessEnv`, `Secret`, `PostgresConn`, `SecretFrom`), `Cargo.toml` (add `url = "2.5"`, `percent-encoding = "2.3"`)

**Interfaces:**
- Consumes: `Ctx`, `Section`, `Field`, `parse` from Task 1.
- Produces (`src/config/secret.rs`):
  - `#[derive(Clone, PartialEq, Eq)] pub struct Secret(String)` with `new(value: String) -> Secret` and `expose(&self) -> &str`. Its `Debug` and `Display` both print `[redacted]`.
  - `pub trait Env { fn var_os(&self, name: &str) -> Option<OsString>; }`, `pub struct ProcessEnv;` (uses `std::env::var_os`), and `impl Env for HashMap<String, OsString>`
  - `pub fn read_env_secret(ctx: &mut Ctx<'_>, label: &str, key: &str, name: &Field<&str>, env: &dyn Env) -> Option<Secret>`. A valid variable name matches `[A-Za-z_][A-Za-z0-9_]*`. Problems are reported at `name.span`.
- Produces (`src/config/postgres.rs`):
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct PostgresConn { pub user: String, pub host: String, pub port: u16, pub database: String, pub password: Option<Secret>, pub params: Vec<(String, Secret)>, pub secret_from: SecretFrom }`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub enum SecretFrom { UrlEnv(String), PasswordEnv(String), Nothing }`, where the `String` is the variable name
  - `pub const POSTGRES_KEYS: &[&str] = &["kind", "url_env", "url", "password_env", "host", "port", "database", "user", "password"];`
  - `pub fn parse_postgres(ctx: &mut Ctx<'_>, section: &Section<'_, '_>, env: &dyn Env) -> Option<PostgresConn>`, which calls `section.finish(ctx, POSTGRES_KEYS)` itself

The rules `parse_postgres` applies, in order:

1. A `password` key is reported at its key span: ``"`password` is not allowed in {label}: put the password in an environment variable and name it with `password_env`"``.
2. Which forms are present: `url_env`; `url`; or any of `host`, `port`, `database`, `user`. If none: `` "{label} has no connection settings: set `url_env`, or `url`, or `host`, `database`, and `user`" ``. If more than one, or `url_env` together with `password_env`: `` "{label} mixes connection settings: use `url_env` alone, or `url`, or `host`, `database`, and `user`" ``. Both are reported at the section's line, and nothing more is checked.
3. Separate fields: `host`, `database`, and `user` are required (checked in that order), `port` defaults to 5432, and `password_env` is optional.
4. `url`: if the URL has a userinfo password, or a `password` or `sslpassword` query parameter, report at the value's span: ``"the `url` in {label} contains a password: put the password in an environment variable and name it with `password_env`"``. Otherwise parse it as below. `password_env` is optional.
5. `url_env`: read the secret, then parse its value as below. The password is the decoded userinfo password. `secret_from` is `UrlEnv(name)`.
6. URL parsing uses `url::Url::parse`. Checks run in this order, and the first failure is reported at the value's span as `{subject} {fault}`. `{subject}` is ``"the `url` in {label}"`` or ``"{VAR} (named by `url_env` in {label})"``.
   - `is not a valid postgres:// URL`: the parse fails, the scheme is not `postgres` or `postgresql`, the port is 0, the database contains `/`, or percent-decoding fails
   - `does not name a host`: `host_str()` is `None`
   - `does not name a user`: the username is empty
   - `does not name a database`: the path minus a leading `/` is empty
   
   User, password, and database are percent-decoded (`percent_encoding::percent_decode_str(..).decode_utf8()`). Every query pair goes into `params` with its value wrapped in `Secret`.

- [ ] **Step 1: Write the failing tests**

In `src/config/secret.rs`:

```rust
#[test]
fn secrets_never_print() {
    let s = Secret::new("hunter2".into());
    assert_eq!(format!("{s:?} {s}"), "[redacted] [redacted]");
    assert_eq!(s.expose(), "hunter2");
}

#[test]
fn read_env_secret_reports_each_problem() {
    use std::os::unix::ffi::OsStringExt;
    let src = "a = \"OK\"\nb = \"BAD-NAME\"\nc = \"UNSET\"\nd = \"EMPTY\"\ne = \"BYTES\"\n";
    let table = parse(src).unwrap();
    let section = Section::new("[source.app]", Some(0..0), &table);
    let env: HashMap<String, OsString> = HashMap::from([
        ("OK".into(), "v".into()),
        ("EMPTY".into(), "".into()),
        ("BYTES".into(), OsString::from_vec(vec![0x70, 0xff])),
    ]);
    let mut ctx = Ctx::new(src);
    let mut values = vec![];
    for key in ["a", "b", "c", "d", "e"] {
        let name = section.string(&mut ctx, key).unwrap();
        values.push(read_env_secret(&mut ctx, section.label(), key, &name, &env).map(|s| s.expose().to_string()));
    }
    assert_eq!(values, [Some("v".to_string()), None, None, None, None]);
    let problems: Vec<String> = ctx.into_problems().iter().map(ToString::to_string).collect();
    assert_eq!(problems, [
        "line 2: `b` in [source.app] is not a valid environment variable name",
        "line 3: `c` in [source.app] names UNSET, which is not set",
        "line 4: `d` in [source.app] names EMPTY, which is empty",
        "line 5: `e` in [source.app] names BYTES, which is not valid UTF-8",
    ]);
}
```

In `src/config/postgres.rs`:

```rust
fn conn(src: &str, env: &[(&str, &str)]) -> (Option<PostgresConn>, Vec<String>) {
    let table = parse(src).unwrap();
    let env: HashMap<String, OsString> = env.iter().map(|(k, v)| (k.to_string(), OsString::from(v))).collect();
    let mut ctx = Ctx::new(src);
    let conn = parse_postgres(&mut ctx, &Section::new("[source.app]", Some(0..0), &table), &env);
    (conn, ctx.into_problems().iter().map(ToString::to_string).collect())
}

#[test]
fn separate_fields_with_password_env() {
    let (c, p) = conn("kind = \"postgres\"\nhost = \"db\"\ndatabase = \"app\"\nuser = \"rep\"\npassword_env = \"PW\"\n", &[("PW", "s3cret")]);
    assert!(p.is_empty(), "{p:?}");
    assert_eq!(c.unwrap(), PostgresConn {
        user: "rep".into(), host: "db".into(), port: 5432, database: "app".into(),
        password: Some(Secret::new("s3cret".into())), params: vec![],
        secret_from: SecretFrom::PasswordEnv("PW".into()),
    });
}

#[test]
fn separate_fields_without_a_password() {
    let (c, p) = conn("kind = \"postgres\"\nhost = \"db\"\nport = 6000\ndatabase = \"app\"\nuser = \"rep\"\n", &[]);
    assert!(p.is_empty(), "{p:?}");
    let c = c.unwrap();
    assert_eq!((c.port, c.password, c.secret_from), (6000, None, SecretFrom::Nothing));
}

#[test]
fn url_env_takes_the_whole_connection_from_the_environment() {
    let url = "postgres://app%40corp:p%40ss@[::1]:6543/my%20db?sslmode=require&password=q";
    let (c, p) = conn("kind = \"postgres\"\nurl_env = \"DB_URL\"\n", &[("DB_URL", url)]);
    assert!(p.is_empty(), "{p:?}");
    let c = c.unwrap();
    assert_eq!((c.user.as_str(), c.host.as_str(), c.port, c.database.as_str()), ("app@corp", "[::1]", 6543, "my db"));
    assert_eq!(c.password.as_ref().map(Secret::expose), Some("p@ss"));
    let params: Vec<(&str, &str)> = c.params.iter().map(|(k, v)| (k.as_str(), v.expose())).collect();
    assert_eq!(params, [("sslmode", "require"), ("password", "q")]);
    assert_eq!(c.secret_from, SecretFrom::UrlEnv("DB_URL".into()));
    let debug = format!("{c:?}");
    assert!(!debug.contains("p@ss") && !debug.contains("p%40ss") && !debug.contains("\"q\""), "{debug}");
}

#[test]
fn url_in_the_file_with_password_env() {
    let (c, p) = conn("kind = \"postgres\"\nurl = \"postgresql://search@pg.example.com/search\"\npassword_env = \"PW\"\n", &[("PW", "s3cret")]);
    assert!(p.is_empty(), "{p:?}");
    let c = c.unwrap();
    assert_eq!((c.user.as_str(), c.host.as_str(), c.port, c.database.as_str()), ("search", "pg.example.com", 5432, "search"));
    assert_eq!(c.secret_from, SecretFrom::PasswordEnv("PW".into()));
}

#[test]
fn a_password_in_the_file_is_refused() {
    let in_url = "line 2: the `url` in [source.app] contains a password: put the password in an environment variable and name it with `password_env`";
    for url in ["postgres://u:hunter2@h/d", "postgres://u@h/d?password=hunter2", "postgres://u@h/d?sslpassword=hunter2"] {
        let (c, p) = conn(&format!("kind = \"postgres\"\nurl = \"{url}\"\n"), &[]);
        assert!(c.is_none());
        assert_eq!(p, [in_url], "{url}");
    }
    let (_, p) = conn("kind = \"postgres\"\nhost = \"h\"\ndatabase = \"d\"\nuser = \"u\"\npassword = \"hunter2\"\n", &[]);
    assert_eq!(p, ["line 5: `password` is not allowed in [source.app]: put the password in an environment variable and name it with `password_env`"]);
}

#[test]
fn bad_urls_are_named_without_showing_the_value() {
    for (url, fault) in [
        ("mysql://u:hunter2@h/d", "is not a valid postgres:// URL"),
        ("not a url", "is not a valid postgres:// URL"),
        ("postgres://u@/d", "is not a valid postgres:// URL"),
        ("postgres://u@h:0/d", "is not a valid postgres:// URL"),
        ("postgres://u@h/a/b", "is not a valid postgres:// URL"),
        ("postgres:///d?host=/tmp", "does not name a host"),
        ("postgres://h/d", "does not name a user"),
        ("postgres://u@h", "does not name a database"),
        ("postgres://u@h/", "does not name a database"),
    ] {
        let (c, p) = conn("kind = \"postgres\"\nurl_env = \"DB_URL\"\n", &[("DB_URL", url)]);
        assert!(c.is_none(), "{url}");
        assert_eq!(p, [format!("line 2: DB_URL (named by `url_env` in [source.app]) {fault}")], "{url}");
    }
}

#[test]
fn connection_forms_cannot_be_mixed_or_left_out() {
    let mixed = "line 1: [source.app] mixes connection settings: use `url_env` alone, or `url`, or `host`, `database`, and `user`";
    let (_, p) = conn("kind = \"postgres\"\nurl_env = \"DB_URL\"\npassword_env = \"PW\"\n", &[("DB_URL", "postgres://u@h/d"), ("PW", "x")]);
    assert_eq!(p, [mixed]);
    let (_, p) = conn("kind = \"postgres\"\nurl = \"postgres://u@h/d\"\nhost = \"h\"\n", &[]);
    assert_eq!(p, [mixed]);
    let (_, p) = conn("kind = \"postgres\"\n", &[]);
    assert_eq!(p, ["line 1: [source.app] has no connection settings: set `url_env`, or `url`, or `host`, `database`, and `user`"]);
    let (_, p) = conn("kind = \"postgres\"\nhost = \"h\"\n", &[]);
    assert_eq!(p, ["line 1: [source.app] is missing required key `database`", "line 1: [source.app] is missing required key `user`"]);
}
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `cargo test --lib config`
Expected: compile errors for the missing items.

- [ ] **Step 3: Implement `secret.rs` and `postgres.rs` per the Interfaces block and rules**

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `cargo test --lib config && cargo fmt --check && cargo clippy --all-targets -- -D warnings`
Expected: all tests pass and there are no warnings.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock src/config
git commit -m "Add Postgres connection settings with secrets from the environment"
```

---

### Task 3: Model discovery

**Files:**
- Create: `src/config/names.rs`, `src/config/models.rs`
- Modify: `src/config/mod.rs` (add `pub mod names; pub mod models;`, re-export `Model`), `Cargo.toml` (dev-dependency `tempfile = "3.27"`)

**Interfaces:**
- Consumes: `Ctx` from Task 1.
- Produces (`src/config/names.rs`):
  - `pub const NAME_RULE: &str = "use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters";`
  - `pub fn is_valid_name(name: &str) -> bool`
- Produces (`src/config/models.rs`):
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct Model { pub name: String, pub path: PathBuf, pub sql: String }`
  - `pub fn discover_models(ctx: &mut Ctx<'_>, dir: &Path, key_span: &Range<usize>) -> Vec<Model>`: returns models sorted by name

Rules:
- Folder problems are reported at `key_span`: `` "`models_dir` {dir} does not exist" ``, `` "`models_dir` {dir} is not a folder" ``, `` "`models_dir` {dir} cannot be read: {io error}" ``, and `` "`models_dir` {dir} has no .sql files" ``. The last is reported only when no candidate file was found at all, so a folder with only bad `.sql` files doesn't get it.
- Candidates are the entries directly in `dir`, processed in file-name order. Each must not start with `.`, must be a file after following symlinks (`fs::metadata(..).is_file()`), and must have the extension exactly `sql`.
- File problems are general (no line), with paths built as `dir.join(file_name)`:
  - `"model file {path} has an invalid name: {NAME_RULE}"` (also used when the file name is not UTF-8, with the path shown lossily)
  - `"model file {path} cannot be read: {io error}"`
  - `"model file {path} is not valid UTF-8"`
  - `"model file {path} is empty"` (empty or only whitespace)

- [ ] **Step 1: Write the failing tests**

In `src/config/names.rs`:

```rust
#[test]
fn names_follow_the_postgres_identifier_rule() {
    for ok in ["a", "orders", "order_lines2", &"x".repeat(63)] {
        assert!(is_valid_name(ok), "{ok}");
    }
    for bad in ["", "Orders", "1st", "_x", "order-lines", "naïve", &"x".repeat(64)] {
        assert!(!is_valid_name(bad), "{bad}");
    }
}
```

In `src/config/models.rs` (`tmp = tempfile::tempdir()`; `d = tmp.path().display()`):

```rust
fn discover(dir: &Path) -> (Vec<Model>, Vec<String>) {
    let mut ctx = Ctx::new("");
    let models = discover_models(&mut ctx, dir, &(0..0));
    (models, ctx.into_problems().iter().map(ToString::to_string).collect())
}

#[test]
fn finds_sql_files_sorted_by_name_and_ignores_everything_else() {
    // write: orders.sql "select 1", customers.sql "select 2", .hidden.sql, notes.md, LOUD.SQL, sub/inner.sql;
    // create folder folder.sql/
    let (models, problems) = discover(tmp.path());
    assert!(problems.is_empty(), "{problems:?}");
    assert_eq!(models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(), ["customers", "orders"]);
    assert_eq!(models[1], Model { name: "orders".into(), path: tmp.path().join("orders.sql"), sql: "select 1".into() });
}

#[test]
fn reports_each_bad_model_file() {
    // write: Orders.sql "select 1", bad.sql b"\xff", blank.sql " \n", ok.sql "select 1"
    let (models, problems) = discover(tmp.path());
    assert_eq!(models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(), ["ok"]);
    assert_eq!(problems, [
        format!("model file {d}/Orders.sql has an invalid name: {NAME_RULE}"),
        format!("model file {d}/bad.sql is not valid UTF-8"),
        format!("model file {d}/blank.sql is empty"),
    ]);
}

#[test]
fn reports_folder_problems_at_the_models_dir_line() {
    assert_eq!(discover(&tmp.path().join("nope")).1, [format!("line 1: `models_dir` {d}/nope does not exist")]);
    // write file "f"
    assert_eq!(discover(&tmp.path().join("f")).1, [format!("line 1: `models_dir` {d}/f is not a folder")]);
    // in a fresh folder holding only notes.md:
    assert_eq!(discover(only_notes.path()).1, [format!("line 1: `models_dir` {} has no .sql files", only_notes.path().display())]);
}

#[test]
fn an_unreadable_model_file_is_reported() {
    // write orders.sql, chmod 0o000; if fs::read(..).is_ok() { return; } (permissions not enforced)
    let problems = discover(tmp.path()).1;
    // restore 0o644, then:
    assert_eq!(problems, [format!("model file {d}/orders.sql cannot be read: Permission denied (os error 13)")]);
}
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `cargo test --lib config`
Expected: compile errors for the missing items.

- [ ] **Step 3: Implement `names.rs` and `models.rs` per the Interfaces block and rules**

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `cargo test --lib config && cargo fmt --check && cargo clippy --all-targets -- -D warnings`
Expected: all tests pass and there are no warnings.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock src/config
git commit -m "Add model discovery and the name rule"
```

---

### Task 4: Config loader

**Files:**
- Modify: `src/config/mod.rs`
- Create: `tests/support/mod.rs`, `tests/support/cases.rs`, `tests/load.rs`

**Interfaces:**
- Consumes: everything from Tasks 1 to 3.
- Produces (`src/config/mod.rs`, all `#[derive(Debug, Clone, PartialEq, Eq)]`):
  - `pub struct Pipeline { pub config_path: PathBuf, pub state_dir: PathBuf, pub models_dir: PathBuf, pub source: Source, pub destination: Destination, pub models: Vec<Model> }`
  - `pub struct Source { pub name: String, pub kind: SourceKind }` and `pub enum SourceKind { Postgres(PostgresConn) }`
  - `pub struct Destination { pub name: String, pub kind: DestinationKind }` and `pub enum DestinationKind { Postgres(PostgresConn), Jsonl { path: PathBuf } }`
  - `pub fn load(path: &Path, env: &dyn Env) -> Result<Pipeline, LoadError>`
- Produces (`tests/support/mod.rs`, which starts with `#![allow(dead_code)]` because each test crate uses a different part of it, declares `pub mod cases;`, and has `pub use slip_stream::config::*;` so tests reach every config type through `support::*`):
  - Constants: `SOURCE_PASSWORD = "pw-src-7f3a"`; `DEST_URL = "postgres://search:pw-dst-91c2@pg.example.com:5432/search?sslmode=require"`; `SECRETS: &[&str] = &["pw-src-7f3a", "pw-dst-91c2", "hunter2"]`; `VALID_CONFIG`, `SOURCE_BLOCK`, and `DESTINATION_BLOCK` as below
  - `pub struct Fixture { pub env: HashMap<String, OsString>, .. }` with:
    - `valid() -> Fixture`: writes `VALID_CONFIG` to `pipeline.toml`, `models/customers.sql` = `select id, name from customers`, and `models/orders.sql` = `select id, total from orders`, and sets `APP_PG_PASSWORD` = `SOURCE_PASSWORD` and `SEARCH_DATABASE_URL` = `DEST_URL`
    - `dir(&self) -> &Path`: the tempdir, canonicalized
    - `path(&self, rel: &str) -> PathBuf` and `config_path(&self) -> PathBuf`
    - `set_config(&mut self, text: &str)` and `replace(&mut self, from: &str, to: &str)`; `replace` panics if `from` is absent
    - `write(&self, rel: &str, bytes: impl AsRef<[u8]>)` (creates parent folders) and `remove(&self, rel: &str)`
    - `set_env(&mut self, name: &str, value: impl Into<OsString>)` and `remove_env(&mut self, name: &str)`
    - `load(&self) -> Result<Pipeline, LoadError>`
    - `problems(&self) -> Vec<String>`: panics unless `load` returns `LoadError::Problems`
    - `expand(&self, text: &str) -> String`: replaces `{dir}` with `dir()`
- Produces (`tests/support/cases.rs`): `pub struct Case { pub name: &'static str, pub setup: fn(&mut Fixture), pub expect: &'static str }` and `pub fn cases() -> Vec<Case>`

`VALID_CONFIG` (line numbers are relied on below; the text ends with a newline):

```toml
state_dir  = "./state"
models_dir = "./models"

[source.app]
kind         = "postgres"
host         = "db.internal"
port         = 5432
database     = "app"
user         = "replicator"
password_env = "APP_PG_PASSWORD"

[destination.search]
kind    = "postgres"
url_env = "SEARCH_DATABASE_URL"
```

`SOURCE_BLOCK` is lines 4 to 11 (from `[source.app]` through the blank line). `DESTINATION_BLOCK` is lines 12 to 14 with their final newline.

`load` works in this order:

1. `fs::canonicalize(path)`, then `fs::read`, then UTF-8. Failures become `LoadError::Read` (with `std::path::absolute(path)` when canonicalize fails) or `LoadError::NotUtf8`.
2. `doc::parse`. A syntax error becomes `LoadError::Problems` with that one problem.
3. The top level is `Section::new("the config file", None, ..)`, with `finish` allowing `state_dir`, `models_dir`, `source`, and `destination`. `state_dir` and `models_dir` are required strings.
4. `source` and `destination` share one helper (group name, valid kinds):
   - Absent or empty: `"no source configured: add a [source.<name>] section"`. This is general when the key is absent, and at the key's span when it is present but empty.
   - More than one entry: `"only one source is allowed; found {n}: [source.a], [source.b]"`, with names sorted, reported at the second entry's span. The entries are not checked further.
   - The entry is not a table: `"[source.app] must be a table"`, at the entry's value span.
   - An invalid name: `` "`{name}` is not a valid source name: {NAME_RULE}" ``, at the key's span.
   - The entry section is `Section::new("[source.app]", Some(value span), ..)`. `kind` is a required string. An unknown kind gives `` "unknown kind `{k}` in {label}{suggestion}; valid kinds: {kinds}" ``, where the suggestion is `` " (did you mean `x`?)" `` and the kinds are joined with `", "`. When `kind` is missing or unknown, the entry is not checked further.
   - Valid kinds: source `["postgres"]`, destination `["jsonl", "postgres"]`. `postgres` goes to `parse_postgres`. `jsonl` calls `finish(["kind", "path"])` and requires a string `path`. The `jsonl` path problems are `` "`path` {p} in {label} is a folder" `` and `` "`path` {p} in {label} is in a folder that does not exist" ``.
5. `state_dir`, at its value's span:
   - If the path exists and is not a folder: `` "`state_dir` {p} is not a folder" ``.
   - Otherwise `fs::create_dir_all`, failing with `` "`state_dir` {p} cannot be created: {err}" ``.
   - Then write and remove `{p}/.slip-stream-write-check`, failing with `` "`state_dir` {p} is not writable: {err}" ``.
6. `models_dir` is resolved and passed to `discover_models` with its value's span.
7. If `ctx.into_problems()` is not empty, return `LoadError::Problems`. Otherwise assemble the `Pipeline`.

Paths in steps 4 to 6 are resolved as in Global Constraints.

- [ ] **Step 1: Write the support files and the failing tests**

`tests/support/cases.rs`, with exact values:

```rust
pub fn cases() -> Vec<Case> {
    vec![
        Case { name: "syntax error", setup: |f| f.replace("[source.app]", "[source.app"), expect: "line 4: TOML syntax error at column 12: unclosed table, expected `]`" },
        Case { name: "unknown key with suggestion", setup: |f| f.replace("password_env = ", "pasword_env = "), expect: "line 10: unknown key `pasword_env` in [source.app] (did you mean `password_env`?)" },
        Case { name: "unknown top-level key", setup: |f| f.replace("state_dir  =", "colour = \"red\"\nstate_dir  ="), expect: "line 1: unknown key `colour` in the config file" },
        Case { name: "missing top-level key", setup: |f| f.replace("state_dir  = \"./state\"\n", ""), expect: "the config file is missing required key `state_dir`" },
        Case { name: "missing key in a section", setup: |f| f.replace("database     = \"app\"\n", ""), expect: "line 4: [source.app] is missing required key `database`" },
        Case { name: "missing kind", setup: |f| f.replace("kind         = \"postgres\"\n", ""), expect: "line 4: [source.app] is missing required key `kind`" },
        Case { name: "wrong type", setup: |f| f.replace("\"db.internal\"", "5"), expect: "line 6: `host` in [source.app] must be a string" },
        Case { name: "port out of range", setup: |f| f.replace("= 5432", "= 70000"), expect: "line 7: `port` in [source.app] must be a whole number from 1 to 65535" },
        Case { name: "empty value", setup: |f| f.replace("\"replicator\"", "\"\""), expect: "line 9: `user` in [source.app] must not be empty" },
        Case { name: "no source", setup: |f| f.replace(SOURCE_BLOCK, ""), expect: "no source configured: add a [source.<name>] section" },
        Case { name: "two sources", setup: |f| f.replace(DESTINATION_BLOCK, &format!("{DESTINATION_BLOCK}\n[source.billing]\nkind = \"postgres\"\n")), expect: "line 16: only one source is allowed; found 2: [source.app], [source.billing]" },
        Case { name: "entry is not a table", setup: |f| f.replace(DESTINATION_BLOCK, "[destination]\nsearch = \"pg\"\n"), expect: "line 13: [destination.search] must be a table" },
        Case { name: "invalid source name", setup: |f| f.replace("[source.app]", "[source.App]"), expect: "line 4: `App` is not a valid source name: use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters" },
        Case { name: "unknown kind", setup: |f| f.replace("kind    = \"postgres\"", "kind    = \"postgress\""), expect: "line 13: unknown kind `postgress` in [destination.search] (did you mean `postgres`?); valid kinds: jsonl, postgres" },
        Case { name: "mixed connection settings", setup: |f| f.replace("url_env = \"SEARCH_DATABASE_URL\"", "url_env = \"SEARCH_DATABASE_URL\"\nhost = \"pg\""), expect: "line 12: [destination.search] mixes connection settings: use `url_env` alone, or `url`, or `host`, `database`, and `user`" },
        Case { name: "no connection settings", setup: |f| f.replace("url_env = \"SEARCH_DATABASE_URL\"\n", ""), expect: "line 12: [destination.search] has no connection settings: set `url_env`, or `url`, or `host`, `database`, and `user`" },
        Case { name: "password key", setup: |f| f.replace("password_env = \"APP_PG_PASSWORD\"", "password = \"hunter2\""), expect: "line 10: `password` is not allowed in [source.app]: put the password in an environment variable and name it with `password_env`" },
        Case { name: "password in url", setup: |f| f.replace("url_env = \"SEARCH_DATABASE_URL\"", "url = \"postgres://search:hunter2@pg.example.com/search\""), expect: "line 14: the `url` in [destination.search] contains a password: put the password in an environment variable and name it with `password_env`" },
        Case { name: "invalid env var name", setup: |f| f.replace("\"APP_PG_PASSWORD\"", "\"APP-PG\""), expect: "line 10: `password_env` in [source.app] is not a valid environment variable name" },
        Case { name: "env var not set", setup: |f| f.remove_env("APP_PG_PASSWORD"), expect: "line 10: `password_env` in [source.app] names APP_PG_PASSWORD, which is not set" },
        Case { name: "env var empty", setup: |f| f.set_env("APP_PG_PASSWORD", ""), expect: "line 10: `password_env` in [source.app] names APP_PG_PASSWORD, which is empty" },
        Case { name: "env var not UTF-8", setup: |f| f.set_env("APP_PG_PASSWORD", OsString::from_vec(vec![0x70, 0xff])), expect: "line 10: `password_env` in [source.app] names APP_PG_PASSWORD, which is not valid UTF-8" },
        Case { name: "url_env not postgres", setup: |f| f.set_env("SEARCH_DATABASE_URL", "mysql://search:pw-dst-91c2@pg.example.com/search"), expect: "line 14: SEARCH_DATABASE_URL (named by `url_env` in [destination.search]) is not a valid postgres:// URL" },
        Case { name: "url_env without database", setup: |f| f.set_env("SEARCH_DATABASE_URL", "postgres://search:pw-dst-91c2@pg.example.com"), expect: "line 14: SEARCH_DATABASE_URL (named by `url_env` in [destination.search]) does not name a database" },
        Case { name: "state_dir is a file", setup: |f| f.write("state", ""), expect: "line 1: `state_dir` {dir}/state is not a folder" },
        Case { name: "state_dir cannot be created", setup: |f| { f.replace("\"./state\"", "\"./blocker/state\""); f.write("blocker", ""); }, expect: "line 1: `state_dir` {dir}/blocker/state cannot be created: Not a directory (os error 20)" },
        Case { name: "models_dir missing", setup: |f| f.replace("\"./models\"", "\"./nope\""), expect: "line 2: `models_dir` {dir}/nope does not exist" },
        Case { name: "models_dir not a folder", setup: |f| f.replace("\"./models\"", "\"./pipeline.toml\""), expect: "line 2: `models_dir` {dir}/pipeline.toml is not a folder" },
        Case { name: "invalid model name", setup: |f| f.write("models/OrderLines.sql", "select 1"), expect: "model file {dir}/models/OrderLines.sql has an invalid name: use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters" },
        Case { name: "model not UTF-8", setup: |f| f.write("models/bad.sql", b"\xff"), expect: "model file {dir}/models/bad.sql is not valid UTF-8" },
        Case { name: "empty model", setup: |f| f.write("models/blank.sql", " \n"), expect: "model file {dir}/models/blank.sql is empty" },
        Case { name: "no models", setup: |f| { f.remove("models/customers.sql"); f.remove("models/orders.sql"); f.write("models/README.md", "notes"); }, expect: "line 2: `models_dir` {dir}/models has no .sql files" },
        Case { name: "jsonl folder missing", setup: |f| f.replace(DESTINATION_BLOCK, "[destination.out]\nkind = \"jsonl\"\npath = \"./missing/changes.jsonl\"\n"), expect: "line 14: `path` {dir}/missing/changes.jsonl in [destination.out] is in a folder that does not exist" },
        Case { name: "jsonl path is a folder", setup: |f| f.replace(DESTINATION_BLOCK, "[destination.out]\nkind = \"jsonl\"\npath = \"./models\"\n"), expect: "line 14: `path` {dir}/models in [destination.out] is a folder" },
    ]
}
```

Model names in these cases never differ from `customers` or `orders` only by case, because macOS filesystems are case-insensitive.

`tests/load.rs`:

```rust
mod support;
use support::{cases::cases, *};

#[test]
fn the_valid_fixture_loads() {
    let f = Fixture::valid();
    let p = f.load().unwrap();
    assert_eq!((p.config_path.clone(), p.state_dir.clone(), p.models_dir.clone()), (f.config_path(), f.path("state"), f.path("models")));
    assert!(p.state_dir.is_dir());
    assert_eq!(p.source, Source { name: "app".into(), kind: SourceKind::Postgres(PostgresConn {
        user: "replicator".into(), host: "db.internal".into(), port: 5432, database: "app".into(),
        password: Some(Secret::new(SOURCE_PASSWORD.into())), params: vec![],
        secret_from: SecretFrom::PasswordEnv("APP_PG_PASSWORD".into()),
    }) });
    assert_eq!(p.destination, Destination { name: "search".into(), kind: DestinationKind::Postgres(PostgresConn {
        user: "search".into(), host: "pg.example.com".into(), port: 5432, database: "search".into(),
        password: Some(Secret::new("pw-dst-91c2".into())), params: vec![("sslmode".into(), Secret::new("require".into()))],
        secret_from: SecretFrom::UrlEnv("SEARCH_DATABASE_URL".into()),
    }) });
    assert_eq!(p.models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(), ["customers", "orders"]);
}

#[test]
fn debug_output_never_contains_a_secret() {
    let debug = format!("{:?}", Fixture::valid().load().unwrap());
    for secret in SECRETS { assert!(!debug.contains(secret), "{secret} in {debug}"); }
}

#[test]
fn every_config_mistake_has_its_own_message() {
    for case in cases() {
        let mut f = Fixture::valid();
        (case.setup)(&mut f);
        assert_eq!(f.problems(), [f.expand(case.expect)], "case: {}", case.name);
    }
}

#[test]
fn all_problems_are_reported_together_in_line_order() {
    let mut f = Fixture::valid();
    f.replace("password_env = ", "pasword_env = ");
    f.replace("= 5432", "= 0");
    f.write("models/Bad.sql", "select 1");
    assert_eq!(f.problems(), [
        "line 7: `port` in [source.app] must be a whole number from 1 to 65535".to_string(),
        "line 10: unknown key `pasword_env` in [source.app] (did you mean `password_env`?)".to_string(),
        f.expand("model file {dir}/models/Bad.sql has an invalid name: use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters"),
    ]);
}

#[test]
fn a_missing_config_file_cannot_be_read() {
    let f = Fixture::valid();
    f.remove("pipeline.toml");
    assert_eq!(f.load().unwrap_err().to_string(), f.expand("cannot read {dir}/pipeline.toml: No such file or directory (os error 2)"));
}

#[test]
fn a_config_file_that_is_not_utf8() {
    let f = Fixture::valid();
    f.write("pipeline.toml", b"\xff");
    assert_eq!(f.load().unwrap_err().to_string(), f.expand("{dir}/pipeline.toml is not valid UTF-8"));
}

#[test]
fn a_config_path_that_is_a_folder_cannot_be_read() {
    let f = Fixture::valid();
    let err = load(&f.path("models"), &f.env).unwrap_err();
    assert_eq!(err.to_string(), f.expand("cannot read {dir}/models: Is a directory (os error 21)"));
}

#[test]
fn inline_and_dotted_sections_load_like_headers() {
    let mut f = Fixture::valid();
    f.set_config(concat!(
        "state_dir = \"./state\"\nmodels_dir = \"./models\"\n",
        "source = { app = { kind = \"postgres\", host = \"db.internal\", port = 5432, database = \"app\", user = \"replicator\", password_env = \"APP_PG_PASSWORD\" } }\n",
        "destination.search.kind = \"postgres\"\ndestination.search.url_env = \"SEARCH_DATABASE_URL\"\n",
    ));
    let expected = Fixture::valid().load().unwrap();
    let p = f.load().unwrap();
    assert_eq!((p.source, p.destination), (expected.source, expected.destination));
}

#[test]
fn a_state_dir_that_cannot_be_written_is_reported() {
    // f = Fixture::valid(); write "state/keep"; chmod state 0o555;
    // enforced = fs::write(f.path("state/probe"), "").is_err(); problems = f.problems() if enforced; chmod 0o755
    // if enforced: assert_eq!(problems, [f.expand("line 1: `state_dir` {dir}/state is not writable: Permission denied (os error 13)")]);
}

#[test]
fn an_unreadable_models_dir_is_reported() {
    // f = Fixture::valid(); chmod models 0o000; enforced = fs::read_dir(f.path("models")).is_err();
    // problems = f.problems() if enforced; chmod 0o755
    // if enforced: assert_eq!(problems, [f.expand("line 2: `models_dir` {dir}/models cannot be read: Permission denied (os error 13)")]);
}
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `cargo test --test load`
Expected: compile errors for `load`, `Pipeline`, and the other new types.

- [ ] **Step 3: Implement `load` and the `Pipeline` types per the Interfaces block and the order above**

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `cargo test && cargo fmt --check && cargo clippy --all-targets -- -D warnings`
Expected: all tests pass, including every case, and there are no warnings.

- [ ] **Step 5: Commit**

```bash
git add src/config tests
git commit -m "Add the config loader with a test for every kind of mistake"
```

---

### Task 5: Summary, command line, and example pipeline

**Files:**
- Create: `src/summary.rs`, `src/main.rs`, `tests/cli.rs`, `example/pipeline.toml`, `example/models/customers.sql`, `example/models/orders.sql`
- Modify: `src/lib.rs` (add `pub mod summary;`), `Cargo.toml` (add `clap = { version = "4.6", features = ["derive", "env"] }`)

**Interfaces:**
- Consumes: `load`, `Pipeline`, `ProcessEnv`, and the fixture support from Task 4.
- Produces:
  - `pub fn render(pipeline: &Pipeline) -> String` in `src/summary.rs`
  - The binary `slip-stream` with the subcommand `run [-c|--config <path>]`, where the path falls back to `SLIP_STREAM_CONFIG`

Summary layout:
- The first line is `loaded {config_path}`.
- Then come four lines, each indented two spaces, with a label column 13 wide: `source`, `destination`, `state dir`, `models`.
- On the source and destination lines, the name, kind, and detail columns are each as wide as the longer of the two values plus 2, followed by the note. Trailing spaces are trimmed.
- The detail for Postgres is `{user}@{host}:{port}/{database}`. For `jsonl` it is the path.
- The note is `password from ${VAR}`, `from ${VAR}`, `no password`, or empty for `jsonl`.
- The models line is `{n} in {models_dir}: {names joined with ", "}`.
- The output ends with a newline.

Command-line behavior:
- No path from `--config` or `SLIP_STREAM_CONFIG`: write `error: no config file given: pass --config <path> or set SLIP_STREAM_CONFIG` to stderr and exit 1.
- A `LoadError`: write `error: {err}` to stderr and exit 1.
- Success: print the summary to stdout and exit 0.
- Usage errors from clap exit 2.

- [ ] **Step 1: Write the failing tests**

In `src/summary.rs`, `sample(destination, source_secret)` builds a `Pipeline` with `config_path` `/srv/slip/pipeline.toml`, `state_dir` `/srv/slip/state`, `models_dir` `/srv/slip/models`, and models `customers`, `order_lines`, and `orders`. Its source is `app`, Postgres `replicator@db.internal:5432/app`, with the given `secret_from`.

```rust
#[test]
fn renders_the_spec_example() {
    let search = Destination { name: "search".into(), kind: DestinationKind::Postgres(PostgresConn {
        user: "search".into(), host: "pg.example.com".into(), port: 5432, database: "search".into(),
        password: None, params: vec![], secret_from: SecretFrom::UrlEnv("SEARCH_DATABASE_URL".into()),
    }) };
    assert_eq!(render(&sample(search, SecretFrom::PasswordEnv("APP_PG_PASSWORD".into()))), concat!(
        "loaded /srv/slip/pipeline.toml\n",
        "  source       app     postgres  replicator@db.internal:5432/app    password from $APP_PG_PASSWORD\n",
        "  destination  search  postgres  search@pg.example.com:5432/search  from $SEARCH_DATABASE_URL\n",
        "  state dir    /srv/slip/state\n",
        "  models       3 in /srv/slip/models: customers, order_lines, orders\n",
    ));
}

#[test]
fn renders_a_jsonl_destination_and_a_source_without_a_password() {
    let out = Destination { name: "out".into(), kind: DestinationKind::Jsonl { path: "/srv/slip/out/changes.jsonl".into() } };
    let text = render(&sample(out, SecretFrom::Nothing));
    assert!(text.contains("\n  source       app  postgres  replicator@db.internal:5432/app  no password\n"), "{text}");
    assert!(text.contains("\n  destination  out  jsonl     /srv/slip/out/changes.jsonl\n"), "{text}");
}
```

`tests/cli.rs` (`command(&f)` = `Command::new(env!("CARGO_BIN_EXE_slip-stream"))` with `.env_clear().envs(&f.env).current_dir(f.dir())`; `assert_no_secrets(&output)` checks that no `SECRETS` entry is in stdout or stderr):

```rust
#[test]
fn run_prints_the_pipeline_it_loaded() {
    let f = Fixture::valid();
    let out = command(&f).arg("run").arg("--config").arg(f.config_path()).output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(String::from_utf8(out.stdout.clone()).unwrap(), f.expand(concat!(
        "loaded {dir}/pipeline.toml\n",
        "  source       app     postgres  replicator@db.internal:5432/app    password from $APP_PG_PASSWORD\n",
        "  destination  search  postgres  search@pg.example.com:5432/search  from $SEARCH_DATABASE_URL\n",
        "  state dir    {dir}/state\n",
        "  models       2 in {dir}/models: customers, orders\n",
    )));
    assert!(out.stderr.is_empty());
    assert_no_secrets(&out);
}

#[test]
fn the_config_path_can_come_from_slip_stream_config() {
    let f = Fixture::valid();
    let out = command(&f).arg("run").env("SLIP_STREAM_CONFIG", f.config_path()).output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert!(String::from_utf8(out.stdout).unwrap().starts_with(&f.expand("loaded {dir}/pipeline.toml\n")));
}

#[test]
fn no_config_path_is_a_config_error() {
    let out = command(&Fixture::valid()).arg("run").output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(String::from_utf8(out.stderr).unwrap(), "error: no config file given: pass --config <path> or set SLIP_STREAM_CONFIG\n");
}

#[test]
fn a_missing_config_file_is_a_config_error() {
    let f = Fixture::valid();
    f.remove("pipeline.toml");
    let out = command(&f).arg("run").arg("--config").arg(f.config_path()).output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(String::from_utf8(out.stderr).unwrap(), f.expand("error: cannot read {dir}/pipeline.toml: No such file or directory (os error 2)\n"));
}

#[test]
fn command_line_mistakes_exit_with_2() {
    assert_eq!(command(&Fixture::valid()).arg("launch").output().unwrap().status.code(), Some(2));
}

#[test]
fn every_config_mistake_exits_with_1_and_names_the_problem() {
    for case in cases() {
        let mut f = Fixture::valid();
        (case.setup)(&mut f);
        let out = command(&f).arg("run").arg("--config").arg(f.config_path()).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "case: {}", case.name);
        assert!(out.stdout.is_empty(), "case: {}", case.name);
        assert_eq!(String::from_utf8(out.stderr.clone()).unwrap(),
            f.expand(&format!("error: {{dir}}/pipeline.toml has 1 problem\n  {}\n", case.expect)), "case: {}", case.name);
        assert_no_secrets(&out);
    }
}

#[test]
fn relative_config_path_resolves_against_the_config_folder() {
    let f = Fixture::valid();
    let out = command(&f).current_dir(f.path("models")).args(["run", "--config", "../pipeline.toml"]).output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.starts_with(&f.expand("loaded {dir}/pipeline.toml\n")), "{stdout}");
    assert!(stdout.contains(&f.expand("  state dir    {dir}/state\n")), "{stdout}");
}

#[test]
fn the_example_pipeline_loads() {
    let out = Command::new(env!("CARGO_BIN_EXE_slip-stream"))
        .env_clear()
        .env("APP_PG_PASSWORD", "example")
        .env("SEARCH_DATABASE_URL", "postgres://search:example@localhost:5432/search")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["run", "--config", "example/pipeline.toml"])
        .output().unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(String::from_utf8(out.stdout).unwrap().contains("  models       2 in "));
}
```

`example/pipeline.toml` is `VALID_CONFIG` with a comment header naming the two environment variables to set and the command `cargo run -- run --config example/pipeline.toml`. Its models are `customers.sql` and `orders.sql`, each a one-line `select`.

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `cargo test --lib summary; cargo test --test cli`
Expected: compile errors (`render` is missing, and so is the binary target).

- [ ] **Step 3: Implement `render`, `main.rs`, and the example per the Interfaces block**

- [ ] **Step 4: Run the full suite and the example by hand**

Run: `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`
Expected: everything passes.

Run: `APP_PG_PASSWORD=manual-check-pw SEARCH_DATABASE_URL=postgres://search:manual-check-pw@localhost/search cargo run -q -- run --config example/pipeline.toml; echo "exit $?"`
Expected: the five-line summary, `manual-check-pw` nowhere in it, and `exit 0`.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock src tests example
git commit -m "Add the run command, pipeline summary, and example pipeline"
```
