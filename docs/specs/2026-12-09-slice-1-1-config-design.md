# Slice 1.1: project skeleton and configuration

Status: design, 2026-12-09. Waiting for approval.

From `docs/first-release.md`:

> **Delivers:** The Rust project and one binary. A configuration file names
> sources, destinations, and the state directory. Model files load from a
> directory. Secrets come from the environment.
>
> **Done when:** The binary starts from a configuration file and reports the
> pipeline it loaded. Each kind of configuration mistake gets a clear message.

## Intent

Every later slice adds behavior to a pipeline described by this config file.
This slice fixes how a pipeline is described, so later slices add settings
instead of reworking the format. It also sets the rule that secrets never
appear in the file or in any output.

## Goals

- `slip-stream run --config <file>` loads the config, checks it, prints a
  summary of the pipeline, and exits 0.
- Every kind of config mistake has its own clear message. All problems are
  reported together, except a TOML syntax error, which stops at the first one.

## Non-goals

- Connecting to Postgres or checking that credentials work. Nothing touches the
  network in this slice. Checking against a live source is slice 4.9.
- Reading SQL. Model files are found and named only. Slice 1.6 parses them.
- The table setting that slices 1.2 to 1.5 use. Slice 1.2 adds it.
- Replication, TLS, and other connection settings. They arrive with the slices
  that first need them. Query parameters in a URL are kept but not checked.
- More than one source or destination.
- `${VAR}` substitution in config values.
- A `check` subcommand. That is slice 4.9.

## Anti-goals

- A secret appears anywhere: stdout, stderr, an error message, or `Debug`
  output.
- A typo in the config is silently ignored.
- A config is accepted with a meaning other than what it says.

## Approaches considered

**Pipeline shape.** One source and one destination per process, written as
named entries (`[source.app]`, `[destination.search]`). Several named
destinations were considered. They would allow a debug file next to Postgres
but need a way for each model to name its destination. Chosen: one of each,
named, so a second destination can be added later without breaking existing
files. Decided by the project owner.

**Secrets.** Chosen: fields that name an environment variable (`password_env`,
`url_env`). The file has no field that holds a secret, and the summary prints
the variable's name, never its value. Considered and rejected: `${VAR}`
anywhere in a value, which is more flexible but marks no value as secret, so
the summary could leak one placed somewhere unexpected. Also rejected:
connections found by naming convention, which hides what is configured.
Decided by the project owner.

**Format.** TOML, because Rust tools already use it and it has no indentation
traps. YAML was the alternative. Claude's call.

## The config file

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

Top level:

| Key | Required | Meaning |
|---|---|---|
| `state_dir` | yes | Folder for engine state. Created if missing. |
| `models_dir` | yes | Folder of `.sql` model files. |
| `[source.<name>]` | exactly one | The source. |
| `[destination.<name>]` | exactly one | The destination. |

Names of sources, destinations, and models follow one rule: lowercase letter
first, then lowercase letters, digits, or underscores, at most 63 characters.
That is a valid unquoted Postgres identifier, since slice 1.3 will probably use
model names as destination table names.

Source kinds: `postgres`. Destination kinds: `postgres`, and `jsonl` (a
JSON-lines file, used from slice 1.2).

### Postgres connections

A `postgres` source or destination uses exactly one of three forms:

1. **`url_env`** alone. The whole connection URL comes from that environment
   variable. This is the form managed Postgres providers hand out.
2. **`url`**, plus `password_env` if a password is needed. The URL in the
   file must not contain a password, either in the user part or as a
   `password` or `sslpassword` query parameter.
3. **`host`, `database`, `user`**, plus `port` (default 5432), plus
   `password_env` if a password is needed.

Mixing forms is an error. In both URL forms the URL must use `postgres://` or
`postgresql://` and must name a user, a host, and a database.

### `jsonl` destinations

`path` is required. Its parent folder must exist, and the path must not be an
existing folder. Slice 1.2 may add settings.

### Paths

Paths in the config are relative to the folder holding the config file, not
the current directory. The summary prints absolute paths.

## Secrets

- Values are read from the environment when the config loads, so a missing
  variable is a config error before anything runs.
- A variable that is unset, empty, or not valid UTF-8 is an error. So is an
  `_env` value that is not a valid variable name.
- Secret values are held in a type whose `Debug` and `Display` print
  `[redacted]`.
- A URL from the environment is never printed or quoted in an error. The
  summary shows only `user@host:port/database` for every connection.
- A `password` key gets its own message pointing to `password_env`, rather
  than the generic unknown-key message.
- When an `_env` field names a variable that is not set, the message does not
  repeat the name, since it may be a password pasted in by mistake. The line
  number points to it. (Decided by the project owner after review.)

## Models

- Models are the files directly inside `models_dir` whose names end in `.sql`.
  Subfolders, hidden files, and other files are ignored.
- The model name is the file name without `.sql`, and must follow the naming
  rule.
- A model file must be readable, valid UTF-8, and not empty or only
  whitespace. Its text is kept for slice 1.6.
- Finding no models is an error. Slice 1.2 may relax this, since it works
  from a configured table.

## Command line

- `slip-stream run --config <path>`. If `--config` is not given, the path
  comes from `SLIP_STREAM_CONFIG`, and it is an error if neither is set.
- In this slice, `run` loads the config, prints the summary, and exits.
- The summary goes to stdout and errors go to stderr. No color.
- Exit codes: 0 on success, 1 on a config error, 2 on a command-line usage
  error.

The summary:

```
loaded /srv/slip/pipeline.toml
  source       app     postgres  replicator@db.internal:5432/app    password from $APP_PG_PASSWORD
  destination  search  postgres  search@pg.example.com:5432/search  from $SEARCH_DATABASE_URL
  state dir    /srv/slip/state
  models       3 in /srv/slip/models: customers, order_lines, orders
```

Errors:

```
error: /srv/slip/pipeline.toml has 2 problems
  line 7: unknown key `pasword_env` in [source.app] (did you mean `password_env`?)
  line 14: `url_env` in [destination.search] names an environment variable that is not set
```

## Kinds of config mistake

Each kind below has its own message and its own test. Messages give the TOML
line where there is one. Unknown keys and unknown kinds suggest the nearest
valid word when one is close.

1. No config path given.
2. Config file missing, unreadable, or not UTF-8.
3. TOML syntax error.
4. Unknown key.
5. Missing required key.
6. Wrong value type, or a port outside 1 to 65535.
7. No source, or more than one. The same for destinations.
8. Invalid source, destination, or model name.
9. Unknown `kind`. The message lists the valid kinds.
10. Mixed or incomplete connection forms.
11. A password written in the file: a `password` key, or a password inside a
    `url`.
12. An `_env` value that is not a valid variable name, or a variable that is
    unset, empty, or not UTF-8.
13. A URL that is not a valid Postgres URL, or lacks a user, host, or
    database. The value is never quoted.
14. `state_dir` is a file, cannot be created, or is not writable.
15. `models_dir` is missing, not a folder, or unreadable.
16. A model file that is unreadable, not UTF-8, or empty.
17. No models found.
18. A `jsonl` path whose parent folder is missing, or that is a folder.

## Done when

- The example pipeline in the repo loads and prints its summary.
- A test for each kind of mistake above checks the message and exit code 1.
- Every test that sets a secret checks that the value appears nowhere in
  stdout or stderr.
- `cargo fmt --check`, `cargo clippy -- -D warnings`, and `cargo test` pass.

## Constraints

- Rust 1.100 stable, edition 2024.
- One package `slip-stream`, holding a library (`slip_stream`) and a small
  binary. Tests call the loader directly as well as run the binary.
- No DataFusion, Arrow, Postgres client, or async runtime in this slice. They
  arrive with the slices that use them.

## Left to the builder

- Which TOML library to use, given that problems must be collected with line
  numbers rather than stopping at the first.
- Module layout, error types, and test helpers.
- Whether to pin the toolchain with `rust-toolchain.toml`.
- Where the example pipeline lives and what its models contain.
