//! Loading and checking a pipeline config file.

pub mod doc;
pub mod models;
pub mod names;
pub mod postgres;
pub mod problem;
pub mod secret;

use std::fs;
use std::path::{Path, PathBuf};

use doc::{Ctx, Field, Section};
use names::{NAME_RULE, is_valid_name, is_valid_slot_name};
use postgres::parse_postgres;
use problem::suggest;

pub use models::Model;
pub use names::TableName;
pub use postgres::{PostgresConn, RootCert, SecretFrom, SslMode, Tls};
pub use problem::{LoadError, Problem};
pub use secret::{Env, ProcessEnv, Secret};

/// A loaded, checked pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pipeline {
    pub config_path: PathBuf,
    pub state_dir: PathBuf,
    pub models_dir: PathBuf,
    pub source: Source,
    pub destination: Destination,
    pub models: Vec<Model>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub name: String,
    pub kind: SourceKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceKind {
    Postgres(PostgresSourceConfig),
}

/// A Postgres source: the connection plus what to replicate and how.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresSourceConfig {
    pub conn: PostgresConn,
    pub table: TableName,
    pub publication: String,
    pub slot: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Destination {
    pub name: String,
    pub kind: DestinationKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DestinationKind {
    Postgres(PostgresConn),
    Jsonl { path: PathBuf },
}

const TOP_KEYS: &[&str] = &["state_dir", "models_dir", "source", "destination"];
const SOURCE_KINDS: &[&str] = &["postgres"];
const DESTINATION_KINDS: &[&str] = &["jsonl", "postgres"];
const SOURCE_KEYS: &[&str] = &["table", "publication", "slot"];
const JSONL_KEYS: &[&str] = &["kind", "path"];
const WRITE_CHECK: &str = ".slip-stream-write-check";

/// Loads the config at `path`, reading secrets from `env`. Every problem is
/// reported together, except a TOML syntax error, which stops at the first.
pub fn load(path: &Path, env: &dyn Env) -> Result<Pipeline, LoadError> {
    let config_path = fs::canonicalize(path).map_err(|error| LoadError::Read {
        path: std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf()),
        error,
    })?;
    let bytes = fs::read(&config_path).map_err(|error| LoadError::Read {
        path: config_path.clone(),
        error,
    })?;
    let Ok(src) = String::from_utf8(bytes) else {
        return Err(LoadError::NotUtf8 { path: config_path });
    };
    let table = match doc::parse(&src) {
        Ok(table) => table,
        Err(problem) => {
            return Err(LoadError::Problems {
                path: config_path,
                problems: vec![problem],
            });
        }
    };
    let base = config_path.parent().unwrap_or(Path::new("/"));

    let mut ctx = Ctx::new(&src);
    let top = Section::new("the config file", None, &table);
    top.finish(&mut ctx, TOP_KEYS);
    let state_dir = top
        .required_string(&mut ctx, "state_dir")
        .and_then(|field| check_state_dir(&mut ctx, &field, base));
    let models_dir = top.required_string(&mut ctx, "models_dir").map(|field| {
        let dir = resolve(base, field.value);
        let models = models::discover_models(&mut ctx, &dir, &field.span);
        (dir, models)
    });
    let source = load_source(&mut ctx, &top, base, env);
    let destination = load_destination(&mut ctx, &top, base, env);

    let problems = ctx.into_problems();
    match (state_dir, models_dir, source, destination) {
        (Some(state_dir), Some((models_dir, models)), Some(source), Some(destination))
            if problems.is_empty() =>
        {
            Ok(Pipeline {
                config_path,
                state_dir,
                models_dir,
                source,
                destination,
                models,
            })
        }
        _ => Err(LoadError::Problems {
            path: config_path,
            problems,
        }),
    }
}

/// A path from the config, relative to the config file's folder.
fn resolve(base: &Path, value: &str) -> PathBuf {
    let joined = base.join(value);
    std::path::absolute(&joined).unwrap_or(joined)
}

fn check_state_dir(ctx: &mut Ctx<'_>, field: &Field<&str>, base: &Path) -> Option<PathBuf> {
    let dir = resolve(base, field.value);
    let shown = dir.display();
    if dir.exists() && !dir.is_dir() {
        ctx.report(&field.span, format!("`state_dir` {shown} is not a folder"));
        return None;
    }
    if let Err(error) = fs::create_dir_all(&dir) {
        ctx.report(
            &field.span,
            format!("`state_dir` {shown} cannot be created: {error}"),
        );
        return None;
    }
    let probe = dir.join(WRITE_CHECK);
    if let Err(error) = fs::write(&probe, b"").and_then(|()| fs::remove_file(&probe)) {
        ctx.report(
            &field.span,
            format!("`state_dir` {shown} is not writable: {error}"),
        );
        return None;
    }
    Some(dir)
}

fn load_source(
    ctx: &mut Ctx<'_>,
    top: &Section<'_, '_>,
    base: &Path,
    env: &dyn Env,
) -> Option<Source> {
    let (name, section) = single_entry(ctx, top, "source")?;
    let kind = match entry_kind(ctx, &section, SOURCE_KINDS)? {
        "postgres" => SourceKind::Postgres(load_postgres_source(ctx, &section, base, env)?),
        other => unreachable!("`{other}` is not in SOURCE_KINDS"),
    };
    Some(Source { name: name?, kind })
}

/// The connection, table, publication, and slot of a `postgres` source. All
/// are checked before giving up on any of them.
fn load_postgres_source(
    ctx: &mut Ctx<'_>,
    section: &Section<'_, '_>,
    base: &Path,
    env: &dyn Env,
) -> Option<PostgresSourceConfig> {
    let conn = parse_postgres(ctx, section, env, base, SOURCE_KEYS);
    let label = section.label();
    let table = section.required_string(ctx, "table").and_then(|field| {
        TableName::parse(field.value).or_else(|| {
            ctx.report(
                &field.span,
                format!("`table` in {label} must be `table` or `schema.table`, each part at most 63 bytes"),
            );
            None
        })
    });
    let mut identifier = |key: &str, what: &str| {
        let field = section.required_string(ctx, key)?;
        if is_valid_slot_name(field.value) {
            return Some(field.value.to_string());
        }
        ctx.report(
            &field.span,
            format!("`{key}` in {label} is not a valid {what} name: use lowercase letters, digits, or underscores, at most 63 characters"),
        );
        None
    };
    let publication = identifier("publication", "publication");
    let slot = identifier("slot", "slot");
    Some(PostgresSourceConfig {
        conn: conn?,
        table: table?,
        publication: publication?,
        slot: slot?,
    })
}

fn load_destination(
    ctx: &mut Ctx<'_>,
    top: &Section<'_, '_>,
    base: &Path,
    env: &dyn Env,
) -> Option<Destination> {
    let (name, section) = single_entry(ctx, top, "destination")?;
    let kind = match entry_kind(ctx, &section, DESTINATION_KINDS)? {
        "jsonl" => load_jsonl(ctx, &section, base)?,
        "postgres" => DestinationKind::Postgres(parse_postgres(ctx, &section, env, base, &[])?),
        other => unreachable!("`{other}` is not in DESTINATION_KINDS"),
    };
    Some(Destination { name: name?, kind })
}

fn load_jsonl(
    ctx: &mut Ctx<'_>,
    section: &Section<'_, '_>,
    base: &Path,
) -> Option<DestinationKind> {
    section.finish(ctx, JSONL_KEYS);
    let field = section.required_string(ctx, "path")?;
    let path = resolve(base, field.value);
    let (shown, label) = (path.display(), section.label());
    if path.is_dir() {
        ctx.report(
            &field.span,
            format!("`path` {shown} in {label} is a folder"),
        );
        return None;
    }
    if !path.parent().is_some_and(Path::is_dir) {
        ctx.report(
            &field.span,
            format!("`path` {shown} in {label} is in a folder that does not exist"),
        );
        return None;
    }
    Some(DestinationKind::Jsonl { path })
}

/// The one entry of `[group.<name>]`. The name is `None` when it breaks the
/// name rule; the entry is still returned so its settings get checked.
fn single_entry<'a, 'i>(
    ctx: &mut Ctx<'_>,
    top: &Section<'a, 'i>,
    group: &str,
) -> Option<(Option<String>, Section<'a, 'i>)> {
    let none_configured = format!("no {group} configured: add a [{group}.<name>] section");
    if !top.has(group) {
        ctx.report_general(none_configured);
        return None;
    }
    let entries = top.table(ctx, group)?.value;
    // `[source]` holding settings directly: a likely slip, worth its own message.
    let unnamed = entries
        .get("kind")
        .is_some_and(|kind| !matches!(kind.get_ref(), toml::de::DeValue::Table(_)));
    if unnamed {
        let span = top.key_span(group).unwrap_or(0..0);
        ctx.report(
            &span,
            format!("[{group}] needs a name: write it as [{group}.<name>]"),
        );
        return None;
    }
    let mut by_position: Vec<_> = entries.iter().collect();
    by_position.sort_by_key(|(key, _)| key.span().start);
    match by_position[..] {
        [] => {
            let span = top.key_span(group).unwrap_or(0..0);
            ctx.report(&span, none_configured);
            None
        }
        [(key, value)] => {
            let name = key.get_ref().as_ref();
            let label = format!("[{group}.{name}]");
            let valid_name = is_valid_name(name);
            if !valid_name {
                ctx.report(
                    &key.span(),
                    format!("`{name}` is not a valid {group} name: {NAME_RULE}"),
                );
            }
            let toml::de::DeValue::Table(table) = value.get_ref() else {
                ctx.report(&value.span(), format!("{label} must be a table"));
                return None;
            };
            let section = Section::new(label, Some(value.span()), table);
            Some((valid_name.then(|| name.to_string()), section))
        }
        [_, (second, _), ..] => {
            let labels: Vec<String> = entries
                .keys()
                .map(|key| format!("[{group}.{}]", key.get_ref()))
                .collect();
            ctx.report(
                &second.span(),
                format!(
                    "only one {group} is allowed; found {}: {}",
                    labels.len(),
                    labels.join(", ")
                ),
            );
            None
        }
    }
}

/// The entry's `kind`, if it is present and one of `kinds`.
fn entry_kind<'a>(
    ctx: &mut Ctx<'_>,
    section: &Section<'a, '_>,
    kinds: &[&'static str],
) -> Option<&'a str> {
    let field = section.required_string(ctx, "kind")?;
    if kinds.contains(&field.value) {
        return Some(field.value);
    }
    let hint = suggest(field.value, kinds)
        .map(|near| format!(" (did you mean `{near}`?)"))
        .unwrap_or_default();
    ctx.report(
        &field.span,
        format!(
            "unknown kind `{}` in {}{hint}; valid kinds: {}",
            field.value,
            section.label(),
            kinds.join(", ")
        ),
    );
    None
}
