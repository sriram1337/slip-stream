//! Postgres connection settings, in one of three forms.

use std::fmt;
use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};

use percent_encoding::percent_decode_str;
use url::Url;

use super::doc::{Ctx, Section};
use super::secret::{Env, Secret, read_env_secret};

/// How hard to insist on TLS, as libpq's `sslmode` means it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SslMode {
    Disable,
    #[default]
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl SslMode {
    pub fn parse(text: &str) -> Option<SslMode> {
        Some(match text {
            "disable" => SslMode::Disable,
            "prefer" => SslMode::Prefer,
            "require" => SslMode::Require,
            "verify-ca" => SslMode::VerifyCa,
            "verify-full" => SslMode::VerifyFull,
            _ => return None,
        })
    }
}

impl fmt::Display for SslMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            SslMode::Disable => "disable",
            SslMode::Prefer => "prefer",
            SslMode::Require => "require",
            SslMode::VerifyCa => "verify-ca",
            SslMode::VerifyFull => "verify-full",
        })
    }
}

/// Where trusted root certificates come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootCert {
    File(PathBuf),
    System,
}

/// A connection's TLS settings.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Tls {
    pub mode: SslMode,
    pub root_cert: Option<RootCert>,
}

/// A Postgres connection. Only `password` is secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresConn {
    pub user: String,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub password: Option<Secret>,
    pub tls: Tls,
    pub application_name: Option<String>,
    pub secret_from: SecretFrom,
}

/// Which environment variable the connection's secret came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SecretFrom {
    UrlEnv(String),
    PasswordEnv(String),
    Nothing,
}

pub const POSTGRES_KEYS: &[&str] = &[
    "kind",
    "url_env",
    "url",
    "password_env",
    "host",
    "port",
    "database",
    "user",
    "password",
    "sslmode",
    "sslrootcert",
];

const DEFAULT_PORT: u16 = 5432;
const FIELD_KEYS: &[&str] = &["host", "port", "database", "user"];
const TLS_KEYS: &[&str] = &["sslmode", "sslrootcert"];
const PASSWORD_ADVICE: &str =
    "put the password in an environment variable and name it with `password_env`";

const NOT_POSTGRES: &str = "is not a valid postgres:// URL";
const NO_HOST: &str = "does not name a host";
const NO_USER: &str = "does not name a user";
const NO_DATABASE: &str = "does not name a database";

/// Reads a `postgres` source or destination. Calls `finish` on the section.
pub fn parse_postgres(
    ctx: &mut Ctx<'_>,
    section: &Section<'_, '_>,
    env: &dyn Env,
    base: &Path,
    extra_keys: &[&str],
) -> Option<PostgresConn> {
    section.finish(ctx, &[POSTGRES_KEYS, extra_keys].concat());
    let label = section.label();
    if let Some(span) = section.key_span("password") {
        ctx.report(
            &span,
            format!("`password` is not allowed in {label}: {PASSWORD_ADVICE}"),
        );
    }

    let url_env = section.has("url_env");
    let url = section.has("url");
    let fields = FIELD_KEYS.iter().any(|key| section.has(key));
    let forms = [url_env, url, fields].into_iter().filter(|&f| f).count();
    if forms == 0 {
        section.report(
            ctx,
            format!("{label} has no connection settings: set `url_env`, or `url`, or `host`, `database`, and `user`"),
        );
        return None;
    }
    if forms > 1 || (url_env && section.has("password_env")) {
        section.report(
            ctx,
            format!("{label} mixes connection settings: use `url_env` alone, or `url`, or `host`, `database`, and `user`"),
        );
        return None;
    }

    if url_env || url {
        let mut misplaced = false;
        for key in TLS_KEYS {
            if let Some(span) = section.key_span(key) {
                ctx.report(
                    &span,
                    format!("`{key}` in {label} only works with `host`, `database`, and `user`: with a URL, use its `{key}` parameter"),
                );
                misplaced = true;
            }
        }
        let conn = if url_env {
            from_url_env(ctx, section, env, base)
        } else {
            from_url(ctx, section, env, base)
        };
        return conn.filter(|_| !misplaced);
    }
    from_fields(ctx, section, env, base)
}

fn from_fields(
    ctx: &mut Ctx<'_>,
    section: &Section<'_, '_>,
    env: &dyn Env,
    base: &Path,
) -> Option<PostgresConn> {
    let host = section.required_string(ctx, "host");
    let database = section.required_string(ctx, "database");
    let user = section.required_string(ctx, "user");
    let port = if section.has("port") {
        section.port(ctx, "port").map(|f| f.value)
    } else {
        Some(DEFAULT_PORT)
    };
    let tls = fields_tls(ctx, section, base);
    let secret = password_env(ctx, section, env);
    let (password, secret_from) = secret?;
    Some(PostgresConn {
        user: user?.value.to_string(),
        host: host?.value.to_string(),
        port: port?,
        database: database?.value.to_string(),
        password,
        tls: tls?,
        application_name: None,
        secret_from,
    })
}

/// The `sslmode` and `sslrootcert` keys. `None` when either has a problem.
fn fields_tls(ctx: &mut Ctx<'_>, section: &Section<'_, '_>, base: &Path) -> Option<Tls> {
    let mode = section.string(ctx, "sslmode");
    let root = section.string(ctx, "sslrootcert");
    if (section.has("sslmode") && mode.is_none()) || (section.has("sslrootcert") && root.is_none())
    {
        return None;
    }
    let label = section.label();
    let tls = tls_settings(
        label,
        mode.as_ref().map(|f| f.value),
        root.as_ref().map(|f| f.value),
        base,
        Some(label),
    );
    tls.map_err(|fault| {
        let (first, second) = if fault.on_root {
            (&root, &mode)
        } else {
            (&mode, &root)
        };
        if let Some(field) = first.as_ref().or(second.as_ref()) {
            ctx.report(&field.span, fault.message);
        }
    })
    .ok()
}

fn from_url(
    ctx: &mut Ctx<'_>,
    section: &Section<'_, '_>,
    env: &dyn Env,
    base: &Path,
) -> Option<PostgresConn> {
    let label = section.label();
    let secret = password_env(ctx, section, env);
    let field = section.string(ctx, "url")?;
    if contains_password(field.value) {
        ctx.report(
            &field.span,
            format!("the `url` in {label} contains a password: {PASSWORD_ADVICE}"),
        );
        return None;
    }
    let w = format!("the `url` in {label}");
    let parts = parse_url(field.value)
        .map_err(|fault| ctx.report(&field.span, format!("{w} {fault}")))
        .ok()?;
    let conn = url_conn(ctx, &field.span, &w, Some(label), base, parts, false)?;
    let (password, secret_from) = secret?;
    Some(PostgresConn {
        password,
        secret_from,
        ..conn
    })
}

fn from_url_env(
    ctx: &mut Ctx<'_>,
    section: &Section<'_, '_>,
    env: &dyn Env,
    base: &Path,
) -> Option<PostgresConn> {
    let label = section.label();
    let name = section.string(ctx, "url_env")?;
    let secret = read_env_secret(ctx, label, "url_env", &name, env)?;
    let w = format!("{} (named by `url_env` in {label})", name.value);
    let parts = parse_url(secret.expose())
        .map_err(|fault| ctx.report(&name.span, format!("{w} {fault}")))
        .ok()?;
    let conn = url_conn(ctx, &name.span, &w, None, base, parts, true)?;
    Some(PostgresConn {
        secret_from: SecretFrom::UrlEnv(name.value.to_string()),
        ..conn
    })
}

/// A connection from a URL's parts, once its parameters are checked. The
/// password comes from the URL; the caller sets `secret_from`. `quote_in` is
/// the label to name an unreadable `sslrootcert` path under, if the path may
/// be quoted.
fn url_conn(
    ctx: &mut Ctx<'_>,
    span: &Range<usize>,
    w: &str,
    quote_in: Option<&str>,
    base: &Path,
    parts: UrlParts,
    allow_password: bool,
) -> Option<PostgresConn> {
    let mut mode = None;
    let mut root = None;
    let mut application_name = None;
    let mut password = parts.password;
    for (key, value) in parts.params {
        match key.as_str() {
            "sslmode" => mode = Some(value),
            "sslrootcert" => root = Some(value),
            "application_name" => application_name = Some(value),
            "password" if allow_password => password = Some(Secret::new(value)),
            _ => {
                ctx.report(
                    span,
                    format!("{w} has parameter `{key}`, which slip-stream does not support"),
                );
                return None;
            }
        }
    }
    let tls = tls_settings(w, mode.as_deref(), root.as_deref(), base, quote_in)
        .map_err(|fault| ctx.report(span, fault.message))
        .ok()?;
    Some(PostgresConn {
        user: parts.user,
        host: parts.host,
        port: parts.port,
        database: parts.database,
        password,
        tls,
        application_name,
        secret_from: SecretFrom::Nothing,
    })
}

/// A TLS rule that the settings break, and which key to point at.
struct TlsFault {
    on_root: bool,
    message: String,
}

/// Checks `sslmode` and `sslrootcert` against each other and the file system.
/// `w` names where they were written. An unreadable file's path is quoted only
/// when `quote_in` gives the label to quote it under.
fn tls_settings(
    w: &str,
    mode: Option<&str>,
    root: Option<&str>,
    base: &Path,
    quote_in: Option<&str>,
) -> Result<Tls, TlsFault> {
    let fault = |on_root, message| Err(TlsFault { on_root, message });
    let given = match mode {
        None => None,
        Some(text) => match SslMode::parse(text) {
            Some(mode) => Some(mode),
            None => {
                return fault(
                    false,
                    format!(
                        "{w} has an sslmode that is not one of: disable, prefer, require, verify-ca, verify-full"
                    ),
                );
            }
        },
    };
    let system = root == Some("system");
    let mode = match given {
        None if system => SslMode::VerifyFull,
        given => given.unwrap_or_default(),
    };
    match (root, mode) {
        (None, SslMode::VerifyCa | SslMode::VerifyFull) => {
            return fault(
                false,
                format!(
                    "{w} sets sslmode {mode}, which needs `sslrootcert`: a PEM file of trusted root certificates, or `system`"
                ),
            );
        }
        (Some(_), SslMode::Disable | SslMode::Prefer) if !system => {
            return fault(
                true,
                format!(
                    "{w} sets `sslrootcert` with sslmode {mode}, where it has no effect: use require, verify-ca, or verify-full"
                ),
            );
        }
        _ => {}
    }
    if system && mode != SslMode::VerifyFull {
        return fault(
            true,
            format!("{w} sets sslrootcert system, which needs sslmode verify-full"),
        );
    }
    let root_cert = match root {
        None => None,
        Some(_) if system => Some(RootCert::System),
        Some(text) => {
            let path = super::resolve(base, text);
            if let Err(error) = fs::read(&path) {
                let message = match quote_in {
                    Some(label) => format!(
                        "`sslrootcert` {} in {label} cannot be read: {error}",
                        path.display()
                    ),
                    None => format!("{w} names an `sslrootcert` file that cannot be read"),
                };
                return fault(true, message);
            }
            Some(RootCert::File(path))
        }
    };
    Ok(Tls { mode, root_cert })
}

/// The optional `password_env`: `None` when it is present but has a problem.
fn password_env(
    ctx: &mut Ctx<'_>,
    section: &Section<'_, '_>,
    env: &dyn Env,
) -> Option<(Option<Secret>, SecretFrom)> {
    if !section.has("password_env") {
        return Some((None, SecretFrom::Nothing));
    }
    let name = section.string(ctx, "password_env")?;
    let secret = read_env_secret(ctx, section.label(), "password_env", &name, env)?;
    Some((
        Some(secret),
        SecretFrom::PasswordEnv(name.value.to_string()),
    ))
}

fn contains_password(text: &str) -> bool {
    Url::parse(text).is_ok_and(|url| {
        url.password().is_some()
            || query_params(&url)
                .unwrap_or_default()
                .iter()
                .any(|(key, _)| key == "password" || key == "sslpassword")
    })
}

/// The parts of a connection URL, decoded.
struct UrlParts {
    user: String,
    host: String,
    port: u16,
    database: String,
    password: Option<Secret>,
    params: Vec<(String, String)>,
}

/// Query parameters decoded as libpq decodes them: `%XX` only, so `+` stays
/// a plus sign. A parameter without `=` has an empty value.
fn query_params(url: &Url) -> Result<Vec<(String, String)>, &'static str> {
    url.query()
        .unwrap_or("")
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            Ok((decode(key)?, decode(value)?))
        })
        .collect()
}

fn decode(text: &str) -> Result<String, &'static str> {
    percent_decode_str(text)
        .decode_utf8()
        .map(|s| s.into_owned())
        .map_err(|_| NOT_POSTGRES)
}

/// Parses a connection URL. The error is the fault, never the URL.
fn parse_url(text: &str) -> Result<UrlParts, &'static str> {
    let url = Url::parse(text).map_err(|_| NOT_POSTGRES)?;
    if !matches!(url.scheme(), "postgres" | "postgresql") || url.port() == Some(0) {
        return Err(NOT_POSTGRES);
    }
    let path = url.path();
    let raw_database = path.strip_prefix('/').unwrap_or(path);
    if raw_database.contains('/') {
        return Err(NOT_POSTGRES);
    }
    let user = decode(url.username())?;
    let password = url.password().map(decode).transpose()?.map(Secret::new);
    let database = decode(raw_database)?;
    // A percent-encoded host is how libpq names a Unix-socket folder.
    let host = url.host_str().map(decode).transpose()?;
    let params = query_params(&url)?;
    let host = host.ok_or(NO_HOST)?;
    if user.is_empty() {
        return Err(NO_USER);
    }
    if database.is_empty() {
        return Err(NO_DATABASE);
    }
    Ok(UrlParts {
        user,
        host,
        port: url.port().unwrap_or(DEFAULT_PORT),
        database,
        password,
        params,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::doc::parse;
    use std::collections::HashMap;
    use std::ffi::OsString;

    /// The folder `sslrootcert` paths are relative to, holding `ca.pem`.
    fn base() -> &'static Path {
        static BASE: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();
        BASE.get_or_init(|| {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("ca.pem"), "pem").unwrap();
            dir
        })
        .path()
    }

    fn conn(src: &str, env: &[(&str, &str)]) -> (Option<PostgresConn>, Vec<String>) {
        let table = parse(src).unwrap();
        let env: HashMap<String, OsString> = env
            .iter()
            .map(|(k, v)| (k.to_string(), OsString::from(v)))
            .collect();
        let mut ctx = Ctx::new(src);
        let conn = parse_postgres(
            &mut ctx,
            &Section::new("[source.app]", Some(0..0), &table),
            &env,
            base(),
            &[],
        );
        (
            conn,
            ctx.into_problems()
                .iter()
                .map(ToString::to_string)
                .collect(),
        )
    }

    #[test]
    fn separate_fields_with_password_env() {
        let (c, p) = conn(
            "kind = \"postgres\"\nhost = \"db\"\ndatabase = \"app\"\nuser = \"rep\"\npassword_env = \"PW\"\n",
            &[("PW", "s3cret")],
        );
        assert!(p.is_empty(), "{p:?}");
        assert_eq!(
            c.unwrap(),
            PostgresConn {
                user: "rep".into(),
                host: "db".into(),
                port: 5432,
                database: "app".into(),
                password: Some(Secret::new("s3cret".into())),
                tls: Tls::default(),
                application_name: None,
                secret_from: SecretFrom::PasswordEnv("PW".into()),
            }
        );
    }

    #[test]
    fn separate_fields_without_a_password() {
        let (c, p) = conn(
            "kind = \"postgres\"\nhost = \"db\"\nport = 6000\ndatabase = \"app\"\nuser = \"rep\"\n",
            &[],
        );
        assert!(p.is_empty(), "{p:?}");
        let c = c.unwrap();
        assert_eq!(
            (c.port, c.password, c.secret_from),
            (6000, None, SecretFrom::Nothing)
        );
    }

    #[test]
    fn url_env_takes_the_whole_connection_from_the_environment() {
        let url = "postgres://app%40corp:p%40ss@[::1]:6543/my%20db?sslmode=require&password=q&application_name=a+b%2Bc%20d";
        let (c, p) = conn(
            "kind = \"postgres\"\nurl_env = \"DB_URL\"\n",
            &[("DB_URL", url)],
        );
        assert!(p.is_empty(), "{p:?}");
        let c = c.unwrap();
        assert_eq!(
            (
                c.user.as_str(),
                c.host.as_str(),
                c.port,
                c.database.as_str()
            ),
            ("app@corp", "[::1]", 6543, "my db")
        );
        assert_eq!(c.password.as_ref().map(Secret::expose), Some("q"));
        assert_eq!(
            c.tls,
            Tls {
                mode: SslMode::Require,
                root_cert: None
            }
        );
        assert_eq!(c.application_name.as_deref(), Some("a+b+c d"));
        assert_eq!(c.secret_from, SecretFrom::UrlEnv("DB_URL".into()));
        let debug = format!("{c:?}");
        assert!(
            !debug.contains("p@ss") && !debug.contains("p%40ss") && !debug.contains("\"q\""),
            "{debug}"
        );
    }

    #[test]
    fn parameters_slip_stream_does_not_act_on_are_refused() {
        for (param, name) in [
            ("sslpassword=x", "sslpassword"),
            ("flag", "flag"),
            ("connect_timeout=5", "connect_timeout"),
        ] {
            let (c, p) = conn(
                "kind = \"postgres\"\nurl_env = \"DB_URL\"\n",
                &[("DB_URL", &format!("postgres://u@h/d?{param}"))],
            );
            assert!(c.is_none());
            assert_eq!(
                p,
                [format!(
                    "line 2: DB_URL (named by `url_env` in [source.app]) has parameter `{name}`, which slip-stream does not support"
                )]
            );
        }
    }

    #[test]
    fn url_problems_come_before_parameter_problems() {
        let (_, p) = conn(
            "kind = \"postgres\"\nurl_env = \"DB_URL\"\n",
            &[("DB_URL", "postgres://h/d?flag")],
        );
        assert_eq!(
            p,
            ["line 2: DB_URL (named by `url_env` in [source.app]) does not name a user"]
        );
    }

    fn fields(extra: &str) -> String {
        format!("kind = \"postgres\"\n{extra}host = \"h\"\ndatabase = \"d\"\nuser = \"u\"\n")
    }

    fn problems(src: &str) -> Vec<String> {
        let (c, p) = conn(src, &[]);
        assert!(c.is_none(), "{c:?}");
        p
    }

    #[test]
    fn tls_in_the_fields_form() {
        let ca = base().join("ca.pem");
        let tls = |extra: &str| {
            let (c, p) = conn(&fields(extra), &[]);
            assert!(p.is_empty(), "{p:?}");
            c.unwrap().tls
        };
        assert_eq!(
            tls("sslmode = \"verify-full\"\nsslrootcert = \"ca.pem\"\n"),
            Tls {
                mode: SslMode::VerifyFull,
                root_cert: Some(RootCert::File(ca.clone()))
            }
        );
        assert_eq!(
            tls("sslrootcert = \"system\"\n"),
            Tls {
                mode: SslMode::VerifyFull,
                root_cert: Some(RootCert::System)
            }
        );
        assert_eq!(
            tls("sslmode = \"require\"\nsslrootcert = \"ca.pem\"\n"),
            Tls {
                mode: SslMode::Require,
                root_cert: Some(RootCert::File(ca))
            }
        );
        assert_eq!(tls(""), Tls::default());
    }

    #[test]
    fn tls_follows_libpq_where_it_can_and_refuses_the_rest() {
        let label = "[source.app]";
        assert_eq!(
            problems(&fields("sslmode = \"verify-ca\"\n")),
            [format!(
                "line 2: {label} sets sslmode verify-ca, which needs `sslrootcert`: a PEM file of trusted root certificates, or `system`"
            )]
        );
        assert_eq!(
            problems(&fields("sslrootcert = \"system\"\nsslmode = \"require\"\n")),
            [format!(
                "line 2: {label} sets sslrootcert system, which needs sslmode verify-full"
            )]
        );
        assert_eq!(
            problems(&fields("sslrootcert = \"ca.pem\"\nsslmode = \"prefer\"\n")),
            [format!(
                "line 2: {label} sets `sslrootcert` with sslmode prefer, where it has no effect: use require, verify-ca, or verify-full"
            )]
        );
        assert_eq!(
            problems(&fields("sslmode = \"verify_full\"\n")),
            [format!(
                "line 2: {label} has an sslmode that is not one of: disable, prefer, require, verify-ca, verify-full"
            )]
        );
        assert_eq!(
            problems(&fields(
                "sslrootcert = \"missing.pem\"\nsslmode = \"require\"\n"
            )),
            [format!(
                "line 2: `sslrootcert` {}/missing.pem in {label} cannot be read: No such file or directory (os error 2)",
                base().display()
            )]
        );
        assert_eq!(
            problems("kind = \"postgres\"\nurl = \"postgres://u@h/d\"\nsslmode = \"require\"\n"),
            [format!(
                "line 3: `sslmode` in {label} only works with `host`, `database`, and `user`: with a URL, use its `sslmode` parameter"
            )]
        );
        assert_eq!(
            problems("kind = \"postgres\"\nurl = \"postgres://u@h/d\"\nsslrootcert = \"ca.pem\"\n"),
            [format!(
                "line 3: `sslrootcert` in {label} only works with `host`, `database`, and `user`: with a URL, use its `sslrootcert` parameter"
            )]
        );
    }

    #[test]
    fn tls_in_url_forms() {
        let ca = base().join("ca.pem");
        let (c, p) = conn(
            "kind = \"postgres\"\nurl = \"postgres://u@h/d?sslmode=verify-ca&sslrootcert=ca.pem&application_name=x\"\n",
            &[],
        );
        assert!(p.is_empty(), "{p:?}");
        let c = c.unwrap();
        assert_eq!(
            c.tls,
            Tls {
                mode: SslMode::VerifyCa,
                root_cert: Some(RootCert::File(ca))
            }
        );
        assert_eq!(c.application_name.as_deref(), Some("x"));

        // the `url` form quotes an unreadable path; `url_env` never does
        let (_, p) = conn(
            "kind = \"postgres\"\nurl = \"postgres://u@h/d?sslrootcert=gone.pem&sslmode=require\"\n",
            &[],
        );
        assert_eq!(
            p,
            [format!(
                "line 2: `sslrootcert` {}/gone.pem in [source.app] cannot be read: No such file or directory (os error 2)",
                base().display()
            )]
        );
        let (_, p) = conn(
            "kind = \"postgres\"\nurl_env = \"DB_URL\"\n",
            &[(
                "DB_URL",
                "postgres://u@h/d?sslrootcert=gone.pem&sslmode=require",
            )],
        );
        assert_eq!(
            p,
            [
                "line 2: DB_URL (named by `url_env` in [source.app]) names an `sslrootcert` file that cannot be read"
            ]
        );
        let (_, p) = conn(
            "kind = \"postgres\"\nurl = \"postgres://u@h/d?sslmode=bogus\"\n",
            &[],
        );
        assert_eq!(
            p,
            [
                "line 2: the `url` in [source.app] has an sslmode that is not one of: disable, prefer, require, verify-ca, verify-full"
            ]
        );
    }

    #[test]
    fn url_in_the_file_with_password_env() {
        let (c, p) = conn(
            "kind = \"postgres\"\nurl = \"postgresql://search@pg.example.com/search\"\npassword_env = \"PW\"\n",
            &[("PW", "s3cret")],
        );
        assert!(p.is_empty(), "{p:?}");
        let c = c.unwrap();
        assert_eq!(
            (
                c.user.as_str(),
                c.host.as_str(),
                c.port,
                c.database.as_str()
            ),
            ("search", "pg.example.com", 5432, "search")
        );
        assert_eq!(c.secret_from, SecretFrom::PasswordEnv("PW".into()));
    }

    #[test]
    fn a_password_in_the_file_is_refused() {
        let in_url = "line 2: the `url` in [source.app] contains a password: put the password in an environment variable and name it with `password_env`";
        for url in [
            "postgres://u:hunter2@h/d",
            "postgres://u@h/d?password=hunter2",
            "postgres://u@h/d?sslpassword=hunter2",
        ] {
            let (c, p) = conn(&format!("kind = \"postgres\"\nurl = \"{url}\"\n"), &[]);
            assert!(c.is_none());
            assert_eq!(p, [in_url], "{url}");
        }
        let (_, p) = conn(
            "kind = \"postgres\"\nhost = \"h\"\ndatabase = \"d\"\nuser = \"u\"\npassword = \"hunter2\"\n",
            &[],
        );
        assert_eq!(
            p,
            [
                "line 5: `password` is not allowed in [source.app]: put the password in an environment variable and name it with `password_env`"
            ]
        );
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
            let (c, p) = conn(
                "kind = \"postgres\"\nurl_env = \"DB_URL\"\n",
                &[("DB_URL", url)],
            );
            assert!(c.is_none(), "{url}");
            assert_eq!(
                p,
                [format!(
                    "line 2: DB_URL (named by `url_env` in [source.app]) {fault}"
                )],
                "{url}"
            );
        }
    }

    #[test]
    fn connection_forms_cannot_be_mixed_or_left_out() {
        let mixed = "line 1: [source.app] mixes connection settings: use `url_env` alone, or `url`, or `host`, `database`, and `user`";
        let (_, p) = conn(
            "kind = \"postgres\"\nurl_env = \"DB_URL\"\npassword_env = \"PW\"\n",
            &[("DB_URL", "postgres://u@h/d"), ("PW", "x")],
        );
        assert_eq!(p, [mixed]);
        let (_, p) = conn(
            "kind = \"postgres\"\nurl = \"postgres://u@h/d\"\nhost = \"h\"\n",
            &[],
        );
        assert_eq!(p, [mixed]);
        let (_, p) = conn("kind = \"postgres\"\n", &[]);
        assert_eq!(
            p,
            [
                "line 1: [source.app] has no connection settings: set `url_env`, or `url`, or `host`, `database`, and `user`"
            ]
        );
        let (_, p) = conn("kind = \"postgres\"\nhost = \"h\"\n", &[]);
        assert_eq!(
            p,
            [
                "line 1: [source.app] is missing required key `database`",
                "line 1: [source.app] is missing required key `user`"
            ]
        );
    }

    #[test]
    fn query_values_keep_plus_signs_as_libpq_does() {
        let url = "postgres://u@h/d?password=ab+cd&application_name=a+b%2Bc%20d";
        let (c, p) = conn(
            "kind = \"postgres\"\nurl_env = \"DB_URL\"\n",
            &[("DB_URL", url)],
        );
        assert!(p.is_empty(), "{p:?}");
        let c = c.unwrap();
        assert_eq!(c.password.as_ref().map(Secret::expose), Some("ab+cd"));
        assert_eq!(c.application_name.as_deref(), Some("a+b+c d"));
    }

    #[test]
    fn a_percent_encoded_socket_host_is_decoded() {
        let (c, p) = conn(
            "kind = \"postgres\"\nurl_env = \"DB_URL\"\n",
            &[("DB_URL", "postgres://u@%2Fvar%2Frun%2Fpostgresql/d")],
        );
        assert!(p.is_empty(), "{p:?}");
        assert_eq!(c.unwrap().host, "/var/run/postgresql");
    }
}
