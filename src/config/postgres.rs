//! Postgres connection settings, in one of three forms.

use percent_encoding::percent_decode_str;
use url::Url;

use super::doc::{Ctx, Section};
use super::secret::{Env, Secret, read_env_secret};

/// A Postgres connection. Only `password` and `params` values are secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresConn {
    pub user: String,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub password: Option<Secret>,
    pub params: Vec<(String, Secret)>,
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
];

const DEFAULT_PORT: u16 = 5432;
const FIELD_KEYS: &[&str] = &["host", "port", "database", "user"];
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

    if url_env {
        from_url_env(ctx, section, env)
    } else if url {
        from_url(ctx, section, env)
    } else {
        from_fields(ctx, section, env)
    }
}

fn from_fields(
    ctx: &mut Ctx<'_>,
    section: &Section<'_, '_>,
    env: &dyn Env,
) -> Option<PostgresConn> {
    let host = section.required_string(ctx, "host");
    let database = section.required_string(ctx, "database");
    let user = section.required_string(ctx, "user");
    let port = if section.has("port") {
        section.port(ctx, "port").map(|f| f.value)
    } else {
        Some(DEFAULT_PORT)
    };
    let (password, secret_from) = password_env(ctx, section, env)?;
    Some(PostgresConn {
        user: user?.value.to_string(),
        host: host?.value.to_string(),
        port: port?,
        database: database?.value.to_string(),
        password,
        params: Vec::new(),
        secret_from,
    })
}

fn from_url(ctx: &mut Ctx<'_>, section: &Section<'_, '_>, env: &dyn Env) -> Option<PostgresConn> {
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
    let parts = match parse_url(field.value) {
        Ok(parts) => parts,
        Err(fault) => {
            ctx.report(&field.span, format!("the `url` in {label} {fault}"));
            return None;
        }
    };
    let (password, secret_from) = secret?;
    Some(parts.into_conn(password, secret_from))
}

fn from_url_env(
    ctx: &mut Ctx<'_>,
    section: &Section<'_, '_>,
    env: &dyn Env,
) -> Option<PostgresConn> {
    let label = section.label();
    let name = section.string(ctx, "url_env")?;
    let secret = read_env_secret(ctx, label, "url_env", &name, env)?;
    match parse_url(secret.expose()) {
        Ok(parts) => {
            let password = parts.password.clone();
            Some(parts.into_conn(password, SecretFrom::UrlEnv(name.value.to_string())))
        }
        Err(fault) => {
            ctx.report(
                &name.span,
                format!("{} (named by `url_env` in {label}) {fault}", name.value),
            );
            None
        }
    }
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
    params: Vec<(String, Secret)>,
}

impl UrlParts {
    fn into_conn(self, password: Option<Secret>, secret_from: SecretFrom) -> PostgresConn {
        PostgresConn {
            user: self.user,
            host: self.host,
            port: self.port,
            database: self.database,
            password,
            params: self.params,
            secret_from,
        }
    }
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
    let params = query_params(&url)?
        .into_iter()
        .map(|(key, value)| (key, Secret::new(value)))
        .collect();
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
                params: vec![],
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
        let url = "postgres://app%40corp:p%40ss@[::1]:6543/my%20db?sslmode=require&password=q";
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
        assert_eq!(c.password.as_ref().map(Secret::expose), Some("p@ss"));
        let params: Vec<(&str, &str)> = c
            .params
            .iter()
            .map(|(k, v)| (k.as_str(), v.expose()))
            .collect();
        assert_eq!(params, [("sslmode", "require"), ("password", "q")]);
        assert_eq!(c.secret_from, SecretFrom::UrlEnv("DB_URL".into()));
        let debug = format!("{c:?}");
        assert!(
            !debug.contains("p@ss") && !debug.contains("p%40ss") && !debug.contains("\"q\""),
            "{debug}"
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
        let url = "postgres://u:pw@h/d?sslpassword=ab+cd&application_name=a+b%2Bc%20d&flag";
        let (c, p) = conn(
            "kind = \"postgres\"\nurl_env = \"DB_URL\"\n",
            &[("DB_URL", url)],
        );
        assert!(p.is_empty(), "{p:?}");
        let c = c.unwrap();
        let params: Vec<(&str, &str)> = c
            .params
            .iter()
            .map(|(k, v)| (k.as_str(), v.expose()))
            .collect();
        assert_eq!(
            params,
            [
                ("sslpassword", "ab+cd"),
                ("application_name", "a+b+c d"),
                ("flag", "")
            ]
        );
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
