//! The replication connection: the client's settings, built from ours, and
//! what a failure to connect means.

use std::fmt;
use std::time::Duration;

use pgwire_replication::config::SslMode as WireMode;
use pgwire_replication::{Lsn, PgWireError, ReplicationConfig, TlsConfig};

use super::checks::CheckError;
use crate::config::{PostgresConn, PostgresSourceConfig, RootCert, SslMode, Tls};

/// Session settings pinned so the text form of values never depends on the
/// server's defaults.
const OPTIONS: &str = "-c DateStyle=ISO -c IntervalStyle=postgres -c TimeZone=UTC -c extra_float_digits=3 -c bytea_output=hex -c lc_monetary=C";
const APPLICATION_NAME: &str = "slip-stream";
const STATUS_INTERVAL: Duration = Duration::from_secs(1);

/// Who and where a connection goes, as messages show it. Holds no secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub user: String,
    pub host: String,
    pub port: u16,
    pub database: String,
}

impl From<&PostgresConn> for Endpoint {
    fn from(conn: &PostgresConn) -> Endpoint {
        Endpoint {
            user: conn.user.clone(),
            host: conn.host.clone(),
            port: conn.port,
            database: conn.database.clone(),
        }
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}@{}:{}/{}",
            self.user, self.host, self.port, self.database
        )
    }
}

/// The client's settings for `source`. The result holds the password and
/// derives `Debug`: never format it.
pub fn replication_config(source: &PostgresSourceConfig) -> ReplicationConfig {
    let conn = &source.conn;
    let password = conn.password.as_ref().map(|p| p.expose()).unwrap_or("");
    let mut cfg = if conn.host.starts_with('/') {
        // a Unix socket folder: libpq never uses TLS over a socket
        ReplicationConfig::unix(
            conn.host.as_str(),
            conn.port,
            conn.user.as_str(),
            password,
            conn.database.as_str(),
            source.slot.as_str(),
            source.publication.as_str(),
        )
    } else {
        // the config keeps an IPv6 address in the brackets its URL had
        let host = conn
            .host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(&conn.host);
        ReplicationConfig::new(
            host,
            conn.user.as_str(),
            password,
            conn.database.as_str(),
            source.slot.as_str(),
            source.publication.as_str(),
        )
        .with_port(conn.port)
        .with_tls(tls_config(&conn.tls))
    };
    cfg.options = Some(OPTIONS.to_string());
    cfg.application_name = Some(
        conn.application_name
            .clone()
            .unwrap_or_else(|| APPLICATION_NAME.to_string()),
    );
    cfg.status_interval = STATUS_INTERVAL;
    cfg.start_lsn = Lsn::ZERO;
    cfg
}

/// libpq's `sslmode` and `sslrootcert`, as the client takes them. A root
/// certificate file turns `require` into `verify-ca`, as in libpq.
fn tls_config(tls: &Tls) -> TlsConfig {
    let file = match &tls.root_cert {
        Some(RootCert::File(path)) => Some(path.clone()),
        Some(RootCert::System) | None => None,
    };
    match tls.mode {
        SslMode::Disable => TlsConfig::disabled(),
        SslMode::Prefer => TlsConfig {
            mode: WireMode::Prefer,
            ..Default::default()
        },
        SslMode::Require if tls.root_cert.is_none() => TlsConfig::require(),
        SslMode::Require | SslMode::VerifyCa => TlsConfig::verify_ca(file),
        SslMode::VerifyFull => TlsConfig::verify_full(file),
    }
}

/// The SQLSTATE code of a server error: the `xxxxx` of the trailing
/// `(SQLSTATE xxxxx)` the client appends.
pub fn sqlstate(error: &PgWireError) -> Option<&str> {
    let PgWireError::Server(text) = error else {
        return None;
    };
    split_sqlstate(text).map(|(_, code)| code)
}

/// A server error's text and its code.
fn split_sqlstate(text: &str) -> Option<(&str, &str)> {
    let (message, code) = text.strip_suffix(')')?.rsplit_once(" (SQLSTATE ")?;
    (code.len() == 5 && code.bytes().all(|b| b.is_ascii_alphanumeric())).then_some((message, code))
}

/// What a failure to connect, log in, or open the session means. A login
/// error (28P01 or 28000) or an authentication failure is `LoginRejected`.
/// A 42501 is `NoReplicationRole` only when it is the walsender permission
/// error ("... to start walsender" before Postgres 16, "... to start WAL
/// sender" from 16); a 42501 for anything else, such as a missing CONNECT
/// privilege on the database, is `CannotConnect`, like every other error.
pub fn classify_connect(error: PgWireError, at: &Endpoint) -> CheckError {
    let at = at.clone();
    match &error {
        PgWireError::Server(text) => match split_sqlstate(text) {
            Some((message, "28P01" | "28000")) => CheckError::LoginRejected {
                at,
                reason: message.to_string(),
            },
            Some((message, "42501"))
                if message.contains("walsender") || message.contains("WAL sender") =>
            {
                CheckError::NoReplicationRole {
                    user: at.user.clone(),
                    at,
                }
            }
            _ => CheckError::CannotConnect {
                at,
                reason: error.to_string(),
            },
        },
        PgWireError::Auth(reason) => CheckError::LoginRejected {
            at,
            reason: reason.clone(),
        },
        _ => CheckError::CannotConnect {
            at,
            reason: error.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::PathBuf;
    use std::time::Duration;

    use super::*;
    use crate::config::{Secret, SecretFrom, TableName};

    fn source(host: &str, tls: Tls) -> PostgresSourceConfig {
        PostgresSourceConfig {
            conn: PostgresConn {
                user: "rep".into(),
                host: host.into(),
                port: 6543,
                database: "app".into(),
                password: Some(Secret::new("s3cret".into())),
                tls,
                application_name: None,
                secret_from: SecretFrom::PasswordEnv("PW".into()),
            },
            table: TableName::parse("public.orders").unwrap(),
            publication: "pub_a".into(),
            slot: "slot_a".into(),
        }
    }

    fn at() -> Endpoint {
        Endpoint {
            user: "u".into(),
            host: "h".into(),
            port: 5432,
            database: "d".into(),
        }
    }

    #[test]
    fn tls_settings_map_to_the_client() {
        let ca = PathBuf::from("/certs/ca.pem");
        let file = Some(RootCert::File(ca.clone()));
        let cases = [
            (SslMode::Disable, None, TlsConfig::disabled()),
            (
                SslMode::Prefer,
                None,
                TlsConfig {
                    mode: WireMode::Prefer,
                    ..Default::default()
                },
            ),
            (SslMode::Require, None, TlsConfig::require()),
            (
                SslMode::Require,
                file.clone(),
                TlsConfig::verify_ca(Some(ca.clone())),
            ),
            (
                SslMode::VerifyCa,
                file.clone(),
                TlsConfig::verify_ca(Some(ca.clone())),
            ),
            (
                SslMode::VerifyFull,
                file.clone(),
                TlsConfig::verify_full(Some(ca.clone())),
            ),
            (
                SslMode::VerifyFull,
                Some(RootCert::System),
                TlsConfig::verify_full(None),
            ),
        ];
        for (mode, root_cert, expected) in cases {
            let tls = Tls { mode, root_cert };
            let cfg = replication_config(&source("db.internal", tls.clone()));
            assert_eq!(cfg.tls, expected, "{tls:?}");
            assert!(!cfg.is_unix_socket());
        }

        // libpq never uses TLS over a Unix socket
        let tls = Tls {
            mode: SslMode::Require,
            root_cert: None,
        };
        let cfg = replication_config(&source("/var/run/postgresql", tls));
        assert!(cfg.is_unix_socket());
        assert_eq!(cfg.tls, TlsConfig::disabled());
        assert_eq!(cfg.host, "/var/run/postgresql");
    }

    #[test]
    fn the_connection_pins_text_formats() {
        let cfg = replication_config(&source("db.internal", Tls::default()));
        assert_eq!(
            cfg.options.as_deref(),
            Some(
                "-c DateStyle=ISO -c IntervalStyle=postgres -c TimeZone=UTC -c extra_float_digits=3 -c bytea_output=hex -c lc_monetary=C"
            )
        );
        assert_eq!(cfg.status_interval, Duration::from_secs(1));
        assert_eq!(cfg.start_lsn, Lsn::ZERO);
        assert_eq!(cfg.application_name.as_deref(), Some("slip-stream"));
        assert_eq!(
            (cfg.host.as_str(), cfg.port, cfg.user.as_str()),
            ("db.internal", 6543, "rep")
        );
        assert_eq!(
            (
                cfg.database.as_str(),
                cfg.slot.as_str(),
                cfg.publication.names()
            ),
            ("app", "slot_a", &["pub_a".to_string()][..])
        );
        // compared without assert_eq, so a failure never prints it
        assert!(cfg.password == "s3cret");

        let mut named = source("db.internal", Tls::default());
        named.conn.application_name = Some("orders-feed".into());
        named.conn.password = None;
        let cfg = replication_config(&named);
        assert_eq!(cfg.application_name.as_deref(), Some("orders-feed"));
        assert!(cfg.password.is_empty());
    }

    #[test]
    fn an_ipv6_host_is_connected_to_without_its_brackets() {
        let cfg = replication_config(&source("[::1]", Tls::default()));
        assert_eq!(cfg.host, "::1");
        let conn = source("[::1]", Tls::default()).conn;
        assert_eq!(Endpoint::from(&conn).to_string(), "rep@[::1]:6543/app");
    }

    #[test]
    fn sqlstate_is_read_from_server_errors() {
        let server = PgWireError::Server(
            "password authentication failed for user \"u\" (SQLSTATE 28P01)".into(),
        );
        assert_eq!(sqlstate(&server), Some("28P01"));
        let io = PgWireError::from(io::Error::new(io::ErrorKind::ConnectionRefused, "refused"));
        assert_eq!(sqlstate(&io), None);
        assert_eq!(sqlstate(&PgWireError::Server("no code".into())), None);
    }

    #[test]
    fn login_and_privilege_errors_are_classified() {
        let rejected = classify_connect(
            PgWireError::Server(
                "password authentication failed for user \"u\" (SQLSTATE 28P01)".into(),
            ),
            &at(),
        );
        assert!(matches!(rejected, CheckError::LoginRejected { .. }));
        assert_eq!(
            rejected.to_string(),
            "u@h:5432/d rejected the login: password authentication failed for user \"u\""
        );

        let no_entry = classify_connect(
            PgWireError::Server("no pg_hba.conf entry for host (SQLSTATE 28000)".into()),
            &at(),
        );
        assert_eq!(
            no_entry.to_string(),
            "u@h:5432/d rejected the login: no pg_hba.conf entry for host"
        );

        let auth = classify_connect(
            PgWireError::Auth("unsupported auth method code: 5".into()),
            &at(),
        );
        assert_eq!(
            auth.to_string(),
            "u@h:5432/d rejected the login: unsupported auth method code: 5"
        );

        // Postgres 14 and 15 word it one way, 16 and later another
        for text in [
            "must be superuser or replication role to start walsender (SQLSTATE 42501)",
            "permission denied to start WAL sender (SQLSTATE 42501)",
        ] {
            let role = classify_connect(PgWireError::Server(text.into()), &at());
            assert!(
                matches!(role, CheckError::NoReplicationRole { .. }),
                "{text}"
            );
            assert_eq!(
                role.to_string(),
                "role u cannot open a replication connection to u@h:5432/d\n  ALTER ROLE u WITH REPLICATION;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md"
            );
        }

        // the same code for a missing CONNECT privilege needs another fix
        let no_connect = classify_connect(
            PgWireError::Server("permission denied for database \"slip\" (SQLSTATE 42501)".into()),
            &at(),
        );
        assert!(matches!(no_connect, CheckError::CannotConnect { .. }));
        assert_eq!(
            no_connect.to_string(),
            "cannot connect to u@h:5432/d: server error: permission denied for database \"slip\" (SQLSTATE 42501)"
        );

        let io = classify_connect(
            PgWireError::from(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                "Connection refused (os error 61)",
            )),
            &at(),
        );
        assert_eq!(
            io.to_string(),
            "cannot connect to u@h:5432/d: io error: Connection refused (os error 61)"
        );

        let missing_db = classify_connect(
            PgWireError::Server("database \"d\" does not exist (SQLSTATE 3D000)".into()),
            &at(),
        );
        assert_eq!(
            missing_db.to_string(),
            "cannot connect to u@h:5432/d: server error: database \"d\" does not exist (SQLSTATE 3D000)"
        );
    }
}
