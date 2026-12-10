//! A Postgres source, read through a logical replication slot.

pub mod checks;
pub mod connect;
pub mod pgoutput;

use pgwire_replication::ReplicationClient;

use checks::{CheckError, check_version};
use connect::{Endpoint, classify_connect, replication_config};

use crate::config::PostgresSourceConfig;

/// A checked replication session on a Postgres source. It holds the client,
/// whose settings hold the password, so it has no `Debug`.
pub struct PostgresSource {
    #[expect(
        dead_code,
        reason = "the session stays open for the checks and streaming that follow"
    )]
    client: ReplicationClient,
    endpoint: Endpoint,
    server_version: String,
}

impl PostgresSource {
    /// Connects and runs the startup checks over the one replication
    /// session. It runs only `IDENTIFY_SYSTEM` and `SHOW`.
    pub async fn connect(config: &PostgresSourceConfig) -> Result<PostgresSource, CheckError> {
        let at = Endpoint::from(&config.conn);
        let fail = |error| classify_connect(error, &at);
        let mut client = ReplicationClient::connect_gated(replication_config(config))
            .await
            .map_err(fail)?;
        // A gated client connects in the background; its first command
        // reports a failure to connect, log in, or open the session.
        client.identify_system().await.map_err(fail)?;

        let version_num = show(&mut client, "server_version_num", "the server version").await?;
        let server_version = show(&mut client, "server_version", "the server version").await?;
        let version_num = version_num.parse().map_err(|_| CheckError::Query {
            purpose: "the server version",
            reason: format!("server_version_num is {version_num:?}, not a number"),
        })?;
        check_version(version_num, &at, &server_version)?;

        let wal_level = show(&mut client, "wal_level", "wal_level").await?;
        if wal_level != "logical" {
            return Err(CheckError::WalLevel {
                at,
                value: wal_level,
            });
        }

        Ok(PostgresSource {
            client,
            endpoint: at,
            server_version,
        })
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// The server's version, as `SHOW server_version` gives it.
    pub fn server_version(&self) -> &str {
        &self.server_version
    }
}

/// The value of a server setting. `purpose` names the check, should it fail.
async fn show(
    client: &mut ReplicationClient,
    setting: &str,
    purpose: &'static str,
) -> Result<String, CheckError> {
    let query = |reason: String| CheckError::Query { purpose, reason };
    let rows = client
        .simple_query(&format!("SHOW {setting}"))
        .await
        .map_err(|error| query(error.to_string()))?;
    let value = rows
        .first()
        .and_then(|row| row.first())
        .and_then(Option::as_ref)
        .ok_or_else(|| query(format!("SHOW {setting} returned no value")))?;
    Ok(String::from_utf8_lossy(value).into_owned())
}
