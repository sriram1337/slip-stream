//! A Postgres source, read through a logical replication slot.

pub mod checks;
pub mod connect;
pub mod mapper;
pub mod pgoutput;

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use pgwire_replication::{Lsn, PgWireError, ReplicationClient};

use checks::{CheckError, TableInfo, check_publication, check_slot, check_table, check_version};
use connect::{Endpoint, classify_connect, replication_config, sqlstate};
use mapper::{ChangeMapper, StreamError};

use super::{Source, SourceEvent, StreamIdentity};
use crate::config::PostgresSourceConfig;
use crate::position::Position;

/// How long `shutdown` waits for the last confirmation to reach the server,
/// and how often it looks.
const CONFIRM_WAIT: Duration = Duration::from_secs(2);
const CONFIRM_POLL: Duration = Duration::from_millis(50);

/// A checked replication session on a Postgres source. It holds the client,
/// whose settings hold the password, so it has no `Debug`.
pub struct PostgresSource {
    client: ReplicationClient,
    identity: StreamIdentity,
    table: TableInfo,
    endpoint: Endpoint,
    server_version: String,
    slot: String,
    publication: String,
    mapper: ChangeMapper,
    /// Events mapped but not yet returned by `next`.
    queue: VecDeque<SourceEvent>,
    /// The highest position passed to `confirm`.
    confirmed: Option<Position>,
    /// Whether `start` sent START_REPLICATION.
    started: bool,
}

impl PostgresSource {
    /// Connects and runs the startup checks over the one replication
    /// session, in the order server, table, publication, slot. It runs only
    /// `IDENTIFY_SYSTEM`, `SHOW`, and `SELECT`s on the catalog.
    pub async fn connect(config: &PostgresSourceConfig) -> Result<PostgresSource, CheckError> {
        let at = Endpoint::from(&config.conn);
        let fail = |error| classify_connect(error, &at);
        let mut client = ReplicationClient::connect_gated(replication_config(config))
            .await
            .map_err(fail)?;
        // A gated client connects in the background; its first command
        // reports a failure to connect, log in, or open the session.
        let system = client.identify_system().await.map_err(fail)?;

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

        let database = &config.conn.database;
        let table = check_table(&mut client, &config.table, database, &config.slot).await?;
        check_publication(
            &mut client,
            &config.publication,
            &table,
            &config.slot,
            version_num,
        )
        .await?;
        let confirmed = check_slot(&mut client, &config.slot, database, version_num).await?;

        let identity = StreamIdentity {
            names: vec![
                ("system_id", system.system_id),
                ("database", database.clone()),
                ("table", config.table.to_string()),
                ("slot", config.slot.clone()),
            ],
            timeline: system.timeline,
            confirmed,
        };
        Ok(PostgresSource {
            client,
            identity,
            mapper: ChangeMapper::new(table.clone()),
            table,
            endpoint: at,
            server_version,
            slot: config.slot.clone(),
            publication: config.publication.clone(),
            queue: VecDeque::new(),
            confirmed: None,
            started: false,
        })
    }

    /// What this stream is: the server, database, table, and slot, the
    /// server's timeline, and the slot's confirmed position.
    pub fn identity(&self) -> &StreamIdentity {
        &self.identity
    }

    /// The table, as the checks found it.
    pub fn table(&self) -> &TableInfo {
        &self.table
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// The server's version, as `SHOW server_version` gives it.
    pub fn server_version(&self) -> &str {
        &self.server_version
    }

    fn stream_error(&self, error: PgWireError) -> StreamError {
        stream_error(error, &self.endpoint, &self.slot, &self.publication)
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

impl Source for PostgresSource {
    type Error = StreamError;

    fn identity(&self) -> &StreamIdentity {
        &self.identity
    }

    async fn start(&mut self, after: Option<Position>) -> Result<(), StreamError> {
        let sent = self.client.start().await;
        self.started = true;
        sent.map_err(|error| self.stream_error(error))?;
        self.client
            .wait_started()
            .await
            .map_err(|error| self.stream_error(error))?;
        if let Some(after) = after {
            self.client.update_applied_lsn(Lsn(after.0));
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<SourceEvent>, StreamError> {
        loop {
            if let Some(event) = self.queue.pop_front() {
                return Ok(Some(event));
            }
            // The one await, so that `next` is cancel-safe: the client's
            // channel keeps an event until `recv` returns it, and the mapper
            // and the queue keep everything after that.
            let event = match self.client.recv().await {
                Ok(Some(event)) => event,
                Ok(None) => {
                    return Err(StreamError::Lost {
                        at: self.endpoint.to_string(),
                        reason: "the stream ended".to_string(),
                    });
                }
                Err(error) => return Err(self.stream_error(error)),
            };
            self.mapper.on_event(event, &mut self.queue)?;
        }
    }

    fn confirm(&mut self, position: Position) {
        // the client sends it within its status interval
        self.client.update_applied_lsn(Lsn(position.0));
        self.confirmed = self.confirmed.max(Some(position));
    }

    async fn shutdown(mut self) {
        if !self.started {
            // A session that never started waits for commands, not for a
            // stop: dropping the client ends it.
            return;
        }
        // The client's stop sends no confirmation of its own, so wait until
        // a status update has carried the last one.
        if let Some(confirmed) = self.confirmed {
            let metrics = self.client.metrics();
            let deadline = Instant::now() + CONFIRM_WAIT;
            while metrics.last_applied_lsn().0 < confirmed.0
                && self.client.is_running()
                && Instant::now() < deadline
            {
                tokio::time::sleep(CONFIRM_POLL).await;
            }
        }
        let _ = self.client.shutdown().await;
    }
}

/// What an error from the replication session means. A slot created before
/// its publication fails with "publication ... does not exist" (42704) once
/// Postgres decodes a change; anything else ends the stream.
fn stream_error(error: PgWireError, at: &Endpoint, slot: &str, publication: &str) -> StreamError {
    if sqlstate(&error) == Some("42704") && error.to_string().contains("publication") {
        return StreamError::SlotBeforePublication {
            slot: slot.to_string(),
            publication: publication.to_string(),
        };
    }
    StreamError::Lost {
        at: at.to_string(),
        reason: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at() -> Endpoint {
        Endpoint {
            user: "rep".into(),
            host: "db".into(),
            port: 5432,
            database: "app".into(),
        }
    }

    #[test]
    fn a_missing_publication_is_r5_and_anything_else_is_r1() {
        let missing =
            PgWireError::Server("publication \"pub_a\" does not exist (SQLSTATE 42704)".into());
        let error = stream_error(missing, &at(), "slot_a", "pub_a");
        assert!(
            matches!(&error, StreamError::SlotBeforePublication { slot, publication }
                if slot == "slot_a" && publication == "pub_a"),
            "{error:?}"
        );

        // the same code for another object
        let other = PgWireError::Server("type \"x\" does not exist (SQLSTATE 42704)".into());
        assert_eq!(
            stream_error(other, &at(), "slot_a", "pub_a").to_string(),
            "lost the replication stream from rep@db:5432/app: server error: type \"x\" does not exist (SQLSTATE 42704)"
        );

        let ended = PgWireError::Server(
            "terminating connection due to administrator command (SQLSTATE 57P01)".into(),
        );
        assert_eq!(
            stream_error(ended, &at(), "slot_a", "pub_a").to_string(),
            "lost the replication stream from rep@db:5432/app: server error: terminating connection due to administrator command (SQLSTATE 57P01)"
        );
    }
}
