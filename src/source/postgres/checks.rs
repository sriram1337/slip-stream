//! The startup checks on a Postgres source, and what each problem says.

use std::fmt;

use super::connect::Endpoint;
use crate::config::TableName;
use crate::config::names::quote_ident;

/// The oldest server slip-stream reads: Postgres 14.
const MIN_VERSION_NUM: u32 = 140000;

/// A problem the startup checks found. Each message names what to fix and
/// never holds a secret.
#[derive(Debug)]
pub enum CheckError {
    /// S1
    CannotConnect { at: Endpoint, reason: String },
    /// S2
    LoginRejected { at: Endpoint, reason: String },
    /// S3
    NoReplicationRole { at: Endpoint, user: String },
    /// S4
    ServerTooOld { at: Endpoint, version: String },
    /// S5
    WalLevel { at: Endpoint, value: String },
    /// S6
    NoTable {
        table: TableName,
        database: String,
        near: Option<String>,
    },
    /// S7
    NotATable {
        table: TableName,
        kind: &'static str,
    },
    /// S8
    NoKey { table: TableName },
    /// S8
    IdentityNothing { table: TableName },
    /// S9
    LargeValues {
        table: TableName,
        columns: Vec<String>,
        index: Option<String>,
        slot: String,
    },
    /// S10
    NoPublication {
        publication: String,
        table: TableName,
        slot: String,
    },
    /// S11
    PublishOps {
        publication: String,
        missing: Vec<&'static str>,
    },
    /// S12
    NotPublished {
        publication: String,
        table: TableName,
    },
    /// S13
    Filtered {
        publication: String,
        table: TableName,
        what: &'static str,
    },
    /// S14
    NoSlot { slot: String },
    /// S15
    WrongSlot {
        slot: String,
        database: String,
        problem: String,
    },
    /// S16
    SlotInUse { slot: String, pid: i32 },
    /// S17
    SlotInvalidated { slot: String },
    /// A check's query failed.
    Query {
        purpose: &'static str,
        reason: String,
    },
}

/// Messages name tables, roles, and publications as configured; the SQL
/// fixes in them quote identifiers that need it.
impl fmt::Display for CheckError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CheckError::CannotConnect { at, reason } => {
                write!(f, "cannot connect to {at}: {reason}")
            }
            CheckError::LoginRejected { at, reason } => {
                write!(f, "{at} rejected the login: {reason}")
            }
            CheckError::NoReplicationRole { at, user } => write!(
                f,
                "role {user} cannot open a replication connection to {at}\n  ALTER ROLE {} WITH REPLICATION;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md",
                quote_ident(user)
            ),
            CheckError::ServerTooOld { at, version } => write!(
                f,
                "{at} runs Postgres {version}; slip-stream needs Postgres 14 or later"
            ),
            CheckError::WalLevel { at, value } => write!(
                f,
                "{at} has wal_level = {value}; slip-stream needs wal_level = logical, which takes a server restart"
            ),
            CheckError::NoTable {
                table,
                database,
                near,
            } => {
                write!(f, "table {table} does not exist in database {database}")?;
                match near {
                    Some(near) => write!(f, " (did you mean {near}?)"),
                    None => Ok(()),
                }
            }
            CheckError::NotATable { table, kind } => write!(
                f,
                "{table} is a {kind}; slip-stream follows ordinary tables only"
            ),
            CheckError::NoKey { table } => {
                let sql = table.sql();
                write!(
                    f,
                    "{table} has no key: it needs a primary key, or a replica identity that names a unique index\n  ALTER TABLE {sql} ADD PRIMARY KEY (<columns>);\n  or: ALTER TABLE {sql} REPLICA IDENTITY USING INDEX <unique index>;"
                )
            }
            CheckError::IdentityNothing { table } => write!(
                f,
                "{table} has REPLICA IDENTITY NOTHING, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE {} REPLICA IDENTITY DEFAULT;",
                table.sql()
            ),
            CheckError::LargeValues {
                table,
                columns,
                index,
                slot,
            } => {
                let sql = table.sql();
                write!(
                    f,
                    "{table} has columns that can hold large values ({}); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL",
                    columns.join(", ")
                )?;
                if let Some(index) = index {
                    write!(
                        f,
                        "\n  ALTER TABLE {sql} ADD PRIMARY KEY USING INDEX {};",
                        quote_ident(index)
                    )?;
                }
                write!(
                    f,
                    "\n  ALTER TABLE {sql} REPLICA IDENTITY FULL;\n  If slot {slot} already exists, drop and recreate it after this change."
                )
            }
            CheckError::NoPublication {
                publication,
                table,
                slot,
            } => write!(
                f,
                "publication {publication} does not exist\n  CREATE PUBLICATION {} FOR TABLE {};\n  If slot {slot} already exists, drop and recreate it after creating the publication.",
                quote_ident(publication),
                table.sql()
            ),
            CheckError::PublishOps {
                publication,
                missing,
            } => write!(
                f,
                "publication {publication} does not publish {}\n  ALTER PUBLICATION {} SET (publish = 'insert, update, delete, truncate');",
                missing.join(", "),
                quote_ident(publication)
            ),
            CheckError::NotPublished { publication, table } => write!(
                f,
                "publication {publication} does not include {table}\n  ALTER PUBLICATION {} ADD TABLE {};",
                quote_ident(publication),
                table.sql()
            ),
            CheckError::Filtered {
                publication,
                table,
                what,
            } => {
                let (name, sql) = (quote_ident(publication), table.sql());
                write!(
                    f,
                    "publication {publication} publishes only some {what} of {table}; slip-stream needs the whole table\n  ALTER PUBLICATION {name} DROP TABLE {sql};\n  ALTER PUBLICATION {name} ADD TABLE {sql};"
                )
            }
            CheckError::NoSlot { slot } => write!(
                f,
                "replication slot {slot} does not exist\n  SELECT pg_create_logical_replication_slot({}, 'pgoutput');",
                sql_literal(slot)
            ),
            CheckError::WrongSlot {
                slot,
                database,
                problem,
            } => write!(
                f,
                "replication slot {slot} {problem}; slip-stream needs a logical slot using pgoutput in database {database}"
            ),
            CheckError::SlotInUse { slot, pid } => {
                write!(f, "replication slot {slot} is in use by process {pid}")
            }
            CheckError::SlotInvalidated { slot } => {
                let literal = sql_literal(slot);
                write!(
                    f,
                    "replication slot {slot} has been invalidated, so the changes it held are lost. The usual cause is max_slot_wal_keep_size. Start over with a new slot and a new change file:\n  SELECT pg_drop_replication_slot({literal});\n  SELECT pg_create_logical_replication_slot({literal}, 'pgoutput');"
                )
            }
            CheckError::Query { purpose, reason } => {
                write!(f, "cannot check {purpose}: {reason}")
            }
        }
    }
}

impl std::error::Error for CheckError {}

/// `text` as an SQL string literal.
pub fn sql_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// S4: the server must be Postgres 14 or later.
pub fn check_version(version_num: u32, at: &Endpoint, version: &str) -> Result<(), CheckError> {
    if version_num < MIN_VERSION_NUM {
        return Err(CheckError::ServerTooOld {
            at: at.clone(),
            version: version.to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at() -> Endpoint {
        Endpoint {
            user: "u".into(),
            host: "h".into(),
            port: 5432,
            database: "d".into(),
        }
    }

    #[test]
    fn versions_below_14_are_refused() {
        let at = at();
        assert!(check_version(140000, &at, "14.0").is_ok());
        assert!(check_version(180001, &at, "18.1").is_ok());
        assert_eq!(
            check_version(130012, &at, "13.12").unwrap_err().to_string(),
            "u@h:5432/d runs Postgres 13.12; slip-stream needs Postgres 14 or later"
        );
    }

    #[test]
    fn sql_literals_double_inner_quotes() {
        assert_eq!(sql_literal("orders"), "'orders'");
        assert_eq!(sql_literal("o'brien''s"), "'o''brien''''s'");
    }

    #[test]
    fn every_message_reads_as_specified() {
        let orders = TableName::parse("public.orders").unwrap();
        let spaced = TableName::parse("Sales.Order Lines").unwrap();
        let cases: Vec<(CheckError, &str)> = vec![
            (
                CheckError::CannotConnect {
                    at: at(),
                    reason: "io error: refused".into(),
                },
                "cannot connect to u@h:5432/d: io error: refused",
            ),
            (
                CheckError::LoginRejected {
                    at: at(),
                    reason: "password authentication failed for user \"u\"".into(),
                },
                "u@h:5432/d rejected the login: password authentication failed for user \"u\"",
            ),
            (
                CheckError::NoReplicationRole {
                    at: at(),
                    user: "u".into(),
                },
                "role u cannot open a replication connection to u@h:5432/d\n  ALTER ROLE u WITH REPLICATION;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md",
            ),
            (
                CheckError::NoReplicationRole {
                    at: at(),
                    user: "App User".into(),
                },
                "role App User cannot open a replication connection to u@h:5432/d\n  ALTER ROLE \"App User\" WITH REPLICATION;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md",
            ),
            (
                CheckError::ServerTooOld {
                    at: at(),
                    version: "13.12".into(),
                },
                "u@h:5432/d runs Postgres 13.12; slip-stream needs Postgres 14 or later",
            ),
            (
                CheckError::WalLevel {
                    at: at(),
                    value: "replica".into(),
                },
                "u@h:5432/d has wal_level = replica; slip-stream needs wal_level = logical, which takes a server restart",
            ),
            (
                CheckError::NoTable {
                    table: TableName::parse("public.ordrs").unwrap(),
                    database: "slip".into(),
                    near: Some("public.orders".into()),
                },
                "table public.ordrs does not exist in database slip (did you mean public.orders?)",
            ),
            (
                CheckError::NoTable {
                    table: TableName::parse("public.ordrs").unwrap(),
                    database: "slip".into(),
                    near: None,
                },
                "table public.ordrs does not exist in database slip",
            ),
            (
                CheckError::NotATable {
                    table: orders.clone(),
                    kind: "materialized view",
                },
                "public.orders is a materialized view; slip-stream follows ordinary tables only",
            ),
            (
                CheckError::NoKey {
                    table: spaced.clone(),
                },
                "Sales.Order Lines has no key: it needs a primary key, or a replica identity that names a unique index\n  ALTER TABLE \"Sales\".\"Order Lines\" ADD PRIMARY KEY (<columns>);\n  or: ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY USING INDEX <unique index>;",
            ),
            (
                CheckError::IdentityNothing {
                    table: orders.clone(),
                },
                "public.orders has REPLICA IDENTITY NOTHING, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE public.orders REPLICA IDENTITY DEFAULT;",
            ),
            (
                CheckError::LargeValues {
                    table: orders.clone(),
                    columns: vec!["note".into(), "body".into()],
                    index: None,
                    slot: "s".into(),
                },
                "public.orders has columns that can hold large values (note, body); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL\n  ALTER TABLE public.orders REPLICA IDENTITY FULL;\n  If slot s already exists, drop and recreate it after this change.",
            ),
            (
                CheckError::LargeValues {
                    table: spaced.clone(),
                    columns: vec!["note".into()],
                    index: Some("Order Lines_key".into()),
                    slot: "s".into(),
                },
                "Sales.Order Lines has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL\n  ALTER TABLE \"Sales\".\"Order Lines\" ADD PRIMARY KEY USING INDEX \"Order Lines_key\";\n  ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY FULL;\n  If slot s already exists, drop and recreate it after this change.",
            ),
            (
                CheckError::NoPublication {
                    publication: "p".into(),
                    table: orders.clone(),
                    slot: "s".into(),
                },
                "publication p does not exist\n  CREATE PUBLICATION p FOR TABLE public.orders;\n  If slot s already exists, drop and recreate it after creating the publication.",
            ),
            (
                CheckError::PublishOps {
                    publication: "p".into(),
                    missing: vec!["delete", "truncate"],
                },
                "publication p does not publish delete, truncate\n  ALTER PUBLICATION p SET (publish = 'insert, update, delete, truncate');",
            ),
            (
                CheckError::NotPublished {
                    publication: "p".into(),
                    table: orders.clone(),
                },
                "publication p does not include public.orders\n  ALTER PUBLICATION p ADD TABLE public.orders;",
            ),
            (
                CheckError::Filtered {
                    publication: "p".into(),
                    table: orders.clone(),
                    what: "rows and columns",
                },
                "publication p publishes only some rows and columns of public.orders; slip-stream needs the whole table\n  ALTER PUBLICATION p DROP TABLE public.orders;\n  ALTER PUBLICATION p ADD TABLE public.orders;",
            ),
            (
                CheckError::NotPublished {
                    publication: "user".into(),
                    table: orders.clone(),
                },
                "publication user does not include public.orders\n  ALTER PUBLICATION \"user\" ADD TABLE public.orders;",
            ),
            (
                CheckError::NoSlot { slot: "s".into() },
                "replication slot s does not exist\n  SELECT pg_create_logical_replication_slot('s', 'pgoutput');",
            ),
            (
                CheckError::WrongSlot {
                    slot: "s".into(),
                    database: "slip".into(),
                    problem: "uses the test_decoding plugin".into(),
                },
                "replication slot s uses the test_decoding plugin; slip-stream needs a logical slot using pgoutput in database slip",
            ),
            (
                CheckError::SlotInUse {
                    slot: "s".into(),
                    pid: 4242,
                },
                "replication slot s is in use by process 4242",
            ),
            (
                CheckError::SlotInvalidated { slot: "s".into() },
                "replication slot s has been invalidated, so the changes it held are lost. The usual cause is max_slot_wal_keep_size. Start over with a new slot and a new change file:\n  SELECT pg_drop_replication_slot('s');\n  SELECT pg_create_logical_replication_slot('s', 'pgoutput');",
            ),
            (
                CheckError::Query {
                    purpose: "wal_level",
                    reason: "server error: boom".into(),
                },
                "cannot check wal_level: server error: boom",
            ),
        ];
        for (error, expected) in cases {
            assert_eq!(error.to_string(), expected);
        }
    }
}
