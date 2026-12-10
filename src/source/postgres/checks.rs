//! The startup checks on a Postgres source, and what each problem says.

use std::fmt;
use std::str::FromStr;

use pgwire_replication::{QueryRow, ReplicationClient};

use super::connect::Endpoint;
use crate::config::TableName;
use crate::config::names::quote_ident;
use crate::config::problem::suggest;
use crate::position::Position;

/// The oldest server slip-stream reads: Postgres 14.
const MIN_VERSION_NUM: u32 = 140000;

/// What each group of catalog queries checks, for `CheckError::Query`.
const TABLE: &str = "the table";
const PUBLICATION: &str = "the publication";
const SLOT: &str = "the replication slot";

/// A column of the table, as the catalog has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogColumn {
    pub name: String,
    pub type_oid: u32,
}

/// A table that passed the checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableInfo {
    pub table: TableName,
    pub oid: u32,
    /// In column order, without dropped columns.
    pub columns: Vec<CatalogColumn>,
    /// The key's column names, in key order.
    pub key: Vec<String>,
    /// Whether the table is `REPLICA IDENTITY FULL`.
    pub full: bool,
}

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
    /// S8: the index a replica identity names was dropped. `primary` says
    /// whether the table has a primary key.
    IdentityIndexGone { table: TableName, primary: bool },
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
            CheckError::IdentityIndexGone { table, primary } => {
                let sql = table.sql();
                write!(
                    f,
                    "{table} has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE {sql} REPLICA IDENTITY DEFAULT;"
                )?;
                if !primary {
                    write!(f, "\n  ALTER TABLE {sql} ADD PRIMARY KEY (<columns>);")?;
                }
                Ok(())
            }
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

/// `text` as an SQL string literal that means `text` whether
/// `standard_conforming_strings` is on or off: `'…'` with each `'` doubled,
/// or, when `text` holds a backslash, `E'…'` with each `\` doubled too.
pub fn sql_literal(text: &str) -> String {
    let quoted = text.replace('\'', "''");
    if text.contains('\\') {
        format!("E'{}'", quoted.replace('\\', r"\\"))
    } else {
        format!("'{quoted}'")
    }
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

/// S6 to S9: the table exists, is an ordinary table, has a key, and is
/// `REPLICA IDENTITY FULL` if any column can hold large values. `database`
/// and `slot` only go into messages.
pub async fn check_table(
    client: &mut ReplicationClient,
    table: &TableName,
    database: &str,
    slot: &str,
) -> Result<TableInfo, CheckError> {
    let schema = sql_literal(&table.schema);
    let rows = select(
        client,
        TABLE,
        &format!(
            "select c.oid, c.relkind, c.relispartition, c.relreplident \
             from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where n.nspname = {schema} and c.relname = {}",
            sql_literal(&table.name)
        ),
    )
    .await?;
    let Some(row) = rows.first() else {
        return Err(CheckError::NoTable {
            table: table.clone(),
            database: database.to_string(),
            near: near_table(client, table).await?,
        });
    };
    let row = Row::new(row, TABLE);
    let oid: u32 = row.parse(0)?;
    let identity = row.text(3)?;

    let kind = match (row.text(1)?, row.flag(2)?) {
        ("r", false) => None,
        ("r", true) => Some("partition"),
        ("p", _) => Some("partitioned table"),
        ("v", _) => Some("view"),
        ("m", _) => Some("materialized view"),
        ("f", _) => Some("foreign table"),
        _ => Some("relation of another kind"),
    };
    if let Some(kind) = kind {
        return Err(CheckError::NotATable {
            table: table.clone(),
            kind,
        });
    }

    // (attnum, column, whether it can hold large values)
    let rows = select(
        client,
        TABLE,
        &format!(
            "select attnum, attname, atttypid, attlen = -1 and attstorage <> 'p' \
             from pg_catalog.pg_attribute \
             where attrelid = {oid} and attnum > 0 and not attisdropped \
             order by attnum"
        ),
    )
    .await?;
    let mut columns = Vec::with_capacity(rows.len());
    for row in &rows {
        let row = Row::new(row, TABLE);
        let column = CatalogColumn {
            name: row.text(1)?.to_string(),
            type_oid: row.parse(2)?,
        };
        columns.push((row.parse::<i16>(0)?, column, row.flag(3)?));
    }
    let name_of = |attnum: i16| {
        columns
            .iter()
            .find(|(n, _, _)| *n == attnum)
            .map(|(_, column, _)| column.name.clone())
    };

    let rows = select(
        client,
        TABLE,
        &format!(
            "select i.indisprimary, i.indisreplident, i.indkey, c.relname, i.indnkeyatts \
             from pg_catalog.pg_index i \
             join pg_catalog.pg_class c on c.oid = i.indexrelid \
             where i.indrelid = {oid} and (i.indisprimary or i.indisreplident)"
        ),
    )
    .await?;
    let (mut primary, mut replident) = (None, None);
    for row in &rows {
        let row = Row::new(row, TABLE);
        let index = row.text(3)?;
        // `indkey` is the index's attnums, separated by spaces: its key
        // columns, the first `indnkeyatts`, then any INCLUDE columns, which
        // Postgres leaves out of a row's identity
        let key_columns: usize = row.parse(4)?;
        let mut key = Vec::new();
        for attnum in row.text(2)?.split_whitespace().take(key_columns) {
            let name = attnum
                .parse()
                .ok()
                .and_then(name_of)
                .ok_or_else(|| CheckError::Query {
                    purpose: TABLE,
                    reason: format!(
                        "index {index} names column number {attnum}, which {table} does not have"
                    ),
                })?;
            key.push(name);
        }
        if row.flag(0)? {
            primary = Some(key.clone());
        }
        if row.flag(1)? {
            replident = Some((index.to_string(), key));
        }
    }

    let key = match (identity, &replident) {
        ("n", _) => {
            return Err(CheckError::IdentityNothing {
                table: table.clone(),
            });
        }
        ("i", Some((_, key))) => key.clone(),
        // the index was dropped; the identity still says "index"
        ("i", None) => {
            return Err(CheckError::IdentityIndexGone {
                table: table.clone(),
                primary: primary.is_some(),
            });
        }
        _ => primary.clone().ok_or_else(|| CheckError::NoKey {
            table: table.clone(),
        })?,
    };

    let full = identity == "f";
    let large: Vec<String> = columns
        .iter()
        .filter(|(_, _, large)| *large)
        .map(|(_, column, _)| column.name.clone())
        .collect();
    if !large.is_empty() && !full {
        return Err(CheckError::LargeValues {
            table: table.clone(),
            columns: large,
            index: match primary {
                None => replident.map(|(index, _)| index),
                Some(_) => None,
            },
            slot: slot.to_string(),
        });
    }

    Ok(TableInfo {
        table: table.clone(),
        oid,
        columns: columns.into_iter().map(|(_, column, _)| column).collect(),
        key,
        full,
    })
}

/// The closest name in the table's schema to the table's, when one is close.
async fn near_table(
    client: &mut ReplicationClient,
    table: &TableName,
) -> Result<Option<String>, CheckError> {
    let rows = select(
        client,
        TABLE,
        &format!(
            "select c.relname from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where n.nspname = {} and c.relkind in ('r', 'p', 'v', 'm', 'f') \
             order by c.relname",
            sql_literal(&table.schema)
        ),
    )
    .await?;
    let names = rows
        .iter()
        .map(|row| Row::new(row, TABLE).text(0))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(suggest(&table.name, &names).map(|near| format!("{}.{near}", table.schema)))
}

/// S10 to S13: the publication exists, publishes every kind of change, and
/// includes the whole table. Row and column filters exist from Postgres 15.
pub async fn check_publication(
    client: &mut ReplicationClient,
    publication: &str,
    table: &TableInfo,
    slot: &str,
    version_num: u32,
) -> Result<(), CheckError> {
    let name = sql_literal(publication);
    let rows = select(
        client,
        PUBLICATION,
        &format!(
            "select pubinsert, pubupdate, pubdelete, pubtruncate \
             from pg_catalog.pg_publication where pubname = {name}"
        ),
    )
    .await?;
    let Some(row) = rows.first() else {
        return Err(CheckError::NoPublication {
            publication: publication.to_string(),
            table: table.table.clone(),
            slot: slot.to_string(),
        });
    };
    let row = Row::new(row, PUBLICATION);
    let mut missing = Vec::new();
    for (i, op) in ["insert", "update", "delete", "truncate"]
        .into_iter()
        .enumerate()
    {
        if !row.flag(i)? {
            missing.push(op);
        }
    }
    if !missing.is_empty() {
        return Err(CheckError::PublishOps {
            publication: publication.to_string(),
            missing,
        });
    }

    let rows = select(
        client,
        PUBLICATION,
        &published_sql(&name, table.oid, version_num),
    )
    .await?;
    let published = match rows.first() {
        Some(row) => Row::new(row, PUBLICATION).flag(0)?,
        None => false,
    };
    if !published {
        return Err(CheckError::NotPublished {
            publication: publication.to_string(),
            table: table.table.clone(),
        });
    }

    if version_num >= 150000 {
        let rows = select(
            client,
            PUBLICATION,
            &format!(
                "select r.prqual is not null, r.prattrs is not null \
                 from pg_catalog.pg_publication_rel r \
                 join pg_catalog.pg_publication p on p.oid = r.prpubid \
                 where p.pubname = {name} and r.prrelid = {}",
                table.oid
            ),
        )
        .await?;
        // a publication of all tables or of a schema has no row here
        if let Some(row) = rows.first() {
            let row = Row::new(row, PUBLICATION);
            let what = match (row.flag(0)?, row.flag(1)?) {
                (true, true) => Some("rows and columns"),
                (true, false) => Some("rows"),
                (false, true) => Some("columns"),
                (false, false) => None,
            };
            if let Some(what) = what {
                return Err(CheckError::Filtered {
                    publication: publication.to_string(),
                    table: table.table.clone(),
                    what,
                });
            }
        }
    }
    Ok(())
}

/// S12's query: one row whose one column says whether publication `name`
/// (an SQL literal) includes table `oid`, which is an ordinary table and not
/// a partition. It reads the catalogs as psql's `\d` does, and never
/// `pg_publication_tables`: that view looks the publication up by name
/// through this session's catalog cache, and pgoutput then finds it there
/// while decoding changes made before the publication existed, so on
/// Postgres 14 to 17 it skips them instead of failing as it should.
fn published_sql(name: &str, oid: u32, version_num: u32) -> String {
    let listed = "select 1 from pg_catalog.pg_publication_rel r \
                  where r.prpubid = p.oid and r.prrelid = c.oid";
    // A publication of all tables or of a schema includes only the tables
    // Postgres can publish: not unlogged, temporary, or system tables.
    let publishable = "pg_catalog.pg_relation_is_publishable(c.oid)";
    // From 19 a publication of all tables can leave tables out with EXCEPT,
    // which pg_publication_rel records with prexcept
    let (all, explicit) = if version_num >= 190000 {
        (format!(" and not exists ({listed})"), " and not r.prexcept")
    } else {
        (String::new(), "")
    };
    // schema publications exist from 15
    let schema = if version_num >= 150000 {
        format!(
            " or ({publishable} and exists (select 1 from pg_catalog.pg_publication_namespace s \
             where s.pnpubid = p.oid and s.pnnspid = c.relnamespace))"
        )
    } else {
        String::new()
    };
    format!(
        "select (p.puballtables and {publishable}{all}) \
         or exists ({listed}{explicit}){schema} \
         from pg_catalog.pg_publication p, pg_catalog.pg_class c \
         where p.pubname = {name} and c.oid = {oid}"
    )
}

/// S14 to S17: the slot exists, is a pgoutput slot in `database`, is not in
/// use, and is not invalidated. Returns its `confirmed_flush_lsn`.
pub async fn check_slot(
    client: &mut ReplicationClient,
    slot: &str,
    database: &str,
    version_num: u32,
) -> Result<Position, CheckError> {
    // `conflicting` exists from 16; 17 adds `invalidation_reason`
    let invalidated = match version_num {
        170000.. => "wal_status = 'lost' or invalidation_reason is not null",
        160000.. => "wal_status = 'lost' or conflicting",
        _ => "wal_status = 'lost'",
    };
    let rows = select(
        client,
        SLOT,
        &format!(
            "select slot_type, plugin, database, active, active_pid, \
             coalesce({invalidated}, false), confirmed_flush_lsn \
             from pg_catalog.pg_replication_slots where slot_name = {}",
            sql_literal(slot)
        ),
    )
    .await?;
    let Some(row) = rows.first() else {
        return Err(CheckError::NoSlot {
            slot: slot.to_string(),
        });
    };
    let row = Row::new(row, SLOT);
    let wrong = |problem: String| CheckError::WrongSlot {
        slot: slot.to_string(),
        database: database.to_string(),
        problem,
    };
    match row.text(0)? {
        "logical" => {}
        kind => return Err(wrong(format!("is a {kind} slot"))),
    }
    match row.text(1)? {
        "pgoutput" => {}
        plugin => return Err(wrong(format!("uses the {plugin} plugin"))),
    }
    let owner = row.text(2)?;
    if owner != database {
        return Err(wrong(format!("belongs to database {owner}")));
    }
    if row.flag(3)?
        && let Some(pid) = row.get(4)?
    {
        return Err(CheckError::SlotInUse {
            slot: slot.to_string(),
            pid: parse(pid, SLOT)?,
        });
    }
    if row.flag(5)? {
        return Err(CheckError::SlotInvalidated {
            slot: slot.to_string(),
        });
    }
    // A logical slot gets its confirmed position when it is created; only
    // a slot still being created, and so in use, has none.
    match row.get(6)? {
        Some(confirmed) => parse(confirmed, SLOT),
        None => Err(CheckError::Query {
            purpose: SLOT,
            reason: format!(
                "replication slot {slot} has no confirmed_flush_lsn yet; try again once it is created"
            ),
        }),
    }
}

/// The rows of `sql`, a catalog query for `purpose`.
async fn select(
    client: &mut ReplicationClient,
    purpose: &'static str,
    sql: &str,
) -> Result<Vec<QueryRow>, CheckError> {
    client
        .simple_query(sql)
        .await
        .map_err(|error| CheckError::Query {
            purpose,
            reason: error.to_string(),
        })
}

/// `text`, a value of a catalog query for `purpose`, as a `T`.
fn parse<T: FromStr>(text: &str, purpose: &'static str) -> Result<T, CheckError> {
    text.parse().map_err(|_| unexpected(text, purpose))
}

fn unexpected(text: &str, purpose: &'static str) -> CheckError {
    CheckError::Query {
        purpose,
        reason: format!("the server answered {text:?}, which is not a value of the expected type"),
    }
}

/// One row of a catalog query's answer, which is in text format.
struct Row<'a> {
    values: &'a QueryRow,
    purpose: &'static str,
}

impl<'a> Row<'a> {
    fn new(values: &'a QueryRow, purpose: &'static str) -> Row<'a> {
        Row { values, purpose }
    }

    /// Column `i`, or `None` when it is NULL.
    fn get(&self, i: usize) -> Result<Option<&'a str>, CheckError> {
        let malformed = |reason: String| CheckError::Query {
            purpose: self.purpose,
            reason,
        };
        match self.values.get(i) {
            None => Err(malformed(format!("the server's answer has no column {i}"))),
            Some(None) => Ok(None),
            Some(Some(bytes)) => std::str::from_utf8(bytes)
                .map(Some)
                .map_err(|_| malformed(format!("column {i} of the server's answer is not UTF-8"))),
        }
    }

    /// Column `i`, which must not be NULL.
    fn text(&self, i: usize) -> Result<&'a str, CheckError> {
        self.get(i)?.ok_or_else(|| CheckError::Query {
            purpose: self.purpose,
            reason: format!("column {i} of the server's answer is NULL"),
        })
    }

    /// Column `i`, a boolean (`t` or `f`).
    fn flag(&self, i: usize) -> Result<bool, CheckError> {
        match self.text(i)? {
            "t" => Ok(true),
            "f" => Ok(false),
            other => Err(unexpected(other, self.purpose)),
        }
    }

    /// Column `i`, parsed.
    fn parse<T: FromStr>(&self, i: usize) -> Result<T, CheckError> {
        parse(self.text(i)?, self.purpose)
    }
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
    fn sql_literals_read_the_same_whatever_standard_conforming_strings_is() {
        assert_eq!(sql_literal("orders"), "'orders'");
        // a quote is doubled
        assert_eq!(sql_literal("o'brien''s"), "'o''brien''''s'");
        // a backslash makes an escape string, with the backslash doubled
        assert_eq!(sql_literal(r"back\slash"), r"E'back\\slash'");
        assert_eq!(sql_literal(r"\\"), r"E'\\\\'");
        // both: each is doubled
        assert_eq!(sql_literal(r"o'b\c"), r"E'o''b\\c'");
        assert_eq!(sql_literal(r"\'"), r"E'\\'''");
    }

    #[test]
    fn s12_reads_the_catalogs_for_each_version() {
        assert_eq!(
            published_sql("'p'", 42, 140000),
            "select (p.puballtables and pg_catalog.pg_relation_is_publishable(c.oid)) \
             or exists (select 1 from pg_catalog.pg_publication_rel r \
             where r.prpubid = p.oid and r.prrelid = c.oid) \
             from pg_catalog.pg_publication p, pg_catalog.pg_class c \
             where p.pubname = 'p' and c.oid = 42"
        );
        for version_num in [140000, 150000, 180000, 190000] {
            let sql = published_sql("'p'", 42, version_num);
            // the view would cache the publication in the session
            assert!(!sql.contains("publication_tables"), "{sql}");
            assert_eq!(
                sql.contains("pg_publication_namespace"),
                version_num >= 150000,
                "{sql}"
            );
            assert_eq!(sql.contains("prexcept"), version_num >= 190000, "{sql}");
        }
        assert!(published_sql("'p'", 42, 190000).contains(
            "(p.puballtables and pg_catalog.pg_relation_is_publishable(c.oid) and not exists ("
        ));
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
                CheckError::IdentityIndexGone {
                    table: orders.clone(),
                    primary: true,
                },
                "public.orders has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE public.orders REPLICA IDENTITY DEFAULT;",
            ),
            (
                CheckError::IdentityIndexGone {
                    table: spaced.clone(),
                    primary: false,
                },
                "Sales.Order Lines has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY DEFAULT;\n  ALTER TABLE \"Sales\".\"Order Lines\" ADD PRIMARY KEY (<columns>);",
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
