//! Turns the replication stream into source events: the tracked table's rows
//! in whole transactions, and progress between them. Error text never holds a
//! value read from the table, because values are customer data.

use std::collections::VecDeque;
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pgwire_replication::ReplicationEvent;

use super::checks::TableInfo;
use super::pgoutput::{self, Datum, Message, OldTuple, Relation};
use crate::change::{BATCH_ROWS, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
use crate::config::TableName;
use crate::position::Position;
use crate::source::SourceEvent;

/// Microseconds from 1970-01-01 to 2000-01-01, where Postgres counts from.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// A problem with the stream. Messages never hold a value read from the
/// table.
#[derive(Debug)]
pub enum StreamError {
    /// R1
    Lost { at: String, reason: String },
    /// R2
    MissingValue {
        table: TableName,
        column: String,
        position: Position,
    },
    /// R3
    Decode { position: Position, detail: String },
    /// R4
    KeyChanged { table: TableName, column: String },
    /// R5: the publication does not exist for a change the slot holds: it
    /// was dropped, or the slot was created before it. Postgres 14 to 17
    /// fail so; 18 and later skip such changes with a warning.
    PublicationMissing { slot: String, publication: String },
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StreamError::Lost { at, reason } => {
                write!(f, "lost the replication stream from {at}: {reason}")
            }
            StreamError::MissingValue {
                table,
                column,
                position,
            } => write!(
                f,
                "{table}: a change at {position} left out the value of {column}, and slip-stream has no copy of it, so this change cannot be recovered. Set REPLICA IDENTITY FULL on {table}, then start over with a new slot and a new change file."
            ),
            StreamError::Decode { position, detail } => write!(
                f,
                "cannot decode a change from the replication stream at {position}: {detail}"
            ),
            StreamError::KeyChanged { table, column } => write!(
                f,
                "{table}: key column {column} was dropped or changed while slip-stream was running; this is not supported yet"
            ),
            StreamError::PublicationMissing { slot, publication } => write!(
                f,
                "publication {publication} does not exist for a change in slot {slot}: the publication was dropped, or the slot was created before it. Postgres cannot read the slot past that change. Create the publication if it is missing, then recreate the slot:\n  SELECT pg_drop_replication_slot('{slot}');\n  SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');\n  If the change file already has changes, start a new file too."
            ),
        }
    }
}

impl std::error::Error for StreamError {}

/// The tracked table's columns, as its last Relation message gave them.
struct Shape {
    columns: Vec<ColumnSpec>,
    /// Column indices in key order.
    key: Vec<usize>,
    /// Rows not yet sent as `Changes`.
    builder: ChangeBatchBuilder,
}

/// The transaction being read.
struct Txn {
    commit: Position,
    committed_at: SystemTime,
    /// Whether its `Begin` went out, which happens before its first change
    /// to the tracked table.
    begun: bool,
}

/// Turns replication events into source events for one table. Changes are
/// tracked by the table's relation id: other tables are ignored, and a
/// transaction without changes to the table becomes `Progress`.
pub struct ChangeMapper {
    table: TableInfo,
    /// `None` until the table's first Relation message.
    shape: Option<Shape>,
    txn: Option<Txn>,
}

impl ChangeMapper {
    pub fn new(table: TableInfo) -> Self {
        ChangeMapper {
            table,
            shape: None,
            txn: None,
        }
    }

    /// Maps one replication event, adding what it gives to `out`.
    pub fn on_event(
        &mut self,
        event: ReplicationEvent,
        out: &mut VecDeque<SourceEvent>,
    ) -> Result<(), StreamError> {
        match event {
            ReplicationEvent::Begin {
                final_lsn,
                commit_time_micros,
                ..
            } => {
                if let Some(txn) = &self.txn {
                    return Err(decode(
                        txn.commit,
                        "a transaction began before the one before it committed",
                    ));
                }
                self.txn = Some(Txn {
                    commit: Position(final_lsn.0),
                    committed_at: pg_time(commit_time_micros),
                    begun: false,
                });
            }
            ReplicationEvent::XLogData {
                wal_start, data, ..
            } => {
                let at = self
                    .txn
                    .as_ref()
                    .map_or(Position(wal_start.0), |txn| txn.commit);
                let message = pgoutput::decode(&data).map_err(|detail| decode(at, detail))?;
                self.on_message(message, at, out)?;
            }
            ReplicationEvent::Commit {
                end_lsn,
                commit_time_micros,
                ..
            } => {
                self.flush(out);
                let end = Position(end_lsn.0);
                out.push_back(match self.txn.take() {
                    Some(Txn { begun: true, .. }) => SourceEvent::Commit {
                        end,
                        committed_at: pg_time(commit_time_micros),
                    },
                    _ => SourceEvent::Progress { position: end },
                });
            }
            ReplicationEvent::KeepAlive { wal_end, .. } => {
                if self.txn.is_none() && wal_end.0 > 0 {
                    out.push_back(SourceEvent::Progress {
                        position: Position(wal_end.0),
                    });
                }
            }
            ReplicationEvent::Message { .. } | ReplicationEvent::StoppedAt { .. } => {}
        }
        Ok(())
    }

    /// A pgoutput message. `at` is where errors place it: the transaction's
    /// commit, or the message's own position outside a transaction.
    fn on_message(
        &mut self,
        message: Message,
        at: Position,
        out: &mut VecDeque<SourceEvent>,
    ) -> Result<(), StreamError> {
        let oid = self.table.oid;
        match message {
            Message::Relation(relation) if relation.id == oid => self.on_relation(relation, out),
            Message::Insert { rel, new } if rel == oid => {
                let shape = self.shape(at)?;
                let row = row(&self.table.table, shape, &new, false, at)?;
                self.push([(Op::Upsert, row)], at, out)
            }
            Message::Update { rel, old, mut new } if rel == oid => {
                let shape = self.shape(at)?;
                let table = &self.table.table;
                check_len(table, shape, &new, at)?;
                let old = match old {
                    Some(OldTuple::Full(old)) => {
                        check_len(table, shape, &old, at)?;
                        // a value left out of the new row is taken from the old row
                        for (value, old) in new.iter_mut().zip(&old) {
                            if *value == Datum::Unchanged {
                                *value = old.clone();
                            }
                        }
                        Some(old)
                    }
                    Some(OldTuple::Key(old)) => {
                        check_len(table, shape, &old, at)?;
                        Some(old)
                    }
                    None => None,
                };
                let mut rows = Vec::with_capacity(2);
                if let Some(old) = &old
                    && shape.key.iter().any(|&k| old[k] != new[k])
                {
                    rows.push((Op::Delete, row(table, shape, old, true, at)?));
                }
                rows.push((Op::Upsert, row(table, shape, &new, false, at)?));
                self.push(rows, at, out)
            }
            Message::Delete {
                rel,
                old: OldTuple::Key(old) | OldTuple::Full(old),
            } if rel == oid => {
                let shape = self.shape(at)?;
                let row = row(&self.table.table, shape, &old, true, at)?;
                self.push([(Op::Delete, row)], at, out)
            }
            Message::Truncate { rels } if rels.contains(&oid) => {
                begin(&mut self.txn, at, out)?;
                self.flush(out);
                out.push_back(SourceEvent::Truncate {
                    table: self.table.table.clone(),
                });
                Ok(())
            }
            // other tables, and types and origins
            _ => Ok(()),
        }
    }

    /// The table's columns changed, or Postgres repeats them: later rows
    /// follow them. Its key columns must stay as the catalog had them.
    fn on_relation(
        &mut self,
        relation: Relation,
        out: &mut VecDeque<SourceEvent>,
    ) -> Result<(), StreamError> {
        let mut key = Vec::with_capacity(self.table.key.len());
        for name in &self.table.key {
            let type_oid = self
                .table
                .columns
                .iter()
                .find(|column| column.name == *name)
                .map(|column| column.type_oid);
            let index = relation
                .columns
                .iter()
                .position(|column| column.name == *name && Some(column.type_oid) == type_oid);
            let Some(index) = index else {
                return Err(StreamError::KeyChanged {
                    table: self.table.table.clone(),
                    column: name.clone(),
                });
            };
            key.push(index);
        }
        self.flush(out);
        let columns: Vec<ColumnSpec> = relation
            .columns
            .into_iter()
            .map(|column| ColumnSpec {
                kind: kind(column.type_oid),
                name: column.name,
            })
            .collect();
        let builder = ChangeBatchBuilder::new(&columns, &key);
        self.shape = Some(Shape {
            columns,
            key,
            builder,
        });
        Ok(())
    }

    /// The table's columns. Postgres sends a table's Relation message before
    /// its first change, so a change without one cannot be read.
    fn shape(&self, at: Position) -> Result<&Shape, StreamError> {
        self.shape
            .as_ref()
            .ok_or_else(|| no_relation(&self.table.table, at))
    }

    /// Adds rows after the transaction's `Begin`. A full batch goes out as
    /// `Changes`.
    fn push<'a>(
        &mut self,
        rows: impl IntoIterator<Item = (Op, Vec<ValueRef<'a>>)>,
        at: Position,
        out: &mut VecDeque<SourceEvent>,
    ) -> Result<(), StreamError> {
        begin(&mut self.txn, at, out)?;
        let shape = self
            .shape
            .as_mut()
            .ok_or_else(|| no_relation(&self.table.table, at))?;
        for (op, values) in rows {
            shape.builder.push(op, &values);
            if shape.builder.len() >= BATCH_ROWS {
                out.push_back(SourceEvent::Changes(
                    shape.builder.finish(&self.table.table),
                ));
            }
        }
        Ok(())
    }

    /// Sends the rows not yet sent.
    fn flush(&mut self, out: &mut VecDeque<SourceEvent>) {
        if let Some(shape) = &mut self.shape
            && !shape.builder.is_empty()
        {
            out.push_back(SourceEvent::Changes(
                shape.builder.finish(&self.table.table),
            ));
        }
    }
}

/// Sends the transaction's `Begin`, once, before its first event.
fn begin(
    txn: &mut Option<Txn>,
    at: Position,
    out: &mut VecDeque<SourceEvent>,
) -> Result<(), StreamError> {
    let txn = txn
        .as_mut()
        .ok_or_else(|| decode(at, "a change arrived outside a transaction"))?;
    if !txn.begun {
        txn.begun = true;
        out.push_back(SourceEvent::Begin {
            commit: txn.commit,
            committed_at: txn.committed_at,
        });
    }
    Ok(())
}

fn decode(position: Position, detail: impl Into<String>) -> StreamError {
    StreamError::Decode {
        position,
        detail: detail.into(),
    }
}

fn no_relation(table: &TableName, at: Position) -> StreamError {
    decode(
        at,
        format!("a change to {table} came before its Relation message"),
    )
}

/// Every row has one value per column of the last Relation message.
fn check_len(
    table: &TableName,
    shape: &Shape,
    datums: &[Datum],
    at: Position,
) -> Result<(), StreamError> {
    if datums.len() == shape.columns.len() {
        return Ok(());
    }
    Err(decode(
        at,
        format!(
            "a change to {table} has {} values, but its Relation message names {} columns",
            datums.len(),
            shape.columns.len()
        ),
    ))
}

/// One value per column, each of its column's kind. With `key_only`, values
/// outside the key are `Null`.
fn row<'a>(
    table: &TableName,
    shape: &Shape,
    datums: &'a [Datum],
    key_only: bool,
    at: Position,
) -> Result<Vec<ValueRef<'a>>, StreamError> {
    check_len(table, shape, datums, at)?;
    shape
        .columns
        .iter()
        .zip(datums)
        .enumerate()
        .map(|(index, (column, datum))| {
            if key_only && !shape.key.contains(&index) {
                return Ok(ValueRef::Null);
            }
            value(datum, column.kind).map_err(|bad| match bad {
                Bad::Missing => StreamError::MissingValue {
                    table: table.clone(),
                    column: column.name.clone(),
                    position: at,
                },
                Bad::Invalid(what) => decode(
                    at,
                    format!(
                        "the value of column {} of {table} is not {what}",
                        column.name
                    ),
                ),
            })
        })
        .collect()
}

/// Why a datum gives no value. Never holds the datum itself.
enum Bad {
    /// Postgres left the value out.
    Missing,
    /// The text is not of its kind; this says what it should be.
    Invalid(&'static str),
}

/// A datum in its column's kind. Integers come as decimal text and booleans
/// as `t` or `f`.
fn value(datum: &Datum, kind: ValueKind) -> Result<ValueRef<'_>, Bad> {
    let bytes = match datum {
        Datum::Null => return Ok(ValueRef::Null),
        Datum::Unchanged => return Err(Bad::Missing),
        Datum::Text(bytes) => bytes,
    };
    let text = std::str::from_utf8(bytes).map_err(|_| Bad::Invalid("UTF-8 text"))?;
    let int = |parsed: Option<i64>, what| parsed.map(ValueRef::Int).ok_or(Bad::Invalid(what));
    match kind {
        ValueKind::Int16 => int(text.parse::<i16>().ok().map(i64::from), "a 16-bit integer"),
        ValueKind::Int32 => int(text.parse::<i32>().ok().map(i64::from), "a 32-bit integer"),
        ValueKind::Int64 => int(text.parse::<i64>().ok(), "a 64-bit integer"),
        ValueKind::Boolean => match text {
            "t" => Ok(ValueRef::Bool(true)),
            "f" => Ok(ValueRef::Bool(false)),
            _ => Err(Bad::Invalid("a boolean (t or f)")),
        },
        ValueKind::Text => Ok(ValueRef::Text(text)),
    }
}

/// The kind of a column's values, by its type oid: `int2`, `int4`, `int8`,
/// and `bool` have their own, and every other type travels as text.
fn kind(type_oid: u32) -> ValueKind {
    match type_oid {
        16 => ValueKind::Boolean,
        20 => ValueKind::Int64,
        21 => ValueKind::Int16,
        23 => ValueKind::Int32,
        _ => ValueKind::Text,
    }
}

/// A Postgres timestamp, in microseconds since 2000-01-01.
fn pg_time(micros: i64) -> SystemTime {
    let unix = micros.saturating_add(PG_EPOCH_MICROS);
    let offset = Duration::from_micros(unix.unsigned_abs());
    if unix >= 0 {
        UNIX_EPOCH + offset
    } else {
        UNIX_EPOCH - offset
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use arrow_schema::DataType;
    use bytes::Bytes;
    use pgwire_replication::Lsn;

    use super::*;
    use crate::change::{Op, ValueRef};
    use crate::source::postgres::checks::CatalogColumn;
    use crate::source::postgres::pgoutput::RelColumn;
    use crate::source::postgres::pgoutput::test_encode::{self as enc, UNCHANGED};

    const OID: u32 = 16385;
    const OTHER: u32 = 16400;
    /// 2026-12-09 14:03:11.204517 UTC, in microseconds since 2000-01-01.
    const COMMIT_TIME: i64 = 850_140_191_204_517;
    /// The same time, in microseconds since 1970-01-01.
    const COMMIT_TIME_UNIX: u64 = 1_796_824_991_204_517;
    /// Table `t`'s columns: `id int8` (the key), `name text`, `n int4`.
    const COLUMNS: &[(&str, u32)] = &[("id", 20), ("name", 25), ("n", 23)];

    fn table() -> TableInfo {
        table_with(COLUMNS, &["id"])
    }

    /// Table `public.t`, as the startup checks would find it.
    fn table_with(columns: &[(&str, u32)], key: &[&str]) -> TableInfo {
        TableInfo {
            table: TableName::parse("public.t").unwrap(),
            oid: OID,
            columns: columns
                .iter()
                .map(|(name, type_oid)| CatalogColumn {
                    name: name.to_string(),
                    type_oid: *type_oid,
                })
                .collect(),
            key: key.iter().map(|name| name.to_string()).collect(),
            full: true,
        }
    }

    fn xlog(data: Bytes) -> ReplicationEvent {
        ReplicationEvent::XLogData {
            wal_start: Lsn(0x18),
            wal_end: Lsn(0),
            server_time_micros: 0,
            data,
        }
    }

    /// A Relation message for `oid` with `columns`.
    fn relation_for(oid: u32, columns: &[(&str, u32)]) -> ReplicationEvent {
        let columns: Vec<RelColumn> = columns
            .iter()
            .map(|(name, type_oid)| RelColumn {
                name: name.to_string(),
                type_oid: *type_oid,
                is_key: *name == "id",
            })
            .collect();
        xlog(enc::relation(oid, "public", "t", b'f', &columns))
    }

    fn relation() -> ReplicationEvent {
        relation_for(OID, COLUMNS)
    }

    fn insert(values: &[Option<&str>]) -> ReplicationEvent {
        xlog(enc::insert(OID, values))
    }

    fn begin(final_lsn: u64) -> ReplicationEvent {
        ReplicationEvent::Begin {
            final_lsn: Lsn(final_lsn),
            xid: 700,
            commit_time_micros: COMMIT_TIME,
        }
    }

    fn commit(lsn: u64, end_lsn: u64) -> ReplicationEvent {
        ReplicationEvent::Commit {
            lsn: Lsn(lsn),
            end_lsn: Lsn(end_lsn),
            commit_time_micros: COMMIT_TIME,
        }
    }

    fn keepalive(wal_end: u64) -> ReplicationEvent {
        ReplicationEvent::KeepAlive {
            wal_end: Lsn(wal_end),
            reply_requested: false,
            server_time_micros: 0,
        }
    }

    /// Feeds `events` to a mapper for `table` and returns what came out.
    fn map(
        table: TableInfo,
        events: Vec<ReplicationEvent>,
    ) -> Result<Vec<SourceEvent>, StreamError> {
        let mut mapper = ChangeMapper::new(table);
        let mut out = VecDeque::new();
        for event in events {
            mapper.on_event(event, &mut out)?;
        }
        Ok(out.into())
    }

    /// Each event as a line: `begin 0/10`, `changes: upsert 1 "a" null;
    /// delete 2 null null`, `truncate public.t`, `commit 0/20`, `progress 0/30`.
    fn show(events: &[SourceEvent]) -> Vec<String> {
        events
            .iter()
            .map(|event| match event {
                SourceEvent::Begin { commit, .. } => format!("begin {commit}"),
                SourceEvent::Changes(batch) => {
                    let rows: Vec<String> = (0..batch.num_rows())
                        .map(|row| {
                            let op = match batch.op(row) {
                                Op::Upsert => "upsert",
                                Op::Delete => "delete",
                            };
                            let values: Vec<String> = (0..batch.columns().len())
                                .map(|column| match batch.value(column, row) {
                                    ValueRef::Null => "null".to_string(),
                                    ValueRef::Int(v) => v.to_string(),
                                    ValueRef::Bool(v) => v.to_string(),
                                    ValueRef::Text(v) => format!("{v:?}"),
                                })
                                .collect();
                            format!("{op} {}", values.join(" "))
                        })
                        .collect();
                    format!("changes: {}", rows.join("; "))
                }
                SourceEvent::Truncate { table } => format!("truncate {table}"),
                SourceEvent::Commit { end, .. } => format!("commit {end}"),
                SourceEvent::Progress { position } => format!("progress {position}"),
            })
            .collect()
    }

    fn batch(event: &SourceEvent) -> &crate::change::ChangeBatch {
        match event {
            SourceEvent::Changes(batch) => batch,
            other => panic!(
                "expected changes, got {:?}",
                show(std::slice::from_ref(other))
            ),
        }
    }

    #[test]
    fn an_insert_becomes_begin_changes_commit() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            ["begin 0/10", r#"changes: upsert 1 "a" 5"#, "commit 0/20"]
        );
        let at = UNIX_EPOCH + Duration::from_micros(COMMIT_TIME_UNIX);
        assert!(
            matches!(events[0], SourceEvent::Begin { committed_at, .. } if committed_at == at),
            "{:?}",
            events[0]
        );
        assert!(
            matches!(events[2], SourceEvent::Commit { committed_at, .. } if committed_at == at),
            "{:?}",
            events[2]
        );
        let batch = batch(&events[1]);
        assert_eq!(batch.table.to_string(), "public.t");
        assert_eq!(batch.columns(), ["id", "name", "n"]);
        assert_eq!(batch.key(), [0]);
    }

    #[test]
    fn an_update_that_keeps_the_key_is_one_upsert() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                // default identity: no old row
                xlog(enc::update(OID, None, &[Some("1"), Some("b"), Some("6")])),
                // FULL: the whole old row
                xlog(enc::update(
                    OID,
                    Some((b'O', &[Some("1"), Some("b"), Some("6")])),
                    &[Some("1"), Some("c"), None],
                )),
                // an old key equal to the new one
                xlog(enc::update(
                    OID,
                    Some((b'K', &[Some("1"), None, None])),
                    &[Some("1"), Some("d"), Some("7")],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: upsert 1 "b" 6; upsert 1 "c" null; upsert 1 "d" 7"#,
                "commit 0/20"
            ]
        );
    }

    #[test]
    fn an_update_that_changes_the_key_is_a_delete_then_an_upsert() {
        let key_only: &[Option<&str>] = &[Some("1"), None, None];
        let full_row: &[Option<&str>] = &[Some("1"), Some("a"), Some("5")];
        for (tag, old) in [(b'K', key_only), (b'O', full_row)] {
            let events = map(
                table(),
                vec![
                    begin(0x10),
                    relation(),
                    xlog(enc::update(
                        OID,
                        Some((tag, old)),
                        &[Some("2"), Some("a"), Some("5")],
                    )),
                    commit(0x10, 0x20),
                ],
            )
            .unwrap();
            assert_eq!(
                show(&events),
                [
                    "begin 0/10",
                    r#"changes: delete 1 null null; upsert 2 "a" 5"#,
                    "commit 0/20"
                ],
                "old tuple {}",
                char::from(tag)
            );
        }
    }

    #[test]
    fn unchanged_values_are_taken_from_the_full_old_row() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                xlog(enc::update(
                    OID,
                    Some((b'O', &[Some("1"), Some("big"), Some("5")])),
                    &[Some("1"), Some(UNCHANGED), Some("6")],
                )),
                // with a key change too
                xlog(enc::update(
                    OID,
                    Some((b'O', &[Some("1"), Some("big"), Some("6")])),
                    &[Some("2"), Some(UNCHANGED), Some("6")],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: upsert 1 "big" 6; delete 1 null null; upsert 2 "big" 6"#,
                "commit 0/20"
            ]
        );
    }

    #[test]
    fn an_unchanged_value_without_an_old_row_is_r2() {
        let expected = "public.t: a change at 0/16B3748 left out the value of name, and slip-stream has no copy of it, so this change cannot be recovered. Set REPLICA IDENTITY FULL on public.t, then start over with a new slot and a new change file.";
        // no old row, and an old key only
        for old in [None, Some((b'K', &[Some("1"), None, None][..]))] {
            let error = map(
                table(),
                vec![
                    begin(0x16B3748),
                    relation(),
                    xlog(enc::update(
                        OID,
                        old,
                        &[Some("2"), Some(UNCHANGED), Some("6")],
                    )),
                ],
            )
            .unwrap_err();
            assert!(
                matches!(error, StreamError::MissingValue { .. }),
                "{error:?}"
            );
            assert_eq!(error.to_string(), expected);
        }
    }

    #[test]
    fn a_delete_carries_only_the_key() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                xlog(enc::delete(OID, b'K', &[Some("1"), None, None])),
                xlog(enc::delete(OID, b'O', &[Some("2"), Some("a"), Some("5")])),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                "changes: delete 1 null null; delete 2 null null",
                "commit 0/20"
            ]
        );
    }

    #[test]
    fn a_truncate_of_the_table_is_its_own_event() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                xlog(enc::truncate(&[OTHER, OID])),
                insert(&[Some("2"), Some("b"), Some("6")]),
                commit(0x10, 0x20),
                // a transaction that only truncates
                begin(0x30),
                xlog(enc::truncate(&[OID])),
                commit(0x30, 0x40),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: upsert 1 "a" 5"#,
                "truncate public.t",
                r#"changes: upsert 2 "b" 6"#,
                "commit 0/20",
                "begin 0/30",
                "truncate public.t",
                "commit 0/40"
            ]
        );
    }

    #[test]
    fn other_tables_are_ignored_and_their_transactions_become_progress() {
        // the other table's key column has another type: it is never checked
        let other = || relation_for(OTHER, &[("id", 23), ("x", 25)]);
        let events = map(
            table(),
            vec![
                begin(0x10),
                other(),
                xlog(enc::insert(OTHER, &[Some("9"), Some("x")])),
                xlog(enc::truncate(&[OTHER])),
                commit(0x10, 0x20),
                // an empty transaction
                begin(0x28),
                commit(0x28, 0x30),
                begin(0x40),
                other(),
                xlog(enc::insert(OTHER, &[Some("9"), Some("x")])),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                xlog(enc::update(OTHER, None, &[Some("9"), Some("y")])),
                xlog(enc::delete(OTHER, b'K', &[Some("9"), None])),
                commit(0x40, 0x50),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "progress 0/20",
                "progress 0/30",
                "begin 0/40",
                r#"changes: upsert 1 "a" 5"#,
                "commit 0/50"
            ]
        );
    }

    #[test]
    fn keepalives_between_transactions_are_progress_and_inside_are_ignored() {
        let events = map(
            table(),
            vec![
                keepalive(0x8),
                // a keepalive before the server has sent anything
                keepalive(0),
                begin(0x10),
                keepalive(0x50),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                keepalive(0x60),
                commit(0x10, 0x20),
                keepalive(0x70),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "progress 0/8",
                "begin 0/10",
                r#"changes: upsert 1 "a" 5"#,
                "commit 0/20",
                "progress 0/70"
            ]
        );
    }

    #[test]
    fn logical_messages_and_stops_are_ignored() {
        let message = |transactional| ReplicationEvent::Message {
            transactional,
            lsn: Lsn(0x12),
            prefix: "app".into(),
            content: Bytes::from_static(b"hello"),
        };
        let events = map(
            table(),
            vec![
                message(false),
                begin(0x10),
                message(true),
                commit(0x10, 0x20),
                ReplicationEvent::StoppedAt { reached: Lsn(0x20) },
            ],
        )
        .unwrap();
        assert_eq!(show(&events), ["progress 0/20"]);
    }

    #[test]
    fn batches_split_at_1024_rows() {
        let mut events = vec![begin(0x10), relation()];
        for id in 0..2500 {
            let id = id.to_string();
            events.push(insert(&[Some(id.as_str()), None, None]));
        }
        events.push(commit(0x10, 0x20));
        let events = map(table(), events).unwrap();
        assert_eq!(events.len(), 5);
        assert_eq!(show(&events[..1]), ["begin 0/10"]);
        let sizes: Vec<usize> = events[1..4]
            .iter()
            .map(|event| batch(event).num_rows())
            .collect();
        assert_eq!(sizes, [1024, 1024, 452]);
        assert_eq!(batch(&events[3]).value(0, 0), ValueRef::Int(2048));
        assert_eq!(batch(&events[3]).value(0, 451), ValueRef::Int(2499));
        assert_eq!(show(&events[4..]), ["commit 0/20"]);
    }

    #[test]
    fn a_new_non_key_column_is_followed() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                // a column added
                relation_for(OID, &[("id", 20), ("name", 25), ("n", 23), ("flag", 16)]),
                insert(&[Some("2"), Some("b"), Some("6"), Some("t")]),
                // name dropped and n retyped
                relation_for(OID, &[("id", 20), ("n", 20), ("flag", 16)]),
                insert(&[Some("3"), Some("7"), Some("f")]),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: upsert 1 "a" 5"#,
                r#"changes: upsert 2 "b" 6 true"#,
                "changes: upsert 3 7 false",
                "commit 0/20"
            ]
        );
        assert_eq!(batch(&events[2]).columns(), ["id", "name", "n", "flag"]);
        let last = batch(&events[3]);
        assert_eq!(last.columns(), ["id", "n", "flag"]);
        assert_eq!(last.key(), [0]);
        assert_eq!(last.batch.schema().field(2).data_type(), &DataType::Int64);
    }

    #[test]
    fn a_changed_key_column_is_r4() {
        let expected = "public.t: key column id was dropped or changed while slip-stream was running; this is not supported yet";
        // retyped
        let error = map(
            table(),
            vec![
                begin(0x10),
                relation_for(OID, &[("id", 23), ("name", 25), ("n", 23)]),
            ],
        )
        .unwrap_err();
        assert!(matches!(error, StreamError::KeyChanged { .. }), "{error:?}");
        assert_eq!(error.to_string(), expected);
        // dropped, after rows went by
        let error = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                relation_for(OID, &[("name", 25), ("n", 23)]),
            ],
        )
        .unwrap_err();
        assert_eq!(error.to_string(), expected);
        // the second column of a compound key
        let compound = table_with(&[("a", 23), ("b", 23), ("n", 23)], &["b", "a"]);
        let error = map(
            compound,
            vec![begin(0x10), relation_for(OID, &[("b", 23), ("n", 23)])],
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "public.t: key column a was dropped or changed while slip-stream was running; this is not supported yet"
        );
    }

    #[test]
    fn the_key_follows_the_catalog_key_order() {
        let compound = table_with(&[("a", 23), ("b", 23), ("n", 23)], &["b", "a"]);
        let events = map(
            compound,
            vec![
                begin(0x10),
                relation_for(OID, &[("a", 23), ("b", 23), ("n", 23)]),
                xlog(enc::insert(OID, &[Some("1"), Some("2"), Some("3")])),
                xlog(enc::delete(OID, b'K', &[Some("1"), Some("2"), None])),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        let batch = batch(&events[1]);
        assert_eq!(batch.key(), [1, 0]);
        assert_eq!(
            show(&events[1..2]),
            ["changes: upsert 1 2 3; delete 1 2 null"]
        );
    }

    #[test]
    fn integers_booleans_and_text_get_their_kinds() {
        let columns = &[("id", 20), ("s", 21), ("i", 23), ("b", 16), ("num", 1700)];
        let events = map(
            table_with(columns, &["id"]),
            vec![
                begin(0x10),
                relation_for(OID, columns),
                xlog(enc::insert(
                    OID,
                    &[
                        Some("-9223372036854775808"),
                        Some("-32768"),
                        Some("2147483647"),
                        Some("t"),
                        Some("129.50"),
                    ],
                )),
                xlog(enc::insert(
                    OID,
                    &[
                        Some("9223372036854775807"),
                        Some("32767"),
                        Some("-2147483648"),
                        Some("f"),
                        None,
                    ],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        let batch = batch(&events[1]);
        let schema = batch.batch.schema();
        let types: Vec<&DataType> = schema
            .fields()
            .iter()
            .skip(1)
            .map(|f| f.data_type())
            .collect();
        assert_eq!(
            types,
            [
                &DataType::Int64,
                &DataType::Int16,
                &DataType::Int32,
                &DataType::Boolean,
                &DataType::Utf8
            ]
        );
        assert_eq!(
            show(&events[1..2]),
            [
                r#"changes: upsert -9223372036854775808 -32768 2147483647 true "129.50"; upsert 9223372036854775807 32767 -2147483648 false null"#
            ]
        );
    }

    #[test]
    fn bad_data_is_r3_and_never_quotes_a_value() {
        let decode = |events: Vec<ReplicationEvent>| {
            let error = map(table_with(COLUMNS, &["id"]), events).unwrap_err();
            assert!(matches!(error, StreamError::Decode { .. }), "{error:?}");
            let text = error.to_string();
            assert!(!text.contains("secret"), "{text}");
            text
        };
        let change = |values: &[Option<&str>]| vec![begin(0x10), relation(), insert(values)];
        let prefix = "cannot decode a change from the replication stream at 0/10: ";

        for values in [
            [Some("12secret"), None, None],
            [Some("1"), None, Some("secret")],
            // out of range for int4
            [Some("1"), None, Some("2147483648")],
        ] {
            let text = decode(change(&values));
            assert!(text.starts_with(prefix), "{text}");
        }

        // a boolean that is neither t nor f
        let text = decode(vec![
            begin(0x10),
            relation_for(OID, &[("id", 20), ("flag", 16)]),
            xlog(enc::insert(OID, &[Some("1"), Some("secret")])),
        ]);
        assert!(text.starts_with(prefix), "{text}");

        // text that is not UTF-8
        let mut data = enc::insert(OID, &[Some("1"), Some("secret\u{7f}"), None]).to_vec();
        let at = data.windows(6).position(|w| w == b"secret").unwrap();
        data[at + 6] = 0xff;
        let text = decode(vec![begin(0x10), relation(), xlog(Bytes::from(data))]);
        assert!(text.starts_with(prefix), "{text}");

        // a row with the wrong number of values
        let text = decode(change(&[Some("1"), Some("secret")]));
        assert!(text.starts_with(prefix), "{text}");

        // a payload the decoder refuses
        let text = decode(vec![begin(0x10), xlog(Bytes::from_static(b"Z"))]);
        assert_eq!(text, format!("{prefix}unknown pgoutput message type 'Z'"));

        // a change before the table's Relation message
        let text = decode(vec![begin(0x10), insert(&[Some("1"), None, None])]);
        assert!(text.starts_with(prefix), "{text}");

        // a change outside a transaction, at the message's position
        let text = decode(vec![relation(), insert(&[Some("1"), None, None])]);
        assert!(
            text.starts_with("cannot decode a change from the replication stream at 0/18: "),
            "{text}"
        );

        // a transaction that begins inside another
        let text = decode(vec![begin(0x10), begin(0x30)]);
        assert!(text.starts_with(prefix), "{text}");
    }

    #[test]
    fn stream_errors_say_what_happened_and_what_to_do() {
        let table = TableName::parse("public.orders").unwrap();
        let cases = [
            (
                StreamError::Lost {
                    at: "rep@db:5432/app".into(),
                    reason: "the stream ended".into(),
                },
                "lost the replication stream from rep@db:5432/app: the stream ended",
            ),
            (
                StreamError::MissingValue {
                    table: table.clone(),
                    column: "note".into(),
                    position: Position(0x16B3748),
                },
                "public.orders: a change at 0/16B3748 left out the value of note, and slip-stream has no copy of it, so this change cannot be recovered. Set REPLICA IDENTITY FULL on public.orders, then start over with a new slot and a new change file.",
            ),
            (
                StreamError::Decode {
                    position: Position(0x16B3748),
                    detail: "truncated pgoutput message: missing datum bytes".into(),
                },
                "cannot decode a change from the replication stream at 0/16B3748: truncated pgoutput message: missing datum bytes",
            ),
            (
                StreamError::KeyChanged {
                    table,
                    column: "id".into(),
                },
                "public.orders: key column id was dropped or changed while slip-stream was running; this is not supported yet",
            ),
            (
                StreamError::PublicationMissing {
                    slot: "slot_a".into(),
                    publication: "pub_a".into(),
                },
                "publication pub_a does not exist for a change in slot slot_a: the publication was dropped, or the slot was created before it. Postgres cannot read the slot past that change. Create the publication if it is missing, then recreate the slot:\n  SELECT pg_drop_replication_slot('slot_a');\n  SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');\n  If the change file already has changes, start a new file too.",
            ),
        ];
        for (error, expected) in cases {
            assert_eq!(error.to_string(), expected);
        }
    }
}
