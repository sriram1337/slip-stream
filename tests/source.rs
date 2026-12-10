//! A Postgres source, streamed in this process from a throwaway server.

mod support;

use std::thread;
use std::time::{Duration, Instant};

use slip_stream::change::{ChangeBatch, Op, ValueRef};
use slip_stream::position::Position;
use slip_stream::source::postgres::PostgresSource;
use slip_stream::source::{Source, SourceEvent};
use support::pg::PgServer;
use support::stream::StreamFixture;
use support::*;

/// How long a test waits for the next event.
const TIMEOUT: Duration = Duration::from_secs(30);

/// Runs `f`, which blocks, from a test's async code. The `postgres` client
/// runs its own runtime, so it is made, used, and dropped inside `f`.
fn blocking<T>(f: impl FnOnce() -> T) -> T {
    tokio::task::block_in_place(f)
}

fn sql(server: &PgServer, text: &str) {
    blocking(|| server.admin().batch_execute(text).unwrap());
}

/// A pgoutput replication slot in database `slip`, dropped when this goes
/// out of scope, even when the test fails.
struct Slot {
    server: &'static PgServer,
    name: String,
}

impl Slot {
    fn logical(server: &'static PgServer, name: &str) -> Slot {
        sql(
            server,
            &format!("select pg_create_logical_replication_slot('{name}', 'pgoutput')"),
        );
        Slot {
            server,
            name: name.to_string(),
        }
    }

    fn confirmed_flush_lsn(&self) -> Position {
        let text: String = blocking(|| {
            self.server
                .admin()
                .query_one(
                    "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1",
                    &[&self.name],
                )
                .unwrap()
                .get(0)
        });
        text.parse().unwrap()
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        blocking(|| {
            let mut admin = self.server.admin();
            // a session that just let go of the slot may hold it a moment longer
            for _ in 0..50 {
                let dropped = admin.execute("select pg_drop_replication_slot($1)", &[&self.name]);
                if dropped.is_ok() {
                    return;
                }
                thread::sleep(Duration::from_millis(100));
            }
        });
    }
}

/// A source for table, publication, and slot `name`, connected and checked.
async fn connect(server: &PgServer, name: &str) -> PostgresSource {
    let pipeline = StreamFixture::new(server, name, name, name).load().unwrap();
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    PostgresSource::connect(config).await.unwrap()
}

/// The next event; fails the test if none comes within `TIMEOUT`.
async fn next(source: &mut PostgresSource) -> SourceEvent {
    match tokio::time::timeout(TIMEOUT, source.next()).await {
        Ok(Ok(Some(event))) => event,
        Ok(Ok(None)) => panic!("the stream ended"),
        Ok(Err(error)) => panic!("the stream failed: {error}"),
        Err(_) => panic!("no event within {TIMEOUT:?}"),
    }
}

/// Each row as `upsert 1 "one" 10 true`.
fn show_rows(batch: &ChangeBatch) -> Vec<String> {
    (0..batch.num_rows())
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
        .collect()
}

/// A transaction as the source gave it: `Begin.commit`, its rows, and
/// `Commit.end`.
struct Transaction {
    commit: Position,
    rows: Vec<String>,
    end: Position,
}

/// Reads the next transaction, skipping progress between transactions.
async fn transaction(source: &mut PostgresSource) -> Transaction {
    let commit = loop {
        match next(source).await {
            SourceEvent::Progress { .. } => continue,
            SourceEvent::Begin { commit, .. } => break commit,
            other => panic!("expected a transaction to begin, got {other:?}"),
        }
    };
    let mut rows = Vec::new();
    loop {
        match next(source).await {
            SourceEvent::Changes(batch) => {
                assert_eq!(batch.table.to_string(), "public.src_rows");
                assert_eq!(batch.columns(), ["id", "note", "n", "flag"]);
                assert_eq!(batch.key(), [0]);
                rows.extend(show_rows(&batch));
            }
            SourceEvent::Commit { end, .. } => return Transaction { commit, rows, end },
            other => panic!("expected changes or a commit, got {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn inserts_updates_and_deletes_arrive_as_whole_transactions() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_rows (id bigint primary key, note text, n int, flag boolean);
         alter table src_rows replica identity full;
         create publication src_rows for table src_rows;",
    );
    let slot = Slot::logical(server, "src_rows");
    let mut source = connect(server, "src_rows").await;
    let confirmed = source.identity().confirmed;
    source.start(None).await.unwrap();

    // Nothing to read yet: `next` is dropped while it waits, and loses nothing.
    for _ in 0..5 {
        if let Ok(event) = tokio::time::timeout(Duration::from_millis(50), source.next()).await {
            let event = event.unwrap().unwrap();
            assert!(matches!(event, SourceEvent::Progress { .. }), "{event:?}");
        }
    }

    sql(server, "insert into src_rows values (1, 'one', 10, true)");
    sql(
        server,
        "update src_rows set note = 'uno', n = 11 where id = 1",
    );
    sql(server, "delete from src_rows where id = 1");

    let mut transactions = Vec::new();
    for _ in 0..3 {
        transactions.push(transaction(&mut source).await);
    }
    let rows: Vec<&[String]> = transactions.iter().map(|t| t.rows.as_slice()).collect();
    assert_eq!(
        rows,
        [
            &[r#"upsert 1 "one" 10 true"#.to_string()][..],
            &[r#"upsert 1 "uno" 11 true"#.to_string()][..],
            &["delete 1 null null null".to_string()][..],
        ]
    );
    let mut last = confirmed;
    for t in &transactions {
        assert!(
            last <= t.commit && t.commit < t.end,
            "positions out of order: {last}, then {} to {}",
            t.commit,
            t.end
        );
        last = t.end;
    }

    // the last confirmation goes out before the source closes; the server
    // may take a moment to apply it, but nothing sends it after the close
    source.confirm(last);
    tokio::time::timeout(TIMEOUT, source.shutdown())
        .await
        .expect("shutdown returned");
    let deadline = Instant::now() + Duration::from_secs(5);
    while slot.confirmed_flush_lsn() != last && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(slot.confirmed_flush_lsn(), last);
}

/// A source that never started closes without waiting for a stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_never_started_shuts_down() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_idle (id bigint primary key, n int);
         create publication src_idle for table src_idle;",
    );
    let _slot = Slot::logical(server, "src_idle");
    let source = connect(server, "src_idle").await;
    tokio::time::timeout(TIMEOUT, source.shutdown())
        .await
        .expect("shutdown returned");
}
