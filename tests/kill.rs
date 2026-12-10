//! The kill test: a writer changes a table at random while slip-stream is
//! killed with SIGKILL at random points and restarted; two of the kills come
//! just after a run has confirmed a position to the slot. The change file
//! must still replay to exactly the table, with every transaction in it
//! once, in commit order. Prints its seed; `SLIP_STREAM_TEST_SEED` repeats a
//! run.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use slip_stream::position::Position;
use support::assert_no_secrets;
use support::pg::PgServer;
use support::stream::{
    Rng, Slot, StreamFixture, complete_lines, replay, wait_for, wait_slot_inactive,
};

/// Transactions the writer runs before its last one.
const TRANSACTIONS: usize = 600;
/// Inserts, updates, and deletes pick ids in `1..=IDS`.
const IDS: i64 = 300;
const KILLS: usize = 8;
/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);
/// Characters for text values: quotes and a backslash for the SQL and JSON
/// escapes, a newline, and characters of two and three bytes.
const CHARS: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 '\"\\\né€";

/// The kills that come as soon as the run has moved the slot, by index:
/// each restart after one finds the slot inside the file, and one that
/// confirmed a position before its marker left the process's buffer finds
/// the slot past the file. The other kills come 50–500 ms after the start.
const AFTER_MOVE: [usize; 2] = [1, 5];
/// The longest a run gets to move the slot.
const MOVE_TIMEOUT: Duration = Duration::from_secs(5);
/// For pacing the writer: about how long a restart takes before it streams,
/// and how long a run then takes to confirm a position to the slot, which
/// it does once per status interval of 1 s.
const RESTART: Duration = Duration::from_millis(100);
const CONFIRMS: Duration = Duration::from_millis(1100);

/// When a run is killed.
enum Kill {
    /// As soon as the slot's confirmed position is past where it was.
    AfterMove,
    /// This long after the start.
    After(Duration),
}

/// About how long `kills` take.
fn expected(kills: &[Kill]) -> Duration {
    kills
        .iter()
        .map(|kill| match kill {
            Kill::AfterMove => RESTART + CONFIRMS,
            Kill::After(delay) => RESTART + *delay,
        })
        .sum()
}

/// The slot's confirmed position.
fn slot_position(admin: &mut postgres::Client) -> Position {
    let text: String = admin
        .query_one(
            "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = 'kill_t'",
            &[],
        )
        .unwrap()
        .get(0);
    text.parse().unwrap()
}

/// Polls until the slot's confirmed position is past `before`; panics,
/// naming the seed, after `MOVE_TIMEOUT`. Polls often: a confirmed marker
/// leaves the process's buffer within milliseconds under load.
fn wait_slot_past(admin: &mut postgres::Client, before: Position, seed: u64) {
    let deadline = Instant::now() + MOVE_TIMEOUT;
    while slot_position(admin) <= before {
        assert!(
            Instant::now() < deadline,
            "seed {seed}: slip-stream did not move the slot past {before} within {MOVE_TIMEOUT:?} of starting"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

/// Rows by key text, each value as `::text` gives it.
type Rows = BTreeMap<String, Vec<Option<String>>>;

#[test]
fn kills_at_random_points_lose_and_repeat_nothing() {
    let started = Instant::now();
    let (mut rng, seed) = Rng::from_env();
    let _show_seed = ShowSeed(seed);
    let server = PgServer::shared();
    server
        .admin()
        .batch_execute(
            "create table kill_t (id bigint primary key, n int, s text, amount numeric, flag bool);
             alter table kill_t replica identity full;
             alter table kill_t alter column s set storage external;
             create publication kill_t for table kill_t;",
        )
        .unwrap();
    let _slot = Slot::logical(server, "kill_t");
    let f = StreamFixture::new(server, "kill_t", "kill_t", "kill_t");

    let mut workload = Workload::generate(&mut rng);
    let kills: Vec<Kill> = (0..KILLS)
        .map(|i| {
            if AFTER_MOVE.contains(&i) {
                Kill::AfterMove
            } else {
                Kill::After(Duration::from_millis(rng.range(50, 500) as u64))
            }
        })
        .collect();
    // When the writer is to be done, in milliseconds after `start`: the end
    // of the kills, as far as the killer can tell. The writer spreads its
    // transactions up to it, so that every kill comes while changes stream
    // in; it is always past the next kill.
    let start = Instant::now();
    let finish_by = Arc::new(AtomicU64::new(0));
    let finish_after = |rest: Duration| {
        let at = start.elapsed() + rest;
        finish_by.store(at.as_millis() as u64, Ordering::Relaxed);
    };
    finish_after(expected(&kills));
    let sql = std::mem::take(&mut workload.sql);
    let mut client = server.admin();
    let (done, finished) = mpsc::channel();
    let writer = {
        let finish_by = finish_by.clone();
        thread::spawn(move || {
            for (i, sql) in sql.iter().enumerate() {
                let end = Duration::from_millis(finish_by.load(Ordering::Relaxed));
                let due = start + end * i as u32 / TRANSACTIONS as u32;
                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                    thread::sleep(wait);
                }
                if let Err(error) = client.batch_execute(sql) {
                    panic!("the writer's transaction {i} failed: {error}");
                }
            }
            let _ = done.send(());
        })
    };

    let mut admin = server.admin();
    let mut in_flight = 0;
    for (i, kill) in kills.iter().enumerate() {
        finish_after(expected(&kills[i..]));
        let before = slot_position(&mut admin);
        let running = f.spawn();
        match kill {
            Kill::AfterMove => {
                wait_slot_past(&mut admin, before, seed);
                if !writer.is_finished() {
                    in_flight += 1;
                }
            }
            Kill::After(delay) => thread::sleep(*delay),
        }
        running.kill();
        wait_slot_inactive(server, "kill_t");
    }

    let running = f.spawn();
    if let Err(RecvTimeoutError::Timeout) = finished.recv_timeout(TIMEOUT) {
        panic!("seed {seed}: the writer did not finish within {TIMEOUT:?}");
    }
    // on a panic, the channel closes and the writer's message is above
    assert!(writer.join().is_ok(), "seed {seed}: the writer failed");
    wait_for(&f, has_last_transaction, TIMEOUT);
    let out = running.stop();
    assert_no_secrets(&out);
    assert_eq!(
        out.status.code(),
        Some(0),
        "seed {seed}: the last run did not stop cleanly; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let path = f.changes_path();
    let table = table_rows(server);
    let ids: BTreeSet<i64> = table.keys().map(|id| id.parse().unwrap()).collect();
    assert_eq!(
        ids, workload.ids,
        "seed {seed}: the workload's own account of the table's ids is wrong"
    );
    let (rows, commits) = replay(&path);
    assert!(
        rows == table,
        "seed {seed}: replaying the file does not give the table: {}",
        differences(&rows, &table)
    );
    for pair in commits.windows(2) {
        assert!(
            pair[0] < pair[1],
            "seed {seed}: commit marker {} follows commit marker {}",
            pair[1],
            pair[0]
        );
    }
    let found = transactions(&path);
    if found != workload.expected {
        let first = found
            .iter()
            .zip(&workload.expected)
            .position(|(found, expected)| found != expected)
            .unwrap_or(found.len().min(workload.expected.len()));
        panic!(
            "seed {seed}: the file has {} transactions that change the table, the writer committed {}; they first differ at transaction {first}: the file has {:?}, the writer committed {:?}",
            found.len(),
            workload.expected.len(),
            found.get(first),
            workload.expected.get(first)
        );
    }
    eprintln!(
        "seed {seed}: {KILLS} kills, {in_flight} of {} after the slot moved with the writer still writing; {} transactions, {} rows, in {:.2?}",
        AFTER_MOVE.len(),
        commits.len(),
        rows.len(),
        started.elapsed()
    );
}

#[test]
fn replay_keeps_only_complete_transactions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("changes.jsonl");
    let lines = [
        r#"{"slip_stream":"changes","version":1}"#,
        r#"{"table":"public.t","op":"upsert","key":{"id":1},"row":{"id":1,"n":-5,"s":"a\"b","amount":"1.50","flag":true}}"#,
        r#"{"table":"public.t","op":"upsert","key":{"id":2},"row":{"id":2,"n":null,"s":null,"amount":null,"flag":false}}"#,
        r#"{"commit":"0/10","committed_at":"2026-12-10T00:00:00.000000Z"}"#,
        r#"{"table":"public.t","op":"delete","key":{"id":2}}"#,
        r#"{"commit":"0/20","committed_at":"2026-12-10T00:00:01.000000Z"}"#,
        r#"{"progress":"0/30"}"#,
        // a transaction cut short: no marker, then a line without its `\n`
        r#"{"table":"public.t","op":"truncate"}"#,
        r#"{"table":"public.t","op":"upsert","key":{"id":3},"row":{"id""#,
    ];
    std::fs::write(&path, lines.join("\n")).unwrap();

    let (rows, commits) = replay(&path);
    let row: Vec<Option<String>> = [
        Some("1"),
        Some("-5"),
        Some("a\"b"),
        Some("1.50"),
        Some("true"),
    ]
    .map(|value| value.map(str::to_string))
    .to_vec();
    // values in table order, not sorted by column name
    assert_eq!(rows, Rows::from([("1".to_string(), row)]));
    let commits: Vec<String> = commits.iter().map(ToString::to_string).collect();
    assert_eq!(commits, ["0/10", "0/20"]);
}

/// The writer's transactions, made up front from the seed, and what each
/// should give the file.
struct Workload {
    /// Each transaction's SQL, sent in one round trip.
    sql: Vec<String>,
    /// The change lines the file should get from each committed transaction
    /// that changes the table, in commit order: `upsert 5`, `delete 5`,
    /// `truncate`.
    expected: Vec<Vec<String>>,
    /// The ids in the table as the workload goes, as Postgres has them.
    ids: BTreeSet<i64>,
    /// The last id handed out above `IDS`.
    fresh: i64,
    chars: Vec<char>,
}

impl Workload {
    /// `TRANSACTIONS` transactions of 1 to 20 statements, then one that
    /// inserts id -1, which the last run waits for.
    fn generate(rng: &mut Rng) -> Workload {
        let mut workload = Workload {
            sql: Vec::new(),
            expected: Vec::new(),
            ids: BTreeSet::new(),
            fresh: IDS,
            chars: CHARS.chars().collect(),
        };
        for _ in 0..TRANSACTIONS {
            workload.transaction(rng);
        }
        workload
            .sql
            .push("insert into kill_t values (-1, 0, 'last', 0.00, true)".to_string());
        workload.ids.insert(-1);
        workload.expected.push(vec!["upsert -1".to_string()]);
        workload
    }

    /// Inserts, updates, and deletes; one time in a hundred a truncate; one
    /// time in twenty rolled back.
    fn transaction(&mut self, rng: &mut Rng) {
        let statements = rng.range(1, 20);
        let truncate_at = rng.one_in(100).then(|| rng.range(1, statements));
        let rolled_back = rng.one_in(20);
        let before = self.ids.clone();
        let mut sql = String::from("begin;\n");
        let mut changes = Vec::new();
        for i in 1..=statements {
            if Some(i) == truncate_at {
                sql.push_str("truncate kill_t;\n");
                self.ids.clear();
                changes.push("truncate".to_string());
            } else {
                self.statement(rng, &mut sql, &mut changes);
            }
        }
        if rolled_back {
            sql.push_str("rollback;");
            self.ids = before;
        } else {
            sql.push_str("commit;");
            if !changes.is_empty() {
                self.expected.push(changes);
            }
        }
        self.sql.push(sql);
    }

    /// An insert half the time, which updates an existing row; an update
    /// three times in ten, one in ten of them changing the key to an unused
    /// id; else a delete. An update or a delete of an id not in the table
    /// changes nothing.
    fn statement(&mut self, rng: &mut Rng, sql: &mut String, changes: &mut Vec<String>) {
        let id = rng.range(1, IDS);
        match rng.below(10) {
            0..5 => {
                let (n, s, amount, flag) = (int(rng), self.text(rng), amount(rng), flag(rng));
                writeln!(
                    sql,
                    "insert into kill_t values ({id}, {n}, {s}, {amount}, {flag}) on conflict (id) do update set n = excluded.n, s = excluded.s, amount = excluded.amount, flag = excluded.flag;"
                )
                .unwrap();
                self.ids.insert(id);
                changes.push(format!("upsert {id}"));
            }
            5..8 => {
                let new_id = rng.one_in(10).then(|| self.unused_id(rng));
                let mut sets: Vec<String> =
                    new_id.iter().map(|new| format!("id = {new}")).collect();
                if rng.one_in(2) {
                    sets.push(format!("n = {}", int(rng)));
                }
                if rng.one_in(2) {
                    sets.push(format!("s = {}", self.text(rng)));
                }
                if rng.one_in(2) {
                    sets.push(format!("amount = {}", amount(rng)));
                }
                if rng.one_in(2) {
                    sets.push(format!("flag = {}", flag(rng)));
                }
                if sets.is_empty() {
                    sets.push(format!("n = {}", int(rng)));
                }
                writeln!(
                    sql,
                    "update kill_t set {} where id = {id};",
                    sets.join(", ")
                )
                .unwrap();
                if self.ids.contains(&id) {
                    match new_id {
                        Some(new_id) => {
                            self.ids.remove(&id);
                            self.ids.insert(new_id);
                            changes.push(format!("delete {id}"));
                            changes.push(format!("upsert {new_id}"));
                        }
                        None => changes.push(format!("upsert {id}")),
                    }
                }
            }
            _ => {
                writeln!(sql, "delete from kill_t where id = {id};").unwrap();
                if self.ids.remove(&id) {
                    changes.push(format!("delete {id}"));
                }
            }
        }
    }

    /// An id not in the table: one in `1..=IDS` while there is one, else a
    /// new one above.
    fn unused_id(&mut self, rng: &mut Rng) -> i64 {
        let unused: Vec<i64> = (1..=IDS).filter(|id| !self.ids.contains(id)).collect();
        if unused.is_empty() {
            self.fresh += 1;
            return self.fresh;
        }
        unused[rng.below(unused.len() as u64) as usize]
    }

    /// A `text` literal: one time in ten 3000 to 6000 characters, which is
    /// stored out of line; else NULL one time in ten; else up to 20
    /// characters.
    fn text(&self, rng: &mut Rng) -> String {
        let len = if rng.one_in(10) {
            rng.range(3000, 6000)
        } else if rng.one_in(10) {
            return "null".to_string();
        } else {
            rng.range(0, 20)
        };
        let mut literal = String::from("'");
        for _ in 0..len {
            match self.chars[rng.below(self.chars.len() as u64) as usize] {
                '\'' => literal.push_str("''"),
                c => literal.push(c),
            }
        }
        literal.push('\'');
        literal
    }
}

/// An `int`, NULL one time in ten.
fn int(rng: &mut Rng) -> String {
    if rng.one_in(10) {
        return "null".to_string();
    }
    rng.range(-1_000_000, 1_000_000).to_string()
}

/// A `numeric` with two decimals, NULL one time in ten.
fn amount(rng: &mut Rng) -> String {
    if rng.one_in(10) {
        return "null".to_string();
    }
    format!("{}.{:02}", rng.range(-100_000, 100_000), rng.below(100))
}

/// A `bool`, NULL one time in ten.
fn flag(rng: &mut Rng) -> String {
    let flag = if rng.one_in(10) {
        "null"
    } else if rng.one_in(2) {
        "true"
    } else {
        "false"
    };
    flag.to_string()
}

/// Whether the last transaction, the insert of id -1, is in the file with
/// its commit marker.
fn has_last_transaction(lines: &[Value]) -> bool {
    lines
        .iter()
        .position(|line| line["op"] == "upsert" && line["key"]["id"] == -1)
        .is_some_and(|i| {
            lines[i + 1..]
                .iter()
                .any(|line| line.get("commit").is_some())
        })
}

/// The table's rows, as `replay` gives the file's.
fn table_rows(server: &PgServer) -> Rows {
    let rows = server
        .admin()
        .query(
            "select id::text, n::text, s, amount::text, flag::text from kill_t",
            &[],
        )
        .unwrap();
    rows.iter()
        .map(|row| {
            let values: Vec<Option<String>> = (0..row.len()).map(|i| row.get(i)).collect();
            (values[0].clone().unwrap(), values)
        })
        .collect()
}

/// The file's complete transactions, each as its change lines: `upsert 5`,
/// `delete 5`, or `truncate`. Panics if a progress marker comes inside a
/// transaction.
fn transactions(path: &Path) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    let mut current = Vec::new();
    for line in complete_lines(path) {
        let line: Value = serde_json::from_str(&line).unwrap();
        if line.get("commit").is_some() {
            out.push(std::mem::take(&mut current));
        } else if line.get("progress").is_some() {
            assert!(
                current.is_empty(),
                "a progress marker inside a transaction: {line}"
            );
        } else {
            current.push(match line["op"].as_str().unwrap() {
                "truncate" => "truncate".to_string(),
                op => format!("{op} {}", line["key"]["id"]),
            });
        }
    }
    out
}

/// The keys whose rows differ, the first ten in full but with values cut to
/// 40 characters.
fn differences(file: &Rows, table: &Rows) -> String {
    let brief = |row: Option<&Vec<Option<String>>>| match row {
        None => "no row".to_string(),
        Some(values) => {
            let values: Vec<String> = values
                .iter()
                .map(|value| match value {
                    None => "null".to_string(),
                    Some(text) => format!("{:?}", text.chars().take(40).collect::<String>()),
                })
                .collect();
            values.join(", ")
        }
    };
    let keys: BTreeSet<&String> = file.keys().chain(table.keys()).collect();
    let differ: Vec<String> = keys
        .into_iter()
        .filter(|key| file.get(*key) != table.get(*key))
        .map(|key| {
            format!(
                "\n  id {key}: the file has {}; the table has {}",
                brief(file.get(key)),
                brief(table.get(key))
            )
        })
        .collect();
    format!(
        "{} rows differ; the first ones:{}",
        differ.len(),
        differ[..differ.len().min(10)].concat()
    )
}

/// Names the seed again after a failure's own message.
struct ShowSeed(u64);

impl Drop for ShowSeed {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!(
                "the kill test failed with seed {0}; repeat it with SLIP_STREAM_TEST_SEED={0}",
                self.0
            );
        }
    }
}
