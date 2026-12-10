//! End-to-end runs of the binary, streaming from a throwaway Postgres into a
//! change file. Each test has its own table, publication, and slot (created
//! last) on the shared server, and drops its slot at the end.

mod support;

use std::fs;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::process::Output;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use slip_stream::engine::Timings;
use slip_stream::position::Position;
use slip_stream::run::run_pipeline;
use support::pg::PgServer;
use support::stream::{
    Slot, StreamFixture, confirmed_flush_lsn, wait_confirmed, wait_for, wait_slot_inactive,
};
use support::*;

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

fn sql(server: &PgServer, text: &str) {
    server.admin().batch_execute(text).unwrap();
}

/// Runs `setup`, which creates table `name`, then publication `name` for
/// it, then slot `name`; returns the slot and a fixture for all three.
fn table(server: &PgServer, name: &str, setup: &str) -> (Slot, StreamFixture) {
    sql(server, setup);
    sql(
        server,
        &format!("create publication {name} for table {name}"),
    );
    let slot = Slot::logical(server, name);
    (slot, StreamFixture::new(server, name, name, name))
}

/// Asserts exit code 0, no error, and no secrets; returns stderr.
fn clean_exit(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
    assert!(!stderr.contains("error:"), "{stderr}");
    stderr
}

/// Asserts exit code 1 and no secrets; returns stderr.
fn failed(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    stderr
}

fn is_commit(line: &Value) -> bool {
    line.get("commit").is_some()
}

fn commits(lines: &[Value]) -> usize {
    lines.iter().filter(|line| is_commit(line)).count()
}

/// The position of the last marker among `lines`.
fn last_marker(lines: &[Value]) -> Position {
    lines
        .iter()
        .rev()
        .find_map(|line| line.get("commit").or_else(|| line.get("progress")))
        .expect("a marker")
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

/// Whether `text` is a UTC time with microseconds, like
/// `2026-12-09T14:03:11.204517Z`.
fn is_utc_micros(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 27
        && bytes.iter().enumerate().all(|(i, &b)| match i {
            4 | 7 => b == b'-',
            10 => b == b'T',
            13 | 16 => b == b':',
            19 => b == b'.',
            26 => b == b'Z',
            _ => b.is_ascii_digit(),
        })
}

/// The file's header line.
fn header_line(f: &StreamFixture) -> String {
    let text = fs::read_to_string(f.changes_path()).unwrap();
    text.lines().next().unwrap().to_string()
}

/// The file's lines after the header, as written, with each commit marker
/// replaced by `commit` once its form is checked. Marker positions must
/// strictly increase. Progress markers must sit between transactions, and are
/// left out: how many a run writes depends on timing.
fn lines(f: &StreamFixture) -> Vec<String> {
    let text = fs::read_to_string(f.changes_path()).unwrap();
    assert!(text.ends_with('\n'), "an unfinished last line: {text}");
    let mut out = Vec::new();
    let mut last: Option<Position> = None;
    let mut between = true;
    let mut marker = |value: &Value, key: &str| {
        let position: Position = value[key].as_str().unwrap().parse().unwrap();
        assert!(
            last.is_none_or(|last| position > last),
            "marker {position} is not past the one before it: {text}"
        );
        last = Some(position);
    };
    for line in text.lines().skip(1) {
        let value: Value = serde_json::from_str(line).unwrap();
        if is_commit(&value) {
            marker(&value, "commit");
            let at = value["committed_at"].as_str().unwrap();
            assert!(is_utc_micros(at), "{line}");
            assert_eq!(value.as_object().unwrap().len(), 2, "{line}");
            out.push("commit".to_string());
            between = true;
        } else if value.get("progress").is_some() {
            assert!(between, "a progress marker inside a transaction: {text}");
            marker(&value, "progress");
            assert_eq!(value.as_object().unwrap().len(), 1, "{line}");
        } else {
            out.push(line.to_string());
            between = false;
        }
    }
    out
}

/// A header slip-stream would write for `table` and `slot` on `server`.
fn header(
    server: &PgServer,
    table: &str,
    slot: &str,
    timeline: u32,
    slot_start: Position,
) -> String {
    format!(
        "{{\"slip_stream\":\"changes\",\"version\":1,\"system_id\":\"{}\",\"timeline\":{timeline},\"database\":\"slip\",\"table\":\"{table}\",\"slot\":\"{slot}\",\"slot_start\":\"{slot_start}\"}}\n",
        server.system_id()
    )
}

fn server_version(server: &PgServer) -> String {
    server
        .admin()
        .query_one("show server_version", &[])
        .unwrap()
        .get(0)
}

#[test]
fn each_kind_of_change_reaches_the_file() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_kinds",
        // no column for large values, so the default replica identity will do
        "create table e2e_kinds (id bigint primary key, n int)",
    );
    let slot_start = confirmed_flush_lsn(server, "e2e_kinds");
    for statement in [
        "insert into e2e_kinds values (1, 10)",
        "update e2e_kinds set n = 11 where id = 1",
        "update e2e_kinds set id = 2 where id = 1",
        "delete from e2e_kinds where id = 2",
        "insert into e2e_kinds values (3, null)",
        "truncate e2e_kinds",
    ] {
        sql(server, statement);
    }

    let running = f.spawn();
    let found = wait_for(&f, |lines| commits(lines) == 6, TIMEOUT);
    let out = running.stop();
    let stderr = clean_exit(&out);

    assert_eq!(
        lines(&f),
        [
            r#"{"table":"public.e2e_kinds","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            "commit",
            r#"{"table":"public.e2e_kinds","op":"upsert","key":{"id":1},"row":{"id":1,"n":11}}"#,
            "commit",
            r#"{"table":"public.e2e_kinds","op":"delete","key":{"id":1}}"#,
            r#"{"table":"public.e2e_kinds","op":"upsert","key":{"id":2},"row":{"id":2,"n":11}}"#,
            "commit",
            r#"{"table":"public.e2e_kinds","op":"delete","key":{"id":2}}"#,
            "commit",
            r#"{"table":"public.e2e_kinds","op":"upsert","key":{"id":3},"row":{"id":3,"n":null}}"#,
            "commit",
            r#"{"table":"public.e2e_kinds","op":"truncate"}"#,
            "commit",
        ]
    );
    assert_eq!(
        format!("{}\n", header_line(&f)),
        header(server, "public.e2e_kinds", "e2e_kinds", 1, slot_start)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.starts_with(&format!("loaded {}\n", f.config_path().display())),
        "{stdout}"
    );
    assert_eq!(
        stderr,
        format!(
            "info: connected to postgres@127.0.0.1:{}/slip (Postgres {})\n\
             info: source checks passed for public.e2e_kinds, publication e2e_kinds, slot e2e_kinds\n\
             info: starting at the source's confirmed position {slot_start}\n\
             info: stopped cleanly at {}\n",
            server.port,
            server_version(server),
            last_marker(&found)
        )
    );
}

#[test]
fn typed_and_text_values_are_written_as_specified() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_types",
        "create table e2e_types (id bigint primary key, s smallint, i int, b boolean,
             n numeric, ts timestamptz, j jsonb, by bytea, t text);
         alter table e2e_types replica identity full;",
    );
    let text = "line1\nline2 \"q\" \\ é 😀";
    server
        .admin()
        .execute(
            r#"insert into e2e_types values ($1, -32768, 2147483647, true, 12.50,
                   '2026-01-02 03:04:05.123456+00', '{"a": [1, "x"]}', '\x0102', $2)"#,
            &[&i64::MAX, &text],
        )
        .unwrap();
    sql(
        server,
        "insert into e2e_types values (-9223372036854775808, 0, -1, false, -0.001, null, 'null', '\\x', '')",
    );
    sql(server, "insert into e2e_types (id) values (0)");

    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 3, TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(
        lines(&f),
        [
            r#"{"table":"public.e2e_types","op":"upsert","key":{"id":9223372036854775807},"row":{"id":9223372036854775807,"s":-32768,"i":2147483647,"b":true,"n":"12.50","ts":"2026-01-02 03:04:05.123456+00","j":"{\"a\": [1, \"x\"]}","by":"\\x0102","t":"line1\nline2 \"q\" \\ é 😀"}}"#,
            "commit",
            r#"{"table":"public.e2e_types","op":"upsert","key":{"id":-9223372036854775808},"row":{"id":-9223372036854775808,"s":0,"i":-1,"b":false,"n":"-0.001","ts":null,"j":"null","by":"\\x","t":""}}"#,
            "commit",
            r#"{"table":"public.e2e_types","op":"upsert","key":{"id":0},"row":{"id":0,"s":null,"i":null,"b":null,"n":null,"ts":null,"j":null,"by":null,"t":null}}"#,
            "commit",
        ]
    );
    // the text comes back exactly
    let first: Value = serde_json::from_str(&lines(&f)[0]).unwrap();
    assert_eq!(first["row"]["t"], text);
}

#[test]
fn unchanged_large_values_are_filled_from_the_old_row() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_toast",
        "create table e2e_toast (id bigint primary key, n int, big text);
         alter table e2e_toast replica identity full;
         alter table e2e_toast alter column big set storage external;",
    );
    sql(
        server,
        "insert into e2e_toast values (1, 1, repeat('x', 5000))",
    );
    // leaves the large value out of the new row
    sql(server, "update e2e_toast set n = 2 where id = 1");

    let running = f.spawn();
    let found = wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    clean_exit(&running.stop());

    let big = "x".repeat(5000);
    assert_eq!(
        found[2],
        json!({"table": "public.e2e_toast", "op": "upsert", "key": {"id": 1},
               "row": {"id": 1, "n": 2, "big": big}})
    );
    assert_eq!(lines(&f).len(), 4);
}

#[test]
fn interleaved_transactions_arrive_in_commit_order() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_interleaved",
        "create table e2e_interleaved (id bigint primary key)",
    );
    let mut a = server.admin();
    let mut a = a.transaction().unwrap();
    a.execute("insert into e2e_interleaved values (1)", &[])
        .unwrap();
    sql(server, "insert into e2e_interleaved values (2)");
    a.commit().unwrap();

    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(
        lines(&f),
        [
            r#"{"table":"public.e2e_interleaved","op":"upsert","key":{"id":2},"row":{"id":2}}"#,
            "commit",
            r#"{"table":"public.e2e_interleaved","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            "commit",
        ]
    );
}

#[test]
fn rolled_back_and_other_tables_never_appear() {
    let server = PgServer::shared();
    sql(
        server,
        "create table e2e_rollback (id bigint primary key);
         create table e2e_rollback_other (id bigint primary key);
         create publication e2e_rollback for table e2e_rollback, e2e_rollback_other;",
    );
    let _slot = Slot::logical(server, "e2e_rollback");
    let f = StreamFixture::new(server, "e2e_rollback", "e2e_rollback", "e2e_rollback");
    let mut admin = server.admin();
    let mut rolled_back = admin.transaction().unwrap();
    rolled_back
        .execute("insert into e2e_rollback values (1)", &[])
        .unwrap();
    rolled_back.rollback().unwrap();
    sql(
        server,
        "insert into e2e_rollback_other values (1);
         update e2e_rollback_other set id = 2;
         delete from e2e_rollback_other;
         truncate e2e_rollback_other;",
    );
    // The one change to the table, after all of that: when it is in the
    // file, everything before it has been read.
    sql(server, "insert into e2e_rollback values (3)");

    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(
        lines(&f),
        [
            r#"{"table":"public.e2e_rollback","op":"upsert","key":{"id":3},"row":{"id":3}}"#,
            "commit",
        ]
    );
}

#[test]
fn a_large_transaction_streams_in_batches() {
    const ROWS: i64 = 50_000;
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_large",
        "create table e2e_large (id bigint primary key, note text);
         alter table e2e_large replica identity full;",
    );
    sql(
        server,
        &format!("insert into e2e_large select g, 'row ' || g from generate_series(1, {ROWS}) g"),
    );

    let running = f.spawn();
    let found = wait_for(&f, |lines| lines.last().is_some_and(is_commit), TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(found.len() as i64, ROWS + 1);
    assert_eq!(
        found[0],
        json!({"table": "public.e2e_large", "op": "upsert", "key": {"id": 1},
               "row": {"id": 1, "note": "row 1"}})
    );
    for (i, line) in found[..found.len() - 1].iter().enumerate() {
        let id = i as i64 + 1;
        assert!(
            line["op"] == "upsert" && line["key"]["id"] == id && line["row"]["id"] == id,
            "line {} is {line}",
            i + 1
        );
    }
    assert_eq!(lines(&f).len() as i64, ROWS + 1);
}

#[test]
fn a_stop_and_restart_resume_without_duplicates() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_restart",
        "create table e2e_restart (id bigint primary key)",
    );
    for id in 1..=3 {
        sql(server, &format!("insert into e2e_restart values ({id})"));
    }
    let running = f.spawn();
    let found = wait_for(&f, |lines| commits(lines) == 3, TIMEOUT);
    let stderr = clean_exit(&running.stop());
    let last = last_marker(&found);
    let header = header_line(&f);
    assert!(
        stderr.ends_with(&format!("info: stopped cleanly at {last}\n")),
        "{stderr}"
    );
    assert_eq!(wait_confirmed(server, "e2e_restart", last), last);

    for id in 4..=5 {
        sql(server, &format!("insert into e2e_restart values ({id})"));
    }
    wait_slot_inactive(server, "e2e_restart");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 5, TIMEOUT);
    let stderr = clean_exit(&running.stop());

    assert!(
        stderr.contains(&format!("\ninfo: resuming after {last}\n")),
        "{stderr}"
    );
    let row = |id| {
        format!(
            r#"{{"table":"public.e2e_restart","op":"upsert","key":{{"id":{id}}},"row":{{"id":{id}}}}}"#
        )
    };
    let expected: Vec<String> = (1..=5)
        .flat_map(|id| [row(id), "commit".to_string()])
        .collect();
    assert_eq!(lines(&f), expected);
    assert_eq!(header_line(&f), header);
}

#[test]
fn a_new_file_starts_at_the_slots_position() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_newfile",
        "create table e2e_newfile (id bigint primary key)",
    );
    sql(
        server,
        "insert into e2e_newfile values (1); insert into e2e_newfile values (2);",
    );
    let running = f.spawn();
    let found = wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());
    let last = last_marker(&found);
    assert_eq!(wait_confirmed(server, "e2e_newfile", last), last);

    fs::rename(f.changes_path(), f.path("changes.old.jsonl")).unwrap();
    sql(server, "insert into e2e_newfile values (3)");
    sql(server, "insert into e2e_newfile values (4)");
    wait_slot_inactive(server, "e2e_newfile");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    let stderr = clean_exit(&running.stop());

    assert!(
        stderr.contains(&format!(
            "\ninfo: starting at the source's confirmed position {last}\n"
        )),
        "{stderr}"
    );
    let header: Value = serde_json::from_str(&header_line(&f)).unwrap();
    assert_eq!(header["slot_start"], last.to_string());
    assert_eq!(
        lines(&f),
        [
            r#"{"table":"public.e2e_newfile","op":"upsert","key":{"id":3},"row":{"id":3}}"#,
            "commit",
            r#"{"table":"public.e2e_newfile","op":"upsert","key":{"id":4},"row":{"id":4}}"#,
            "commit",
        ]
    );
}

/// In this process, with a short quiet period.
#[test]
fn a_quiet_tables_slot_moves_forward() {
    let server = PgServer::shared();
    sql(
        server,
        "create table e2e_quiet_unpublished (id bigint generated always as identity)",
    );
    let (_slot, f) = table(
        server,
        "e2e_quiet",
        "create table e2e_quiet (id bigint primary key)",
    );
    sql(server, "insert into e2e_quiet values (1)");
    let pipeline = f.load().unwrap();
    let timings = Timings {
        flush_delay: Duration::from_millis(100),
        quiet: Duration::from_millis(200),
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let run = runtime.spawn(async move {
        let stop = async {
            let _ = stopped.await;
        };
        run_pipeline(&pipeline, timings, stop).await
    });

    let found = wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    let commit = last_marker(&found);
    for _ in 0..3 {
        sql(server, "insert into e2e_quiet_unpublished default values");
    }
    let found = wait_for(
        &f,
        |lines| {
            lines
                .last()
                .is_some_and(|line| line.get("progress").is_some())
        },
        TIMEOUT,
    );
    let progress = last_marker(&found);
    assert!(progress > commit, "progress {progress}, commit {commit}");

    let deadline = Instant::now() + TIMEOUT;
    let confirmed = loop {
        let confirmed = confirmed_flush_lsn(server, "e2e_quiet");
        if confirmed > commit || Instant::now() > deadline {
            break confirmed;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(
        confirmed > commit,
        "the slot stayed at {confirmed}, the commit marker"
    );
    // a position the file recorded
    let text = fs::read_to_string(f.changes_path()).unwrap();
    assert!(
        text.contains(&format!("{{\"progress\":\"{confirmed}\"}}\n")),
        "the slot confirmed {confirmed}, which is not a marker in:\n{text}"
    );

    let _ = stop.send(());
    let result = runtime.block_on(run).unwrap();
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(
        lines(&f),
        [
            r#"{"table":"public.e2e_quiet","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            "commit",
        ]
    );
}

#[test]
fn a_killed_walsender_exits_1_and_a_restart_resumes() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_killed",
        "create table e2e_killed (id bigint primary key)",
    );
    sql(server, "insert into e2e_killed values (1)");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    sql(
        server,
        "select pg_terminate_backend(active_pid) from pg_replication_slots where slot_name = 'e2e_killed' and active",
    );
    let stderr = failed(&running.wait(TIMEOUT));
    assert!(
        stderr.contains(&format!(
            "\nerror: lost the replication stream from postgres@127.0.0.1:{}/slip: ",
            server.port
        )),
        "{stderr}"
    );

    sql(server, "insert into e2e_killed values (2)");
    wait_slot_inactive(server, "e2e_killed");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    clean_exit(&running.stop());
    assert_eq!(
        lines(&f),
        [
            r#"{"table":"public.e2e_killed","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            "commit",
            r#"{"table":"public.e2e_killed","op":"upsert","key":{"id":2},"row":{"id":2}}"#,
            "commit",
        ]
    );
}

#[test]
fn a_table_whose_name_needs_quoting_streams() {
    let server = PgServer::shared();
    sql(
        server,
        r#"create table "Order Lines" (id bigint primary key, n int);
           create publication e2e_quoted for table "Order Lines";"#,
    );
    let _slot = Slot::logical(server, "e2e_quoted");
    let f = StreamFixture::new(server, "public.Order Lines", "e2e_quoted", "e2e_quoted");
    sql(server, r#"insert into "Order Lines" values (1, 10)"#);

    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    let stderr = clean_exit(&running.stop());

    assert!(
        stderr.contains(
            "\ninfo: source checks passed for public.Order Lines, publication e2e_quoted, slot e2e_quoted\n"
        ),
        "{stderr}"
    );
    let header: Value = serde_json::from_str(&header_line(&f)).unwrap();
    assert_eq!(header["table"], "public.Order Lines");
    assert_eq!(
        lines(&f),
        [
            r#"{"table":"public.Order Lines","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            "commit",
        ]
    );
}

#[test]
fn a_new_column_is_followed() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_newcol",
        "create table e2e_newcol (id bigint primary key, n int)",
    );
    sql(server, "insert into e2e_newcol values (1, 10)");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);

    sql(server, "alter table e2e_newcol add column extra text");
    sql(server, "insert into e2e_newcol values (2, 20, 'x')");
    sql(server, "update e2e_newcol set n = 11 where id = 1");
    wait_for(&f, |lines| commits(lines) == 3, TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(
        lines(&f),
        [
            r#"{"table":"public.e2e_newcol","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            "commit",
            r#"{"table":"public.e2e_newcol","op":"upsert","key":{"id":2},"row":{"id":2,"n":20,"extra":"x"}}"#,
            "commit",
            r#"{"table":"public.e2e_newcol","op":"upsert","key":{"id":1},"row":{"id":1,"n":11,"extra":null}}"#,
            "commit",
        ]
    );
}

#[test]
fn a_large_column_added_without_full_is_r2() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_r2",
        "create table e2e_r2 (id bigint primary key, n int)",
    );
    let running = f.spawn();
    // past the startup checks, which would refuse the large column
    wait_for(&f, |_| true, TIMEOUT);

    sql(
        server,
        "alter table e2e_r2 add column big text;
         alter table e2e_r2 alter column big set storage external;",
    );
    sql(
        server,
        "insert into e2e_r2 values (1, 1, repeat('x', 5000))",
    );
    // leaves the large value out, and without FULL there is no old row
    sql(server, "update e2e_r2 set n = 2 where id = 1");
    let stderr = failed(&running.wait(TIMEOUT));

    assert!(
        stderr.contains("\nerror: public.e2e_r2: a change at "),
        "{stderr}"
    );
    assert!(
        stderr.ends_with(
            " left out the value of big, and slip-stream has no copy of it, so this change cannot be recovered. Set REPLICA IDENTITY FULL on public.e2e_r2, then start over with a new slot and a new change file.\n"
        ),
        "{stderr}"
    );
    // nothing of the failed change reached the file
    let text = fs::read_to_string(f.changes_path()).unwrap();
    assert!(!text.contains(r#""n":2"#), "{text}");
}

/// Postgres 14 to 17 read a slot's changes with the catalog as it was when
/// each change was made, so a publication made after the slot "does not
/// exist" for the changes before it; 18 skips it with a warning instead.
/// The startup checks look the publication up on the same session, which
/// caches it, so the slot must also outlive an earlier publication of the
/// same name: decoding that one's drop clears the cached entry.
#[test]
fn a_slot_made_before_its_publication() {
    let server = PgServer::shared();
    sql(
        server,
        "create table e2e_early (id bigint primary key);
         create publication e2e_early for table e2e_early;",
    );
    let _slot = Slot::logical(server, "e2e_early");
    sql(server, "drop publication e2e_early");
    sql(server, "insert into e2e_early values (1)");
    sql(server, "create publication e2e_early for table e2e_early");
    let f = StreamFixture::new(server, "e2e_early", "e2e_early", "e2e_early");

    let running = f.spawn();
    wait_for(&f, |_| true, TIMEOUT);
    sql(server, "insert into e2e_early values (2)");

    if server.version_num < 180000 {
        let stderr = failed(&running.wait(TIMEOUT));
        assert!(
            stderr.ends_with(
                "\nerror: replication slot e2e_early was created before publication e2e_early, so Postgres cannot read it past that point. Recreate the slot:\n  SELECT pg_drop_replication_slot('e2e_early');\n  SELECT pg_create_logical_replication_slot('e2e_early', 'pgoutput');\n  If the change file already has changes, start a new file too.\n"
            ),
            "{stderr}"
        );
    } else {
        let second = |line: &Value| line["op"] == "upsert" && line["key"]["id"] == 2;
        wait_for(
            &f,
            |lines| {
                lines
                    .iter()
                    .position(second)
                    .is_some_and(|i| lines[i..].iter().any(is_commit))
            },
            TIMEOUT,
        );
        clean_exit(&running.stop());
    }
}

/// A source that takes the connection and never answers, so the run is
/// still connecting when the signal comes.
#[test]
fn a_stop_during_startup_exits_0() {
    // The kernel completes the handshake into the backlog; nothing ever
    // reads or answers.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let server = PgServer::shared();
    let mut f = StreamFixture::new(server, "e2e_startup", "e2e_startup", "e2e_startup");
    f.replace(
        &format!("port = {}", server.port),
        &format!("port = {port}"),
    );

    let running = f.spawn();
    // the signals are handled from before the summary
    running.wait_stdout(
        |stdout| stdout.contains("\n  models ") && stdout.ends_with('\n'),
        TIMEOUT,
    );
    let signalled = Instant::now();
    let out = running.stop();
    let took = signalled.elapsed();

    let stderr = clean_exit(&out);
    assert_eq!(stderr, "info: stopped before streaming started\n");
    assert!(took < Duration::from_secs(3), "took {took:?} to stop");
    // locked before connecting, and nothing written
    assert_eq!(fs::read(f.changes_path()).unwrap(), b"");
    drop(silent);
}

#[test]
fn a_foreign_file_is_f1() {
    // Nothing exists on the server: the file is refused before connecting.
    let f = StreamFixture::new(PgServer::shared(), "e2e_f1", "e2e_f1", "e2e_f1");
    fs::write(f.changes_path(), "hello\n").unwrap();
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: {} is not a slip-stream change file; slip-stream will not write to it\n",
            f.changes_path().display()
        )
    );
    assert_eq!(fs::read_to_string(f.changes_path()).unwrap(), "hello\n");
}

#[test]
fn a_file_for_another_table_is_f2() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f2",
        "create table e2e_f2 (id bigint primary key)",
    );
    let written = header(
        server,
        "public.e2e_other",
        "e2e_f2",
        1,
        confirmed_flush_lsn(server, "e2e_f2"),
    );
    fs::write(f.changes_path(), &written).unwrap();
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: {} was written for table public.e2e_other, but the source has table public.e2e_f2\n",
            f.changes_path().display()
        )),
        "{stderr}"
    );
    assert_eq!(fs::read_to_string(f.changes_path()).unwrap(), written);
}

#[test]
fn a_locked_file_is_f3() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f3",
        "create table e2e_f3 (id bigint primary key)",
    );
    let first = f.spawn();
    wait_for(&f, |_| true, TIMEOUT);

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: {} is in use by another slip-stream process\n",
            f.changes_path().display()
        )
    );
    clean_exit(&first.stop());
}

#[test]
fn a_slot_past_the_file_is_f4() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f4",
        "create table e2e_f4 (id bigint primary key)",
    );
    sql(server, "insert into e2e_f4 values (1)");
    let running = f.spawn();
    let found = wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());
    let last = last_marker(&found);

    sql(server, "insert into e2e_f4 values (2)");
    wait_slot_inactive(server, "e2e_f4");
    sql(
        server,
        "select pg_replication_slot_advance('e2e_f4', pg_current_wal_lsn())",
    );
    let confirmed = confirmed_flush_lsn(server, "e2e_f4");
    assert!(confirmed > last, "{confirmed} is not past {last}");
    let written = fs::read(f.changes_path()).unwrap();

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: the source has confirmed position {confirmed}, past the end of {} at {last}; the changes in between are missing from the file\n",
            f.changes_path().display()
        )),
        "{stderr}"
    );
    assert_eq!(fs::read(f.changes_path()).unwrap(), written);
}

#[test]
fn an_unwritable_file_is_f5() {
    // Nothing exists on the server: the file is refused before connecting.
    let mut f = StreamFixture::new(PgServer::shared(), "e2e_f5", "e2e_f5", "e2e_f5");
    let folder = f.path("out");
    fs::create_dir(&folder).unwrap();
    let path = folder.join("changes.jsonl");
    let from = format!("path = \"{}\"", f.changes_path().display());
    f.replace(&from, &format!("path = \"{}\"", path.display()));
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o555)).unwrap();
    let out = f.run_binary(TIMEOUT);
    // so the fixture's folder can be removed
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o755)).unwrap();

    let stderr = failed(&out);
    assert!(
        stderr.starts_with(&format!("error: cannot open {}: ", path.display())),
        "{stderr}"
    );
    assert!(stderr.contains("Permission denied"), "{stderr}");
    assert!(!path.exists());
}

#[test]
fn a_replaced_slot_is_f6() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f6",
        "create table e2e_f6 (id bigint primary key)",
    );
    let confirmed = confirmed_flush_lsn(server, "e2e_f6");
    let above = Position(confirmed.0 + 0x1000);
    let written = header(server, "public.e2e_f6", "e2e_f6", 1, Position(1))
        + &format!("{{\"commit\":\"{above}\",\"committed_at\":\"2026-12-09T14:03:11.204517Z\"}}\n");
    fs::write(f.changes_path(), &written).unwrap();

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: the source's confirmed position {confirmed} is behind {} but is not a position the file recorded, so the slot was probably replaced, for example after a restore; continuing would skip changes. Start a new change file.\n",
            f.changes_path().display()
        )),
        "{stderr}"
    );
    assert_eq!(fs::read_to_string(f.changes_path()).unwrap(), written);
}

#[test]
fn another_timeline_is_f7() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f7",
        "create table e2e_f7 (id bigint primary key)",
    );
    let written = header(
        server,
        "public.e2e_f7",
        "e2e_f7",
        2,
        confirmed_flush_lsn(server, "e2e_f7"),
    );
    fs::write(f.changes_path(), &written).unwrap();

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: the source is on timeline 1, but {} was written on timeline 2: the source failed over or was restored, and the file may hold changes the source no longer has. Start over with a new slot and a new change file.\n",
            f.changes_path().display()
        )),
        "{stderr}"
    );
    assert_eq!(fs::read_to_string(f.changes_path()).unwrap(), written);
}

#[test]
fn a_postgres_destination_is_refused_after_the_summary() {
    // Nothing exists on the server: the destination is refused first.
    let mut f = StreamFixture::new(PgServer::shared(), "e2e_pgdest", "e2e_pgdest", "e2e_pgdest");
    let jsonl = format!(
        "kind = \"jsonl\"\npath = \"{}\"\n",
        f.changes_path().display()
    );
    f.replace(
        &jsonl,
        "kind = \"postgres\"\nurl_env = \"SLIP_TEST_DEST_URL\"\n",
    );
    f.set_env("SLIP_TEST_DEST_URL", DEST_URL);
    let out = f.run_binary(TIMEOUT);
    let stderr = failed(&out);
    assert_eq!(
        stderr,
        "error: [destination.out] is a postgres destination, which slip-stream cannot write to yet: use a jsonl destination\n"
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.starts_with(&format!("loaded {}\n", f.config_path().display())),
        "{stdout}"
    );
    assert!(
        stdout.contains("\n  destination  out  postgres  "),
        "{stdout}"
    );
    assert!(!f.changes_path().exists());
}
