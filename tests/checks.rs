//! The source's startup checks, each run through the binary against a
//! throwaway Postgres.

mod support;

use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use slip_stream::position::Position;
use slip_stream::source::postgres::PostgresSource;
use support::pg::{PG_PASSWORD, PgServer, free_port};
use support::stream::{StreamFixture, wait_for};
use support::*;

const TIMEOUT: Duration = Duration::from_secs(30);

/// Asserts exit code 1 and no secrets, and returns stderr.
fn failed(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    stderr
}

/// Runs `sql` as the superuser in database `slip`.
fn setup(server: &PgServer, sql: &str) {
    server.admin().batch_execute(sql).unwrap();
}

/// Table `t`, which passes the table checks, and publication `p` for it.
fn table_and_publication(server: &PgServer, t: &str, p: &str) {
    setup(
        server,
        &format!(
            "create table {t} (id bigint primary key, note text);
             alter table {t} replica identity full;
             create publication {p} for table {t};"
        ),
    );
}

/// A replication slot, dropped when this goes out of scope, even when the
/// test fails, so the shared server does not keep WAL for it.
struct Slot {
    admin: ::postgres::Client,
    name: String,
}

impl Slot {
    /// Runs `create`, such as `pg_create_physical_replication_slot('s')`,
    /// over `admin`, which then drops the slot.
    fn new(mut admin: ::postgres::Client, name: &str, create: &str) -> Slot {
        admin.batch_execute(&format!("select {create}")).unwrap();
        Slot {
            admin,
            name: name.to_string(),
        }
    }

    /// A pgoutput slot in database `slip`.
    fn logical(server: &PgServer, name: &str) -> Slot {
        let create = format!("pg_create_logical_replication_slot('{name}', 'pgoutput')");
        Slot::new(server.admin(), name, &create)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        // a process that just let go of the slot may hold it a moment longer
        for _ in 0..50 {
            let dropped = self
                .admin
                .execute("select pg_drop_replication_slot($1)", &[&self.name]);
            if dropped.is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(100));
        }
    }
}

/// A child process, killed and reaped when this goes out of scope.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Loads `f`'s pipeline and runs the source's checks in this process, as
/// `slip-stream run` would; panics if they fail.
fn connect(f: &StreamFixture) -> PostgresSource {
    let pipeline = f.load().unwrap();
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(PostgresSource::connect(config)).unwrap()
}

/// The slot's `confirmed_flush_lsn`.
fn confirmed_flush_lsn(server: &PgServer, slot: &str) -> Position {
    let text: String = server
        .admin()
        .query_one(
            "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0);
    text.parse().unwrap()
}

#[test]
fn refused_connection_is_s1() {
    let server = PgServer::shared();
    let mut f = StreamFixture::new(server, "s1_refused", "s1_refused", "s1_refused");
    let port = free_port();
    f.replace(
        &format!("port = {}", server.port),
        &format!("port = {port}"),
    );
    let stderr = failed(&f.run_binary(TIMEOUT));
    let expected = format!("error: cannot connect to postgres@127.0.0.1:{port}/slip: ");
    assert!(stderr.starts_with(&expected), "{stderr}");
}

#[test]
fn tls_failure_is_s1() {
    let mut f = StreamFixture::new(PgServer::shared(), "s1_tls", "s1_tls", "s1_tls");
    f.replace("sslmode = \"disable\"", "sslmode = \"require\"");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.starts_with("error: cannot connect to"), "{stderr}");
}

#[test]
fn wrong_password_is_s2() {
    let mut f = StreamFixture::new(PgServer::shared(), "s2", "s2", "s2");
    f.set_env("SLIP_TEST_PG_PASSWORD", "hunter2");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("rejected the login: password authentication failed"),
        "{stderr}"
    );
}

#[test]
fn role_without_replication_is_s3() {
    let server = PgServer::shared();
    server
        .admin()
        .batch_execute(&format!(
            "create role norepl login password '{PG_PASSWORD}'"
        ))
        .unwrap();
    let mut f = StreamFixture::new(server, "s3", "s3", "s3");
    f.replace("user = \"postgres\"", "user = \"norepl\"");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("ALTER ROLE norepl WITH REPLICATION;"),
        "{stderr}"
    );
}

#[test]
fn wal_level_replica_is_s5() {
    let server = PgServer::start(&[], &[("wal_level", "replica")]);
    let f = StreamFixture::new(&server, "s5", "s5", "s5");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.contains("has wal_level = replica"), "{stderr}");
}

#[test]
fn missing_table_is_s6_with_a_near_name() {
    let server = PgServer::shared();
    setup(server, "create table orders (id bigint primary key)");
    let f = StreamFixture::new(server, "public.ordrs", "s6", "s6");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains(
            "table public.ordrs does not exist in database slip (did you mean public.orders?)"
        ),
        "{stderr}"
    );
}

#[test]
fn a_view_is_s7() {
    let server = PgServer::shared();
    setup(server, "create view s7_view as select 1 as id");
    let f = StreamFixture::new(server, "s7_view", "s7_view", "s7_view");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("public.s7_view is a view; slip-stream follows ordinary tables only"),
        "{stderr}"
    );
}

#[test]
fn a_partitioned_table_is_s7() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s7_parted (id bigint primary key) partition by range (id);
         create table s7_part partition of s7_parted for values from (0) to (10);",
    );
    let f = StreamFixture::new(server, "s7_parted", "s7_parted", "s7_parted");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("public.s7_parted is a partitioned table;"),
        "{stderr}"
    );
    // and one of its partitions
    let f = StreamFixture::new(server, "s7_part", "s7_part", "s7_part");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("public.s7_part is a partition;"),
        "{stderr}"
    );
}

#[test]
fn a_table_without_a_key_is_s8() {
    let server = PgServer::shared();
    setup(server, "create table s8_nokey (id bigint, n int)");
    let f = StreamFixture::new(server, "s8_nokey", "s8_nokey", "s8_nokey");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.contains("public.s8_nokey has no key"), "{stderr}");
}

#[test]
fn replica_identity_nothing_is_s8() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s8_nothing (id bigint primary key, n int);
         alter table s8_nothing replica identity nothing;",
    );
    let f = StreamFixture::new(server, "s8_nothing", "s8_nothing", "s8_nothing");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("ALTER TABLE public.s8_nothing REPLICA IDENTITY DEFAULT;"),
        "{stderr}"
    );
}

/// Dropping the index a replica identity names leaves the identity on
/// "index", with no index. A primary key alone does not fix that.
#[test]
fn a_dropped_identity_index_is_s8() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s8_gone (id bigint primary key, ref bigint not null);
         create unique index s8_gone_ref on s8_gone (ref);
         alter table s8_gone replica identity using index s8_gone_ref;
         drop index s8_gone_ref;
         create table s8_gone_nopk (ref bigint not null);
         create unique index s8_gone_nopk_ref on s8_gone_nopk (ref);
         alter table s8_gone_nopk replica identity using index s8_gone_nopk_ref;
         drop index s8_gone_nopk_ref;",
    );
    let f = StreamFixture::new(server, "s8_gone", "s8_gone", "s8_gone");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(
            "error: public.s8_gone has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE public.s8_gone REPLICA IDENTITY DEFAULT;\n"
        ),
        "{stderr}"
    );

    let f = StreamFixture::new(server, "s8_gone_nopk", "s8_gone_nopk", "s8_gone_nopk");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(
            "error: public.s8_gone_nopk has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE public.s8_gone_nopk REPLICA IDENTITY DEFAULT;\n  ALTER TABLE public.s8_gone_nopk ADD PRIMARY KEY (<columns>);\n"
        ),
        "{stderr}"
    );
}

#[test]
fn large_values_without_full_is_s9() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s9_large (id bigint primary key, n int, note text)",
    );
    let f = StreamFixture::new(server, "s9_large", "s9_large", "s9_large");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.contains("(note)"), "{stderr}");
    assert!(
        stderr.contains("ALTER TABLE public.s9_large REPLICA IDENTITY FULL;"),
        "{stderr}"
    );
    assert!(!stderr.contains("ADD PRIMARY KEY"), "{stderr}");
}

#[test]
fn large_values_on_an_index_identity_asks_for_a_primary_key() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s9_index (id bigint not null, note text);
         create unique index s9_index_id on s9_index (id);
         alter table s9_index replica identity using index s9_index_id;",
    );
    let f = StreamFixture::new(server, "s9_index", "s9_index", "s9_index");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains(
            "ALTER TABLE public.s9_index ADD PRIMARY KEY USING INDEX s9_index_id;\n  ALTER TABLE public.s9_index REPLICA IDENTITY FULL;"
        ),
        "{stderr}"
    );
}

#[test]
fn a_table_without_large_values_needs_no_full() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s9_small (id bigint primary key, n int);
         create publication s9_small for table s9_small;",
    );
    let _slot = Slot::logical(server, "s9_small");
    let f = StreamFixture::new(server, "s9_small", "s9_small", "s9_small");
    let running = f.spawn();
    // the header is written once the checks have passed
    wait_for(&f, |_| true, TIMEOUT);
    let out = running.stop();
    assert_no_secrets(&out);
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
    assert!(!stderr.contains("error:"), "{stderr}");
}

#[test]
fn missing_publication_is_s10() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s10 (id bigint primary key, note text);
         alter table s10 replica identity full;",
    );
    let f = StreamFixture::new(server, "s10", "s10_pub", "s10_slot");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("publication s10_pub does not exist"),
        "{stderr}"
    );
    assert!(
        stderr.contains("CREATE PUBLICATION s10_pub FOR TABLE public.s10;"),
        "{stderr}"
    );
    assert!(
        stderr.contains("If slot s10_slot already exists, drop and recreate it"),
        "{stderr}"
    );
}

#[test]
fn publication_without_truncate_is_s11() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s11 (id bigint primary key, note text);
         alter table s11 replica identity full;
         create publication s11 for table s11 with (publish = 'insert, update, delete');",
    );
    let f = StreamFixture::new(server, "s11", "s11", "s11");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("publication s11 does not publish truncate\n"),
        "{stderr}"
    );
}

#[test]
fn publication_without_the_table_is_s12() {
    let server = PgServer::shared();
    table_and_publication(server, "s12_other", "s12");
    setup(
        server,
        "create table s12 (id bigint primary key, note text);
         alter table s12 replica identity full;",
    );
    let f = StreamFixture::new(server, "s12", "s12", "s12");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("publication s12 does not include public.s12\n  ALTER PUBLICATION s12 ADD TABLE public.s12;"),
        "{stderr}"
    );
}

/// A publication of all tables includes the tables Postgres can publish,
/// which leaves out unlogged ones. It gets a database of its own: in `slip`
/// it would publish every other test's tables too.
#[test]
fn a_publication_of_all_tables_includes_only_logged_tables() {
    let server = PgServer::shared();
    setup(server, "create database s12_all");
    server
        .admin_db("s12_all")
        .batch_execute(
            "create table logged (id bigint primary key, note text);
             alter table logged replica identity full;
             create unlogged table unlogged (id bigint primary key, note text);
             alter table unlogged replica identity full;
             create publication s12_all for all tables;",
        )
        .unwrap();

    // past S12, to S14: there is no slot
    let mut f = StreamFixture::new(server, "logged", "s12_all", "s12_all");
    f.replace(r#"database = "slip""#, r#"database = "s12_all""#);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s12_all does not exist"),
        "{stderr}"
    );

    let mut f = StreamFixture::new(server, "unlogged", "s12_all", "s12_all");
    f.replace(r#"database = "slip""#, r#"database = "s12_all""#);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("publication s12_all does not include public.unlogged\n"),
        "{stderr}"
    );
}

#[test]
fn filtered_publication_is_s13() {
    let server = PgServer::shared();
    if server.version_num < 150000 {
        return; // row and column filters exist from Postgres 15
    }
    setup(
        server,
        "create table s13 (id bigint primary key, note text);
         alter table s13 replica identity full;
         create publication s13 for table s13 where (id > 0);",
    );
    let f = StreamFixture::new(server, "s13", "s13", "s13");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("publication s13 publishes only some rows of public.s13;"),
        "{stderr}"
    );
}

#[test]
fn missing_slot_is_s14() {
    let server = PgServer::shared();
    table_and_publication(server, "s14", "s14");
    let f = StreamFixture::new(server, "s14", "s14", "s14");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("SELECT pg_create_logical_replication_slot('s14', 'pgoutput');"),
        "{stderr}"
    );
}

#[test]
fn physical_slot_is_s15() {
    let server = PgServer::shared();
    table_and_publication(server, "s15_physical", "s15_physical");
    let create = "pg_create_physical_replication_slot('s15_physical')";
    let _slot = Slot::new(server.admin(), "s15_physical", create);
    let f = StreamFixture::new(server, "s15_physical", "s15_physical", "s15_physical");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s15_physical is a physical slot;"),
        "{stderr}"
    );
}

#[test]
fn test_decoding_slot_is_s15() {
    let server = PgServer::shared();
    table_and_publication(server, "s15_plugin", "s15_plugin");
    let create = "pg_create_logical_replication_slot('s15_plugin', 'test_decoding')";
    let _slot = Slot::new(server.admin(), "s15_plugin", create);
    let f = StreamFixture::new(server, "s15_plugin", "s15_plugin", "s15_plugin");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s15_plugin uses the test_decoding plugin;"),
        "{stderr}"
    );
}

#[test]
fn slot_in_another_database_is_s15() {
    let server = PgServer::shared();
    table_and_publication(server, "s15_db", "s15_db");
    setup(server, "create database other");
    let create = "pg_create_logical_replication_slot('s15_db', 'pgoutput')";
    let _slot = Slot::new(server.admin_db("other"), "s15_db", create);
    let f = StreamFixture::new(server, "s15_db", "s15_db", "s15_db");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s15_db belongs to database other;"),
        "{stderr}"
    );
}

#[test]
fn slot_in_use_is_s16() {
    let server = PgServer::shared();
    table_and_publication(server, "s16", "s16");
    let _slot = Slot::logical(server, "s16");
    let recvlogical = Command::new(server.bin("pg_recvlogical"))
        .arg("--host")
        .arg(&server.dir)
        .args(["--port", &server.port.to_string()])
        .args(["--username", "postgres", "--dbname", "slip"])
        .args(["--slot", "s16", "--start", "--file", "/dev/null"])
        .args(["-o", "proto_version=1", "-o", "publication_names=s16"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _recvlogical = Running(recvlogical);

    let deadline = Instant::now() + TIMEOUT;
    let pid: i32 = loop {
        let row = server
            .admin()
            .query_opt(
                "select active_pid from pg_replication_slots where slot_name = 's16' and active",
                &[],
            )
            .unwrap();
        if let Some(row) = row {
            break row.get(0);
        }
        assert!(
            Instant::now() < deadline,
            "pg_recvlogical never took slot s16"
        );
        thread::sleep(Duration::from_millis(50));
    };

    let f = StreamFixture::new(server, "s16", "s16", "s16");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains(&format!("replication slot s16 is in use by process {pid}")),
        "{stderr}"
    );
}

#[test]
fn invalidated_slot_is_s17() {
    let server = PgServer::start(&["--wal-segsize=1"], &[("max_slot_wal_keep_size", "1MB")]);
    table_and_publication(&server, "s17", "s17");
    let _slot = Slot::logical(&server, "s17");
    let mut admin = server.admin();
    admin
        .batch_execute("create table s17_fill (x text)")
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let status: Option<String> = admin
            .query_one(
                "select wal_status from pg_replication_slots where slot_name = 's17'",
                &[],
            )
            .unwrap()
            .get(0);
        if status.as_deref() == Some("lost") {
            break;
        }
        assert!(Instant::now() < deadline, "slot s17 is still {status:?}");
        // about 8 MB of WAL
        admin
            .batch_execute(
                "insert into s17_fill select repeat('x', 1000) from generate_series(1, 8000)",
            )
            .unwrap();
        admin.batch_execute("select pg_switch_wal()").unwrap();
        admin.batch_execute("checkpoint").unwrap();
    }

    let f = StreamFixture::new(&server, "s17", "s17", "s17");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s17 has been invalidated"),
        "{stderr}"
    );
}

#[test]
fn checks_run_in_order_server_table_publication_slot() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s_order (id bigint primary key, note text);
         alter table s_order replica identity full;",
    );
    let f = StreamFixture::new(server, "s_order", "s_order", "s_order");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("publication s_order does not exist"),
        "{stderr}"
    );
    assert!(!stderr.contains("replication slot s_order"), "{stderr}");
}

/// The checks also give what streaming needs: the table's columns and key,
/// and the identity the change file records.
#[test]
fn passing_checks_give_the_key_and_the_stream_identity() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s_ident (b int not null, a bigint not null, n boolean);
         create unique index s_ident_ba on s_ident (b, a);
         alter table s_ident replica identity using index s_ident_ba;
         create publication s_ident for table s_ident;",
    );
    let _slot = Slot::logical(server, "s_ident");
    let source = connect(&StreamFixture::new(server, "s_ident", "s_ident", "s_ident"));

    let table = source.table();
    let oid: u32 = server
        .admin()
        .query_one("select 's_ident'::regclass::oid", &[])
        .unwrap()
        .get(0);
    assert_eq!(table.oid, oid);
    assert_eq!(table.table.to_string(), "public.s_ident");
    let columns: Vec<(&str, u32)> = table
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.type_oid))
        .collect();
    assert_eq!(columns, [("b", 23), ("a", 20), ("n", 16)]);
    assert_eq!(table.key, ["b", "a"]);
    assert!(!table.full);

    let identity = source.identity();
    let names: Vec<(&str, &str)> = identity
        .names
        .iter()
        .map(|(name, value)| (*name, value.as_str()))
        .collect();
    let system_id = server.system_id();
    assert_eq!(
        names,
        [
            ("system_id", system_id.as_str()),
            ("database", "slip"),
            ("table", "public.s_ident"),
            ("slot", "s_ident"),
        ]
    );
    assert_eq!(identity.timeline, 1);
    assert_eq!(identity.confirmed, confirmed_flush_lsn(server, "s_ident"));
}

/// Under `standard_conforming_strings = off`, `'back\slash'` would mean
/// `backslash`; the checks' literals must find the table either way.
#[test]
fn a_table_name_with_a_backslash_is_found_without_standard_conforming_strings() {
    let server = PgServer::shared();
    // Postgres 19 refuses `standard_conforming_strings = off` ("non-standard
    // string literals are not supported"), so from 19 the name is looked up
    // with the setting on, the only way it can be.
    let scs_off = if server.version_num < 190000 {
        "alter role scs_off set standard_conforming_strings = off;"
    } else {
        ""
    };
    setup(
        server,
        &format!(
            r#"create role scs_off login replication password '{PG_PASSWORD}';
               {scs_off}
               create table "back\slash" (id bigint primary key, n int);"#
        ),
    );
    // a TOML string, so the backslash is escaped
    let mut f = StreamFixture::new(server, r"back\\slash", "s_backslash", "s_backslash");
    f.replace("user = \"postgres\"", "user = \"scs_off\"");
    let stderr = failed(&f.run_binary(TIMEOUT));
    // past the table checks, at the publication
    assert!(
        stderr.contains("publication s_backslash does not exist"),
        "{stderr}"
    );
}

/// Postgres identifies rows by an index's key columns only, never by its
/// INCLUDE columns.
#[test]
fn include_columns_are_not_part_of_the_key() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s_cover_pk (id bigint, note text, primary key (id) include (note));
         alter table s_cover_pk replica identity full;
         create publication s_cover_pk for table s_cover_pk;
         create table s_cover_ri (a int not null, b int);
         create unique index s_cover_ri_a on s_cover_ri (a) include (b);
         alter table s_cover_ri replica identity using index s_cover_ri_a;
         create publication s_cover_ri for table s_cover_ri;",
    );
    for (table, key) in [("s_cover_pk", "id"), ("s_cover_ri", "a")] {
        let _slot = Slot::logical(server, table);
        let source = connect(&StreamFixture::new(server, table, table, table));
        assert_eq!(source.table().key, [key], "{table}");
    }
}
