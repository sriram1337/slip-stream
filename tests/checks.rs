//! The source's startup checks, each run through the binary against a
//! throwaway Postgres.

mod support;

use std::process::Output;
use std::time::Duration;

use support::pg::{PG_PASSWORD, PgServer, free_port};
use support::stream::StreamFixture;
use support::*;

const TIMEOUT: Duration = Duration::from_secs(30);

/// Asserts exit code 1 and no secrets, and returns stderr.
fn failed(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    stderr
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
