//! A pipeline folder whose source is a throwaway server, ways to run the
//! binary on it, and ways to watch its change file and replication slot.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::Value;
use slip_stream::position::Position;

use super::Fixture;
use super::pg::{PG_PASSWORD, PgServer};

/// How long a process gets to exit after SIGTERM before it is killed.
const TERM_GRACE: Duration = Duration::from_secs(10);

/// How often the file and the slot are looked at while waiting.
const POLL: Duration = Duration::from_millis(20);

/// A `Fixture` whose source is `server` and whose destination is
/// `changes.jsonl` in the fixture's folder. The source lines read
/// `key = value`, so tests can `replace` one.
pub struct StreamFixture {
    fixture: Fixture,
}

impl StreamFixture {
    pub fn new(server: &PgServer, table: &str, publication: &str, slot: &str) -> StreamFixture {
        let tmp = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(tmp.path()).unwrap();
        let mut fixture = Fixture {
            env: HashMap::from([("SLIP_TEST_PG_PASSWORD".to_string(), PG_PASSWORD.into())]),
            config: String::new(),
            dir,
            _tmp: tmp,
        };
        let config = format!(
            r#"state_dir  = "./state"
models_dir = "./models"

[source.app]
kind = "postgres"
host = "127.0.0.1"
port = {port}
database = "slip"
user = "postgres"
password_env = "SLIP_TEST_PG_PASSWORD"
sslmode = "disable"
table = "{table}"
publication = "{publication}"
slot = "{slot}"

[destination.out]
kind = "jsonl"
path = "{changes}"
"#,
            port = server.port,
            changes = fixture.path("changes.jsonl").display(),
        );
        fixture.set_config(&config);
        fixture.write("models/changes.sql", "select * from changes");
        StreamFixture { fixture }
    }

    pub fn config_path(&self) -> PathBuf {
        self.fixture.config_path()
    }

    /// The change file the config names.
    pub fn changes_path(&self) -> PathBuf {
        self.fixture.path("changes.jsonl")
    }

    /// `slip-stream run` on this fixture, with only the fixture's
    /// environment, from its folder.
    pub fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_slip-stream"));
        command
            .env_clear()
            .envs(&self.fixture.env)
            .current_dir(self.fixture.dir())
            .arg("run")
            .arg("--config")
            .arg(self.config_path());
        command
    }

    /// Starts the binary. It is killed if the result is dropped while it
    /// still runs, so a failed assertion never leaves it behind.
    pub fn spawn(&self) -> Running {
        let mut child = self
            .command()
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // read while it runs, so a full pipe never stalls it
        let stdout = Arc::new(Mutex::new(Vec::new()));
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let readers = vec![
            read_all(child.stdout.take().unwrap(), stdout.clone()),
            read_all(child.stderr.take().unwrap(), stderr.clone()),
        ];
        Running {
            child,
            stdout,
            stderr,
            readers,
        }
    }

    /// Runs the binary until it exits or `timeout` passes; then sends SIGTERM,
    /// and SIGKILL if it is still running after a grace period.
    pub fn run_binary(&self, timeout: Duration) -> Output {
        self.spawn().wait(timeout)
    }
}

impl Deref for StreamFixture {
    type Target = Fixture;

    fn deref(&self) -> &Fixture {
        &self.fixture
    }
}

impl DerefMut for StreamFixture {
    fn deref_mut(&mut self) -> &mut Fixture {
        &mut self.fixture
    }
}

/// A running `slip-stream`, with its output collected as it runs. Dropping
/// it kills and reaps the process; during a panic it also prints what the
/// process wrote to stderr.
pub struct Running {
    child: Child,
    stdout: Arc<Mutex<Vec<u8>>>,
    stderr: Arc<Mutex<Vec<u8>>>,
    readers: Vec<JoinHandle<()>>,
}

impl Running {
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// Polls what the process has written to stdout until `pred` holds;
    /// panics, showing it, after `timeout`.
    pub fn wait_stdout(&self, pred: impl Fn(&str) -> bool, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let stdout = String::from_utf8_lossy(&self.stdout.lock().unwrap()).into_owned();
            if pred(&stdout) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "stdout did not get what was expected within {timeout:?}:\n{stdout}"
            );
            thread::sleep(POLL);
        }
    }

    /// Sends SIGTERM and waits for the process to exit.
    pub fn stop(mut self) -> Output {
        if self.child.try_wait().unwrap().is_none() {
            terminate(&self.child);
        }
        self.finish()
    }

    /// Waits up to `timeout` for the process to exit by itself, then stops it
    /// as `stop` does.
    pub fn wait(mut self, timeout: Duration) -> Output {
        if !wait_until_exit(&mut self.child, timeout) {
            terminate(&self.child);
        }
        self.finish()
    }

    /// Waits for the exit, killing the process after a grace period, and
    /// collects its output.
    fn finish(&mut self) -> Output {
        if !wait_until_exit(&mut self.child, TERM_GRACE) {
            self.child.kill().unwrap();
        }
        let status = self.child.wait().unwrap();
        for reader in self.readers.drain(..) {
            reader.join().unwrap();
        }
        Output {
            status,
            stdout: self.stdout.lock().unwrap().clone(),
            stderr: self.stderr.lock().unwrap().clone(),
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if thread::panicking() {
            let stderr = self.stderr.lock().map(|e| e.clone()).unwrap_or_default();
            eprintln!(
                "slip-stream (pid {}) wrote to stderr:\n{}",
                self.child.id(),
                String::from_utf8_lossy(&stderr)
            );
        }
    }
}

/// Sends SIGTERM to `child`.
pub fn terminate(child: &Child) {
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "kill -TERM {} failed", child.id());
}

/// Reads `pipe` to its end into `into`, on another thread.
fn read_all(mut pipe: impl Read + Send + 'static, into: Arc<Mutex<Vec<u8>>>) -> JoinHandle<()> {
    thread::spawn(move || {
        let mut chunk = [0; 4096];
        loop {
            match pipe.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(n) => into.lock().unwrap().extend_from_slice(&chunk[..n]),
            }
        }
    })
}

/// Whether `child` exited within `timeout`.
fn wait_until_exit(child: &mut Child, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            return true;
        }
        thread::sleep(POLL);
    }
    child.try_wait().unwrap().is_some()
}

/// Polls the fixture's change file until `pred` holds for its lines after
/// the header, parsed as JSON, and returns them; only complete lines count,
/// and nothing counts before the header is complete. Panics, showing the last
/// lines, after `timeout`.
pub fn wait_for(
    fixture: &StreamFixture,
    pred: impl Fn(&[Value]) -> bool,
    timeout: Duration,
) -> Vec<Value> {
    let path = fixture.changes_path();
    let deadline = Instant::now() + timeout;
    // Lines are parsed once: `read` is where the unparsed part starts.
    let mut read = 0;
    let mut header = false;
    let mut lines = Vec::new();
    let mut bytes = Vec::new();
    loop {
        if let Ok(mut file) = File::open(&path) {
            if file.metadata().unwrap().len() < read {
                // cut back by a restart's recovery: read it all again
                (read, header) = (0, false);
                lines.clear();
            }
            bytes.clear();
            file.seek(SeekFrom::Start(read)).unwrap();
            file.read_to_end(&mut bytes).unwrap();
            let complete = bytes.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
            for line in bytes[..complete].split_inclusive(|&b| b == b'\n') {
                if header {
                    let value = serde_json::from_slice(line).unwrap_or_else(|error| {
                        panic!(
                            "{} has a line that is not JSON ({error}): {}",
                            path.display(),
                            String::from_utf8_lossy(line)
                        )
                    });
                    lines.push(value);
                }
                header = true;
            }
            read += complete as u64;
        }
        if header && pred(&lines) {
            return lines;
        }
        if Instant::now() >= deadline {
            let last: Vec<String> = lines.iter().rev().take(10).map(Value::to_string).collect();
            panic!(
                "{} did not get the lines expected within {timeout:?}; it has a header: {header}, then {} lines, the last ones (newest first):\n{}",
                path.display(),
                lines.len(),
                last.join("\n")
            );
        }
        thread::sleep(POLL);
    }
}

/// Polls until `slot` is not in use, for up to 10 s: the server notices a
/// closed connection a moment after the client exits. Call it before every
/// restart, or the restart can fail with S16.
pub fn wait_slot_inactive(server: &PgServer, slot: &str) {
    let mut admin = server.admin();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let active: bool = admin
            .query_one(
                "select active from pg_replication_slots where slot_name = $1",
                &[&slot],
            )
            .unwrap()
            .get(0);
        if !active {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "replication slot {slot} is still in use after 10 s"
        );
        thread::sleep(POLL);
    }
}

/// The slot's `confirmed_flush_lsn`.
pub fn confirmed_flush_lsn(server: &PgServer, slot: &str) -> Position {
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

/// Polls until the slot's `confirmed_flush_lsn` is `position`, for up to
/// 5 s, and returns it as it last was: the server applies a confirmation a
/// moment after the client sends it.
pub fn wait_confirmed(server: &PgServer, slot: &str, position: Position) -> Position {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let confirmed = confirmed_flush_lsn(server, slot);
        if confirmed == position || Instant::now() >= deadline {
            return confirmed;
        }
        thread::sleep(POLL);
    }
}

/// A pgoutput replication slot in database `slip`, dropped when this goes
/// out of scope, even when the test fails, so the server does not keep WAL
/// for it.
pub struct Slot {
    admin: postgres::Client,
    pub name: String,
}

impl Slot {
    pub fn logical(server: &PgServer, name: &str) -> Slot {
        let mut admin = server.admin();
        admin
            .execute(
                "select pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&name],
            )
            .unwrap();
        Slot {
            admin,
            name: name.to_string(),
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        // a process that just let go of the slot may hold it a moment longer
        for _ in 0..100 {
            let dropped = self
                .admin
                .execute("select pg_drop_replication_slot($1)", &[&self.name]);
            if dropped.is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
}
