//! A pipeline folder whose source is a throwaway server, and ways to run the
//! binary on it.

use std::collections::HashMap;
use std::fs;
use std::io::Read;
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::Fixture;
use super::pg::{PG_PASSWORD, PgServer};

/// How long a process gets to exit after SIGTERM before it is killed.
const TERM_GRACE: Duration = Duration::from_secs(10);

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

    /// Starts the binary with stdout and stderr piped.
    pub fn spawn(&self) -> Child {
        self.command()
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// Runs the binary until it exits or `timeout` passes; then sends SIGTERM,
    /// and SIGKILL if it is still running after a grace period.
    pub fn run_binary(&self, timeout: Duration) -> Output {
        let mut child = self.spawn();
        // read while it runs, so a full pipe never stalls it
        let stdout = read_all(child.stdout.take().unwrap());
        let stderr = read_all(child.stderr.take().unwrap());
        if !wait_until_exit(&mut child, timeout) {
            terminate(&child);
            if !wait_until_exit(&mut child, TERM_GRACE) {
                child.kill().unwrap();
            }
        }
        Output {
            status: child.wait().unwrap(),
            stdout: stdout.join().unwrap(),
            stderr: stderr.join().unwrap(),
        }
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

/// Sends SIGTERM to `child`.
pub fn terminate(child: &Child) {
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "kill -TERM {} failed", child.id());
}

/// Reads `pipe` to its end on another thread.
fn read_all(mut pipe: impl Read + Send + 'static) -> JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        pipe.read_to_end(&mut bytes).unwrap();
        bytes
    })
}

/// Whether `child` exited within `timeout`.
fn wait_until_exit(child: &mut Child, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            return true;
        }
        thread::sleep(Duration::from_millis(20));
    }
    child.try_wait().unwrap().is_some()
}
