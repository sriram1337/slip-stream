//! A pipeline folder whose source is a throwaway server, ways to run the
//! binary on it, ways to watch its change file and replication slot, a replay
//! of the change file, and a seeded random number generator.

use std::collections::{BTreeMap, HashMap};
use std::env;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

    /// Kills the process with SIGKILL, as a crash would, and reaps it.
    /// Panics, showing its stderr, if it had already exited by itself.
    pub fn kill(mut self) {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!(
                "slip-stream (pid {}) exited by itself, {status}, before it was killed",
                self.child.id()
            );
        }
        // dropping it kills and reaps it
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
                        // A correct restart rewrites a tail it cut with the
                        // same lines, so the offset stays at a line's start.
                        panic!(
                            "{} has a line that is not JSON ({error}), or a restart cut lines already read and wrote others in their place: {}",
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

/// The change file's lines after the header, up to and including its last
/// marker: its complete transactions. What follows the last marker is a
/// transaction that a stop or a crash cut short, which the next start
/// removes. A line counts only once its `\n` is written. Markers are told
/// by how slip-stream starts them, which is quicker than parsing each line.
pub fn complete_lines(path: &Path) -> Vec<String> {
    let bytes =
        fs::read(path).unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
    let mut lines = Vec::new();
    let mut end = 0;
    for line in bytes.split_inclusive(|&b| b == b'\n').skip(1) {
        let Some(line) = line.strip_suffix(b"\n") else {
            break;
        };
        let line = String::from_utf8(line.to_vec())
            .unwrap_or_else(|_| panic!("{} has a line that is not UTF-8", path.display()));
        let marker = line.starts_with(r#"{"commit":"#) || line.starts_with(r#"{"progress":"#);
        lines.push(line);
        if marker {
            end = lines.len();
        }
    }
    lines.truncate(end);
    lines
}

/// Replays the change file's complete transactions onto an empty table.
/// Returns the rows by key, and the commit markers' positions in file order.
/// A row's values are in table order, each as `::text` gives it, `None` for
/// NULL; a key is its columns' values joined by `,`.
pub fn replay(path: &Path) -> (BTreeMap<String, Vec<Option<String>>>, Vec<Position>) {
    let mut rows = BTreeMap::new();
    let mut commits = Vec::new();
    for line in complete_lines(path) {
        let value: Value = serde_json::from_str(&line).unwrap_or_else(|error| {
            panic!(
                "{} has a line that is not JSON ({error}): {line}",
                path.display()
            )
        });
        if let Some(commit) = value.get("commit") {
            let position = commit.as_str().and_then(|text| text.parse().ok());
            commits.push(
                position.unwrap_or_else(|| panic!("a commit marker without a position: {line}")),
            );
            continue;
        }
        if value.get("progress").is_some() {
            continue;
        }
        let fields = members(&line);
        let field = |name: &str| {
            fields
                .iter()
                .find(|(field, _)| field == name)
                .map(|(_, text)| *text)
                .unwrap_or_else(|| panic!("a change line without {name}: {line}"))
        };
        match value["op"].as_str() {
            Some("upsert") => {
                rows.insert(key_text(field("key")), values(field("row")));
            }
            Some("delete") => {
                rows.remove(&key_text(field("key")));
            }
            Some("truncate") => rows.clear(),
            _ => panic!(
                "{} has a line that is neither a change nor a marker: {line}",
                path.display()
            ),
        }
    }
    (rows, commits)
}

/// A key object's values as text, joined by `,`.
fn key_text(object: &str) -> String {
    let values: Vec<String> = values(object)
        .into_iter()
        .map(|value| value.unwrap_or_else(|| panic!("a key with a null: {object}")))
        .collect();
    values.join(",")
}

/// An object's values in the order written, each as `::text` gives it:
/// numbers as written, `true` and `false`, strings as they are, and `None`
/// for `null`.
fn values(object: &str) -> Vec<Option<String>> {
    members(object)
        .into_iter()
        .map(|(_, text)| match serde_json::from_str(text).unwrap() {
            Value::Null => None,
            Value::Bool(b) => Some(b.to_string()),
            Value::Number(n) => Some(n.to_string()),
            Value::String(s) => Some(s),
            other => panic!("{other} is not a column's value, in {object}"),
        })
        .collect()
}

/// The members of a JSON object in the order written, each with its value's
/// text. `serde_json`'s maps sort members by name, but a row's columns are
/// in table order. The object must be valid JSON.
fn members(object: &str) -> Vec<(String, &str)> {
    // The length of the JSON value `text` starts with.
    fn value_len(text: &str) -> usize {
        let mut values = serde_json::Deserializer::from_str(text).into_iter::<Value>();
        match values.next() {
            Some(Ok(_)) => values.byte_offset(),
            _ => panic!("not a JSON value: {text}"),
        }
    }
    fn not_object(object: &str) -> ! {
        panic!("not a JSON object: {object}")
    }
    let mut rest = object
        .strip_prefix('{')
        .unwrap_or_else(|| not_object(object))
        .trim_start();
    let mut out = Vec::new();
    while !rest.starts_with('}') {
        let len = value_len(rest);
        let name: String =
            serde_json::from_str(&rest[..len]).unwrap_or_else(|_| not_object(object));
        rest = rest[len..]
            .trim_start()
            .strip_prefix(':')
            .unwrap_or_else(|| not_object(object))
            .trim_start();
        let len = value_len(rest);
        out.push((name, &rest[..len]));
        rest = rest[len..].trim_start();
        rest = rest.strip_prefix(',').unwrap_or(rest).trim_start();
    }
    out
}

/// xorshift64*: a small random number generator whose seed is printed, so a
/// failing run can be repeated with `SLIP_STREAM_TEST_SEED`.
pub struct Rng(u64);

impl Rng {
    /// Seeded from `SLIP_STREAM_TEST_SEED`, else from the time. Prints the
    /// seed, and returns it too, for failure messages.
    pub fn from_env() -> (Rng, u64) {
        let seed = match env::var("SLIP_STREAM_TEST_SEED") {
            Ok(text) => text
                .parse()
                .unwrap_or_else(|_| panic!("SLIP_STREAM_TEST_SEED is not a whole number")),
            Err(_) => SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64,
        };
        eprintln!("seed {seed}: set SLIP_STREAM_TEST_SEED={seed} to repeat this run");
        (Rng::new(seed), seed)
    }

    pub fn new(seed: u64) -> Rng {
        // One splitmix64 step spreads the seed's bits, so nearby seeds give
        // unrelated runs. xorshift never leaves a zero state.
        let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        Rng((z ^ (z >> 31)).max(1))
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// A number in `0..n`.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    /// A number in `low..=high`.
    pub fn range(&mut self, low: i64, high: i64) -> i64 {
        low + self.below((high - low + 1) as u64) as i64
    }

    /// True one time in `n`.
    pub fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}
