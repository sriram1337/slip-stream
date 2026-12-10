//! Throwaway Postgres servers for tests. Each lives in its own temporary
//! folder and listens on a free port. A shell wrapper stops the server and
//! deletes the folder once the pipe on its stdin closes: when a dedicated
//! server is dropped, or when the test process exits.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use std::{env, fs, thread};

/// The superuser's password, used for TCP logins.
pub const PG_PASSWORD: &str = "pw-pg-5e1d";

const READY_TIMEOUT: Duration = Duration::from_secs(30);

/// Stops Postgres and deletes the folder once stdin closes. It ignores
/// SIGINT, so a Ctrl-C of the test run, which reaches the whole process
/// group, does not end it before it deletes the folder.
const WRAPPER: &str = r#"bin=$0; dir=$1; shift; "$bin/postgres" -D "$dir/data" "$@" >"$dir/log" 2>&1 & pg=$!; trap '' INT; read _; kill -INT $pg; wait $pg; rm -rf "$dir""#;

pub struct PgServer {
    pub port: u16,
    pub dir: PathBuf,
    pub version_num: u32,
    bin: PathBuf,
    /// The wrapper's stdin; dropping it stops the server.
    stdin: Option<ChildStdin>,
    wrapper: Child,
}

impl PgServer {
    /// The server every test in this binary shares, started on first use.
    pub fn shared() -> &'static PgServer {
        static SHARED: OnceLock<PgServer> = OnceLock::new();
        SHARED.get_or_init(|| PgServer::start(&[], &[]))
    }

    /// A dedicated server, stopped when dropped. `initdb_args` go to
    /// `initdb`; `settings` are `-c key=value` server settings.
    pub fn start(initdb_args: &[&str], settings: &[(&str, &str)]) -> PgServer {
        let bin = bindir();
        let dir = tempfile::tempdir().unwrap().keep();
        fs::write(dir.join("pw"), PG_PASSWORD).unwrap();
        let out = Command::new(bin.join("initdb"))
            .arg("-D")
            .arg(dir.join("data"))
            .args(["-U", "postgres", "--auth-local=trust"])
            .arg("--auth-host=scram-sha-256")
            .arg(format!("--pwfile={}", dir.join("pw").display()))
            .args(initdb_args)
            .output()
            .unwrap();
        if !out.status.success() {
            let _ = fs::remove_dir_all(&dir);
            panic!(
                "initdb failed: {}\n{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }

        let port = free_port();
        let mut command = Command::new("sh");
        command
            .args(["-c", WRAPPER])
            .arg(&bin)
            .arg(&dir)
            .args(["-p", &port.to_string()])
            .arg("-k")
            .arg(&dir)
            .args(["-c", "listen_addresses=127.0.0.1"])
            .args(["-c", "wal_level=logical"])
            .args(["-c", "max_replication_slots=64"])
            .args(["-c", "max_wal_senders=64"])
            .args(["-c", "wal_sender_timeout=6s"]);
        for (key, value) in settings {
            command.args(["-c", &format!("{key}={value}")]);
        }
        let mut wrapper = command
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdin = wrapper.stdin.take();
        let mut server = PgServer {
            port,
            dir,
            version_num: 0,
            bin,
            stdin,
            wrapper,
        };

        let mut admin = server.wait_until_ready();
        admin.batch_execute("create database slip").unwrap();
        let version: String = admin
            .query_one("show server_version_num", &[])
            .unwrap()
            .get(0);
        server.version_num = version.parse().unwrap();
        server
    }

    /// Superuser `postgres` over the Unix socket, database `slip`.
    pub fn admin(&self) -> postgres::Client {
        self.admin_db("slip")
    }

    pub fn admin_db(&self, db: &str) -> postgres::Client {
        self.connect(db).unwrap()
    }

    /// The path of one of the Postgres programs.
    pub fn bin(&self, program: &str) -> PathBuf {
        self.bin.join(program)
    }

    /// The cluster's system identifier, as Postgres prints it.
    pub fn system_id(&self) -> String {
        self.admin()
            .query_one(
                "select system_identifier::text from pg_control_system()",
                &[],
            )
            .unwrap()
            .get(0)
    }

    fn connect(&self, db: &str) -> Result<postgres::Client, postgres::Error> {
        postgres::Config::new()
            .host_path(&self.dir)
            .port(self.port)
            .user("postgres")
            .dbname(db)
            .connect(postgres::NoTls)
    }

    /// Retries an admin connection to database `postgres` until the server
    /// accepts it; on a timeout, panics with the server's log.
    fn wait_until_ready(&self) -> postgres::Client {
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            match self.connect("postgres") {
                Ok(client) => return client,
                Err(error) if Instant::now() >= deadline => {
                    let log = fs::read_to_string(self.dir.join("log")).unwrap_or_default();
                    panic!(
                        "Postgres in {} did not accept connections within {READY_TIMEOUT:?}: {error}\nits log:\n{log}",
                        self.dir.display()
                    );
                }
                Err(_) => thread::sleep(Duration::from_millis(50)),
            }
        }
    }
}

impl Drop for PgServer {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.wrapper.wait();
    }
}

/// A port that nothing listens on, as far as anyone can tell.
pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The folder holding `postgres` and `initdb`: `SLIP_STREAM_PG_BIN`, else
/// `pg_config --bindir`. Panics, naming `SLIP_STREAM_PG_BIN`, when neither
/// gives a folder with a `postgres` program.
fn bindir() -> PathBuf {
    static BINDIR: OnceLock<PathBuf> = OnceLock::new();
    BINDIR.get_or_init(find_bindir).clone()
}

fn find_bindir() -> PathBuf {
    const HELP: &str = "set SLIP_STREAM_PG_BIN to the folder holding the Postgres server programs (postgres, initdb), such as /opt/homebrew/opt/postgresql@14/bin";
    if let Some(dir) = env::var_os("SLIP_STREAM_PG_BIN") {
        let dir = PathBuf::from(dir);
        if let Some(program) = missing_program(&dir) {
            panic!(
                "SLIP_STREAM_PG_BIN is {}, which has no {program} program: {HELP}",
                dir.display()
            );
        }
        return dir;
    }
    let found = Command::new("pg_config")
        .arg("--bindir")
        .stderr(Stdio::null())
        .output();
    let out = match found {
        Ok(out) if out.status.success() => out,
        _ => panic!("SLIP_STREAM_PG_BIN is not set, and pg_config is not on the PATH: {HELP}"),
    };
    let dir = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
    if let Some(program) = missing_program(&dir) {
        panic!(
            "SLIP_STREAM_PG_BIN is not set, and pg_config --bindir gives {}, which has no {program} program: {HELP}",
            dir.display()
        );
    }
    dir
}

/// The first server program `dir` lacks, if any.
fn missing_program(dir: &Path) -> Option<&'static str> {
    ["postgres", "initdb"]
        .into_iter()
        .find(|program| !dir.join(program).is_file())
}
