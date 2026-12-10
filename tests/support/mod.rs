#![allow(dead_code)] // each test crate uses a different part of this module

pub mod cases;
pub mod pg;
pub mod stream;

pub use slip_stream::config::*;

use std::collections::HashMap;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;

use tempfile::TempDir;

pub const SOURCE_PASSWORD: &str = "pw-src-7f3a";
pub const DEST_URL: &str =
    "postgres://search:pw-dst-91c2@pg.example.com:5432/search?sslmode=require";
/// Every secret a fixture or case sets; none may appear in any output.
pub const SECRETS: &[&str] = &["pw-src-7f3a", "pw-dst-91c2", "hunter2", pg::PG_PASSWORD];

pub const VALID_CONFIG: &str = r#"state_dir  = "./state"
models_dir = "./models"

[source.app]
kind         = "postgres"
host         = "db.internal"
port         = 5432
database     = "app"
user         = "replicator"
password_env = "APP_PG_PASSWORD"
table        = "public.orders"
publication  = "slip_stream"
slot         = "slip_stream_app"

[destination.search]
kind    = "postgres"
url_env = "SEARCH_DATABASE_URL"
"#;

/// Lines 4 to 14 of `VALID_CONFIG`.
pub const SOURCE_BLOCK: &str = r#"[source.app]
kind         = "postgres"
host         = "db.internal"
port         = 5432
database     = "app"
user         = "replicator"
password_env = "APP_PG_PASSWORD"
table        = "public.orders"
publication  = "slip_stream"
slot         = "slip_stream_app"

"#;

/// Lines 15 to 17 of `VALID_CONFIG`.
pub const DESTINATION_BLOCK: &str = r#"[destination.search]
kind    = "postgres"
url_env = "SEARCH_DATABASE_URL"
"#;

/// A pipeline folder in a tempdir, with the environment it loads with.
pub struct Fixture {
    pub env: HashMap<String, OsString>,
    config: String,
    dir: PathBuf,
    _tmp: TempDir,
}

impl Fixture {
    pub fn valid() -> Fixture {
        let tmp = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(tmp.path()).unwrap();
        let mut f = Fixture {
            env: HashMap::from([
                ("APP_PG_PASSWORD".to_string(), SOURCE_PASSWORD.into()),
                ("SEARCH_DATABASE_URL".to_string(), DEST_URL.into()),
            ]),
            config: String::new(),
            dir,
            _tmp: tmp,
        };
        f.set_config(VALID_CONFIG);
        f.write("models/customers.sql", "select id, name from customers");
        f.write("models/orders.sql", "select id, total from orders");
        f
    }

    /// The tempdir, canonicalized.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn path(&self, rel: &str) -> PathBuf {
        self.dir.join(rel)
    }

    pub fn config_path(&self) -> PathBuf {
        self.path("pipeline.toml")
    }

    pub fn set_config(&mut self, text: &str) {
        self.config = text.to_string();
        fs::write(self.config_path(), text).unwrap();
    }

    /// Replaces `from` in the config; panics if `from` is not there.
    pub fn replace(&mut self, from: &str, to: &str) {
        assert!(self.config.contains(from), "{from:?} is not in the config");
        let text = self.config.replace(from, to);
        self.set_config(&text);
    }

    pub fn write(&self, rel: &str, bytes: impl AsRef<[u8]>) {
        let path = self.path(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }

    pub fn remove(&self, rel: &str) {
        fs::remove_file(self.path(rel)).unwrap();
    }

    pub fn set_env(&mut self, name: &str, value: impl Into<OsString>) {
        self.env.insert(name.to_string(), value.into());
    }

    pub fn remove_env(&mut self, name: &str) {
        self.env.remove(name);
    }

    pub fn load(&self) -> Result<Pipeline, LoadError> {
        load(&self.config_path(), &self.env)
    }

    /// The problems `load` reports; panics if it does not report problems.
    pub fn problems(&self) -> Vec<String> {
        match self.load() {
            Err(LoadError::Problems { problems, .. }) => {
                problems.iter().map(ToString::to_string).collect()
            }
            other => panic!("expected problems, got {other:?}"),
        }
    }

    /// Replaces `{dir}` in `text` with the fixture's folder.
    pub fn expand(&self, text: &str) -> String {
        text.replace("{dir}", &self.dir.display().to_string())
    }
}

/// Asserts that no secret in `SECRETS` appears in `out`'s stdout or stderr.
pub fn assert_no_secrets(out: &Output) {
    let (stdout, stderr) = (
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    for secret in SECRETS {
        assert!(!stdout.contains(secret), "{secret} in stdout: {stdout}");
        assert!(!stderr.contains(secret), "{secret} in stderr: {stderr}");
    }
}
