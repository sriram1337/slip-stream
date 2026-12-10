mod support;

use std::fs;
use std::path::Path;
use std::process::Command;

use support::pg::free_port;
use support::{cases::cases, *};

/// What `run` says after the summary of `Fixture::valid()`, whose
/// destination is postgres.
const NOT_JSONL: &str = "error: [destination.search] is a postgres destination, which slip-stream cannot write to yet: use a jsonl destination\n";

/// The binary, with only the fixture's environment, run from its folder.
fn command(f: &Fixture) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_slip-stream"));
    command.env_clear().envs(&f.env).current_dir(f.dir());
    command
}

#[test]
fn run_prints_the_pipeline_it_loaded() {
    let f = Fixture::valid();
    let out = command(&f)
        .arg("run")
        .arg("--config")
        .arg(f.config_path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8(out.stdout.clone()).unwrap(),
        f.expand(concat!(
            "loaded {dir}/pipeline.toml\n",
            "  source       app     postgres  replicator@db.internal:5432/app    password from $APP_PG_PASSWORD  sslmode prefer\n",
            "  destination  search  postgres  search@pg.example.com:5432/search  from $SEARCH_DATABASE_URL       sslmode require\n",
            "  table        public.orders  publication slip_stream  slot slip_stream_app\n",
            "  state dir    {dir}/state\n",
            "  models       2 in {dir}/models: customers, orders\n",
        ))
    );
    assert_eq!(String::from_utf8(out.stderr.clone()).unwrap(), NOT_JSONL);
    assert_no_secrets(&out);
}

#[test]
fn the_config_path_can_come_from_slip_stream_config() {
    let f = Fixture::valid();
    let out = command(&f)
        .arg("run")
        .env("SLIP_STREAM_CONFIG", f.config_path())
        .output()
        .unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8(out.stdout)
            .unwrap()
            .starts_with(&f.expand("loaded {dir}/pipeline.toml\n"))
    );
    assert_eq!(String::from_utf8(out.stderr).unwrap(), NOT_JSONL);
}

#[test]
fn no_config_path_is_a_config_error() {
    let out = command(&Fixture::valid()).arg("run").output().unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        String::from_utf8(out.stderr).unwrap(),
        "error: no config file given: pass --config <path> or set SLIP_STREAM_CONFIG\n"
    );
}

#[test]
fn a_missing_config_file_is_a_config_error() {
    let f = Fixture::valid();
    f.remove("pipeline.toml");
    let out = command(&f)
        .arg("run")
        .arg("--config")
        .arg(f.config_path())
        .output()
        .unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        String::from_utf8(out.stderr).unwrap(),
        f.expand(
            "error: cannot read {dir}/pipeline.toml: No such file or directory (os error 2)\n"
        )
    );
}

#[test]
fn command_line_mistakes_exit_with_2() {
    let out = command(&Fixture::valid()).arg("launch").output().unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn usage_errors_are_never_colored() {
    let out = command(&Fixture::valid())
        .arg("launch")
        .env("CLICOLOR_FORCE", "1")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.starts_with("error:"), "{stderr:?}");
    assert!(!stderr.contains('\x1b'), "{stderr:?}");
}

#[test]
fn every_config_mistake_exits_with_1_and_names_the_problem() {
    for case in cases() {
        let mut f = Fixture::valid();
        (case.setup)(&mut f);
        let out = command(&f)
            .arg("run")
            .arg("--config")
            .arg(f.config_path())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "case: {}", case.name);
        assert!(out.stdout.is_empty(), "case: {}", case.name);
        assert_eq!(
            String::from_utf8(out.stderr.clone()).unwrap(),
            f.expand(&format!(
                "error: {{dir}}/pipeline.toml has 1 problem\n  {}\n",
                case.expect
            )),
            "case: {}",
            case.name
        );
        assert_no_secrets(&out);
    }
}

#[test]
fn relative_config_path_resolves_against_the_config_folder() {
    let f = Fixture::valid();
    let out = command(&f)
        .current_dir(f.path("models"))
        .args(["run", "--config", "../pipeline.toml"])
        .output()
        .unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(String::from_utf8(out.stderr).unwrap(), NOT_JSONL);
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.starts_with(&f.expand("loaded {dir}/pipeline.toml\n")),
        "{stdout}"
    );
    assert!(
        stdout.contains(&f.expand("  state dir    {dir}/state\n")),
        "{stdout}"
    );
}

/// A copy of the example loads, then is refused by a local port that nothing
/// listens on. The copy keeps the test off the network: the example's own
/// host is made up.
#[test]
fn the_example_pipeline_loads() {
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("example");
    let tmp = tempfile::tempdir().unwrap();
    let dir = fs::canonicalize(tmp.path()).unwrap();
    let port = free_port();
    let config = fs::read_to_string(example.join("pipeline.toml")).unwrap();
    for line in ["host         = \"db.internal\"\n", "port         = 5432\n"] {
        assert!(config.contains(line), "the example no longer has {line:?}");
    }
    let config = config
        .replace("\"db.internal\"", "\"127.0.0.1\"")
        .replace("= 5432\n", &format!("= {port}\n"));
    fs::write(dir.join("pipeline.toml"), config).unwrap();
    fs::create_dir(dir.join("models")).unwrap();
    for entry in fs::read_dir(example.join("models")).unwrap() {
        let path = entry.unwrap().path();
        fs::copy(&path, dir.join("models").join(path.file_name().unwrap())).unwrap();
    }

    let out = Command::new(env!("CARGO_BIN_EXE_slip-stream"))
        .env_clear()
        .env("APP_PG_PASSWORD", SOURCE_PASSWORD)
        .current_dir(&dir)
        .args(["run", "--config", "pipeline.toml"])
        .output()
        .unwrap();
    assert_no_secrets(&out);
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.starts_with(&format!(
            "error: cannot connect to replicator@127.0.0.1:{port}/app: "
        )),
        "{stderr}"
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.starts_with(&format!("loaded {}/pipeline.toml\n", dir.display())),
        "{stdout}"
    );
    assert!(stdout.contains("  models       2 in "), "{stdout}");
    // locked before connecting; nothing written, since the source never answered
    assert_eq!(fs::read(dir.join("changes.jsonl")).unwrap(), b"");
}
