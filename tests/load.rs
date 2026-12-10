mod support;

use std::fs;
use std::os::unix::fs::PermissionsExt;

use support::{cases::cases, *};

#[test]
fn the_valid_fixture_loads() {
    let f = Fixture::valid();
    let p = f.load().unwrap();
    assert_eq!(
        (
            p.config_path.clone(),
            p.state_dir.clone(),
            p.models_dir.clone()
        ),
        (f.config_path(), f.path("state"), f.path("models"))
    );
    assert!(p.state_dir.is_dir());
    assert_eq!(
        p.source,
        Source {
            name: "app".into(),
            kind: SourceKind::Postgres(PostgresSourceConfig {
                conn: PostgresConn {
                    user: "replicator".into(),
                    host: "db.internal".into(),
                    port: 5432,
                    database: "app".into(),
                    password: Some(Secret::new(SOURCE_PASSWORD.into())),
                    tls: Tls::default(),
                    application_name: None,
                    secret_from: SecretFrom::PasswordEnv("APP_PG_PASSWORD".into()),
                },
                table: TableName {
                    schema: "public".into(),
                    name: "orders".into(),
                },
                publication: "slip_stream".into(),
                slot: "slip_stream_app".into(),
            })
        }
    );
    assert_eq!(
        p.destination,
        Destination {
            name: "search".into(),
            kind: DestinationKind::Postgres(PostgresConn {
                user: "search".into(),
                host: "pg.example.com".into(),
                port: 5432,
                database: "search".into(),
                password: Some(Secret::new("pw-dst-91c2".into())),
                tls: Tls {
                    mode: SslMode::Require,
                    root_cert: None,
                },
                application_name: None,
                secret_from: SecretFrom::UrlEnv("SEARCH_DATABASE_URL".into()),
            })
        }
    );
    assert_eq!(
        p.models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(),
        ["customers", "orders"]
    );
}

#[test]
fn debug_output_never_contains_a_secret() {
    let debug = format!("{:?}", Fixture::valid().load().unwrap());
    for secret in SECRETS {
        assert!(!debug.contains(secret), "{secret} in {debug}");
    }
}

#[test]
fn every_config_mistake_has_its_own_message() {
    for case in cases() {
        let mut f = Fixture::valid();
        (case.setup)(&mut f);
        assert_eq!(f.problems(), [f.expand(case.expect)], "case: {}", case.name);
    }
}

#[test]
fn all_problems_are_reported_together_in_line_order() {
    let mut f = Fixture::valid();
    f.replace("password_env = ", "pasword_env = ");
    f.replace("= 5432", "= 0");
    f.write("models/Bad.sql", "select 1");
    assert_eq!(
        f.problems(),
        [
            "line 7: `port` in [source.app] must be a whole number from 1 to 65535".to_string(),
            "line 10: unknown key `pasword_env` in [source.app] (did you mean `password_env`?)"
                .to_string(),
            f.expand("model file {dir}/models/Bad.sql has an invalid name: use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters"),
        ]
    );
}

#[test]
fn a_missing_config_file_cannot_be_read() {
    let f = Fixture::valid();
    f.remove("pipeline.toml");
    assert_eq!(
        f.load().unwrap_err().to_string(),
        f.expand("cannot read {dir}/pipeline.toml: No such file or directory (os error 2)")
    );
}

#[test]
fn a_config_file_that_is_not_utf8() {
    let f = Fixture::valid();
    f.write("pipeline.toml", b"\xff");
    assert_eq!(
        f.load().unwrap_err().to_string(),
        f.expand("{dir}/pipeline.toml is not valid UTF-8")
    );
}

#[test]
fn a_config_path_that_is_a_folder_cannot_be_read() {
    let f = Fixture::valid();
    let err = load(&f.path("models"), &f.env).unwrap_err();
    assert_eq!(
        err.to_string(),
        f.expand("cannot read {dir}/models: Is a directory (os error 21)")
    );
}

#[test]
fn inline_and_dotted_sections_load_like_headers() {
    let mut f = Fixture::valid();
    f.set_config(concat!(
        "state_dir = \"./state\"\nmodels_dir = \"./models\"\n",
        "source = { app = { kind = \"postgres\", host = \"db.internal\", port = 5432, database = \"app\", user = \"replicator\", password_env = \"APP_PG_PASSWORD\", table = \"public.orders\", publication = \"slip_stream\", slot = \"slip_stream_app\" } }\n",
        "destination.search.kind = \"postgres\"\ndestination.search.url_env = \"SEARCH_DATABASE_URL\"\n",
    ));
    let expected = Fixture::valid().load().unwrap();
    let p = f.load().unwrap();
    assert_eq!(
        (p.source, p.destination),
        (expected.source, expected.destination)
    );
}

#[test]
fn a_state_dir_that_cannot_be_written_is_reported() {
    let f = Fixture::valid();
    f.write("state/keep", "");
    fs::set_permissions(f.path("state"), fs::Permissions::from_mode(0o555)).unwrap();
    let enforced = fs::write(f.path("state/probe"), "").is_err();
    let problems = if enforced { f.problems() } else { vec![] };
    fs::set_permissions(f.path("state"), fs::Permissions::from_mode(0o755)).unwrap();
    if enforced {
        assert_eq!(
            problems,
            [f.expand(
                "line 1: `state_dir` {dir}/state is not writable: Permission denied (os error 13)"
            )]
        );
    }
}

#[test]
fn an_unreadable_models_dir_is_reported() {
    let f = Fixture::valid();
    fs::set_permissions(f.path("models"), fs::Permissions::from_mode(0o000)).unwrap();
    let enforced = fs::read_dir(f.path("models")).is_err();
    let problems = if enforced { f.problems() } else { vec![] };
    fs::set_permissions(f.path("models"), fs::Permissions::from_mode(0o755)).unwrap();
    if enforced {
        assert_eq!(
            problems,
            [f.expand(
                "line 2: `models_dir` {dir}/models cannot be read: Permission denied (os error 13)"
            )]
        );
    }
}
