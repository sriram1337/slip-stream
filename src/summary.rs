//! The summary `run` prints of the pipeline it loaded. It holds no secrets:
//! connections show only `user@host:port/database` and variable names.

use crate::config::{DestinationKind, Pipeline, PostgresConn, SecretFrom, SourceKind};

const LABEL_WIDTH: usize = 13;
const GAP: usize = 2;

/// One endpoint's columns: name, kind, detail, note, and TLS.
type Row = [String; 5];

pub fn render(pipeline: &Pipeline) -> String {
    let source = match &pipeline.source.kind {
        SourceKind::Postgres(source) => postgres_row(&pipeline.source.name, &source.conn),
    };
    let destination = match &pipeline.destination.kind {
        DestinationKind::Postgres(conn) => postgres_row(&pipeline.destination.name, conn),
        DestinationKind::Jsonl { path } => [
            pipeline.destination.name.clone(),
            "jsonl".into(),
            path.display().to_string(),
            String::new(),
            String::new(),
        ],
    };
    let widths: [usize; 4] = std::array::from_fn(|i| {
        source[i]
            .chars()
            .count()
            .max(destination[i].chars().count())
            + GAP
    });

    let mut out = format!("loaded {}\n", pipeline.config_path.display());
    for (label, row) in [("source", &source), ("destination", &destination)] {
        let line = format!(
            "  {label:<LABEL_WIDTH$}{:<w0$}{:<w1$}{:<w2$}{:<w3$}{}",
            row[0],
            row[1],
            row[2],
            row[3],
            row[4],
            w0 = widths[0],
            w1 = widths[1],
            w2 = widths[2],
            w3 = widths[3],
        );
        out.push_str(line.trim_end());
        out.push('\n');
    }
    let SourceKind::Postgres(source) = &pipeline.source.kind;
    out.push_str(&format!(
        "  {:<LABEL_WIDTH$}{}  publication {}  slot {}\n",
        "table", source.table, source.publication, source.slot
    ));
    out.push_str(&format!(
        "  {:<LABEL_WIDTH$}{}\n",
        "state dir",
        pipeline.state_dir.display()
    ));
    let names: Vec<&str> = pipeline.models.iter().map(|m| m.name.as_str()).collect();
    out.push_str(&format!(
        "  {:<LABEL_WIDTH$}{} in {}: {}\n",
        "models",
        names.len(),
        pipeline.models_dir.display(),
        names.join(", ")
    ));
    out
}

fn postgres_row(name: &str, conn: &PostgresConn) -> Row {
    let note = match &conn.secret_from {
        SecretFrom::PasswordEnv(var) => format!("password from ${var}"),
        SecretFrom::UrlEnv(var) => format!("from ${var}"),
        SecretFrom::Nothing => "no password".into(),
    };
    [
        name.to_string(),
        "postgres".into(),
        format!(
            "{}@{}:{}/{}",
            conn.user, conn.host, conn.port, conn.database
        ),
        note,
        format!("sslmode {}", conn.tls.mode),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        Destination, Model, PostgresSourceConfig, Source, SslMode, TableName, Tls,
    };

    fn sample(destination: Destination, source_secret: SecretFrom) -> Pipeline {
        let model = |name: &str| Model {
            name: name.into(),
            path: format!("/srv/slip/models/{name}.sql").into(),
            sql: "select 1".into(),
        };
        Pipeline {
            config_path: "/srv/slip/pipeline.toml".into(),
            state_dir: "/srv/slip/state".into(),
            models_dir: "/srv/slip/models".into(),
            source: Source {
                name: "app".into(),
                kind: SourceKind::Postgres(PostgresSourceConfig {
                    conn: PostgresConn {
                        user: "replicator".into(),
                        host: "db.internal".into(),
                        port: 5432,
                        database: "app".into(),
                        password: None,
                        tls: Tls::default(),
                        application_name: None,
                        secret_from: source_secret,
                    },
                    table: TableName {
                        schema: "public".into(),
                        name: "orders".into(),
                    },
                    publication: "slip_stream".into(),
                    slot: "slip_stream_app".into(),
                }),
            },
            destination,
            models: vec![model("customers"), model("order_lines"), model("orders")],
        }
    }

    #[test]
    fn renders_the_spec_example() {
        let search = Destination {
            name: "search".into(),
            kind: DestinationKind::Postgres(PostgresConn {
                user: "search".into(),
                host: "pg.example.com".into(),
                port: 5432,
                database: "search".into(),
                password: None,
                tls: Tls {
                    mode: SslMode::Require,
                    root_cert: None,
                },
                application_name: None,
                secret_from: SecretFrom::UrlEnv("SEARCH_DATABASE_URL".into()),
            }),
        };
        assert_eq!(
            render(&sample(
                search,
                SecretFrom::PasswordEnv("APP_PG_PASSWORD".into())
            )),
            concat!(
                "loaded /srv/slip/pipeline.toml\n",
                "  source       app     postgres  replicator@db.internal:5432/app    password from $APP_PG_PASSWORD  sslmode prefer\n",
                "  destination  search  postgres  search@pg.example.com:5432/search  from $SEARCH_DATABASE_URL       sslmode require\n",
                "  table        public.orders  publication slip_stream  slot slip_stream_app\n",
                "  state dir    /srv/slip/state\n",
                "  models       3 in /srv/slip/models: customers, order_lines, orders\n",
            )
        );
    }

    #[test]
    fn renders_a_jsonl_destination_and_a_source_without_a_password() {
        let out = Destination {
            name: "out".into(),
            kind: DestinationKind::Jsonl {
                path: "/srv/slip/out/changes.jsonl".into(),
            },
        };
        let text = render(&sample(out, SecretFrom::Nothing));
        assert!(
            text.contains(
                "\n  source       app  postgres  replicator@db.internal:5432/app  no password  sslmode prefer\n"
            ),
            "{text}"
        );
        assert!(
            text.contains("\n  destination  out  jsonl     /srv/slip/out/changes.jsonl\n"),
            "{text}"
        );
    }
}
