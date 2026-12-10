//! One case per kind of config mistake, each starting from `Fixture::valid()`.

use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;

use super::{DESTINATION_BLOCK, Fixture, SOURCE_BLOCK};

pub struct Case {
    pub name: &'static str,
    pub setup: fn(&mut Fixture),
    /// The one problem expected; `{dir}` stands for the fixture's folder.
    pub expect: &'static str,
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "syntax error",
            setup: |f| f.replace("[source.app]", "[source.app"),
            expect: "line 4: TOML syntax error at column 12: unclosed table, expected `]`",
        },
        Case {
            name: "unknown key with suggestion",
            setup: |f| f.replace("password_env = ", "pasword_env = "),
            expect: "line 10: unknown key `pasword_env` in [source.app] (did you mean `password_env`?)",
        },
        Case {
            name: "unknown top-level key",
            setup: |f| f.replace("state_dir  =", "colour = \"red\"\nstate_dir  ="),
            expect: "line 1: unknown key `colour` in the config file",
        },
        Case {
            name: "missing top-level key",
            setup: |f| f.replace("state_dir  = \"./state\"\n", ""),
            expect: "the config file is missing required key `state_dir`",
        },
        Case {
            name: "missing key in a section",
            setup: |f| f.replace("database     = \"app\"\n", ""),
            expect: "line 4: [source.app] is missing required key `database`",
        },
        Case {
            name: "missing kind",
            setup: |f| f.replace("kind         = \"postgres\"\n", ""),
            expect: "line 4: [source.app] is missing required key `kind`",
        },
        Case {
            name: "wrong type",
            setup: |f| f.replace("\"db.internal\"", "5"),
            expect: "line 6: `host` in [source.app] must be a string",
        },
        Case {
            name: "port out of range",
            setup: |f| f.replace("= 5432", "= 70000"),
            expect: "line 7: `port` in [source.app] must be a whole number from 1 to 65535",
        },
        Case {
            name: "empty value",
            setup: |f| f.replace("\"replicator\"", "\"\""),
            expect: "line 9: `user` in [source.app] must not be empty",
        },
        Case {
            name: "invalid slot name",
            setup: |f| f.replace("\"slip_stream_app\"", "\"my-slot\""),
            expect: "line 13: `slot` in [source.app] is not a valid slot name: use lowercase letters, digits, or underscores, at most 63 characters",
        },
        Case {
            name: "invalid publication name",
            setup: |f| f.replace("\"slip_stream\"\n", "\"Slip\"\n"),
            expect: "line 12: `publication` in [source.app] is not a valid publication name: use lowercase letters, digits, or underscores, at most 63 characters",
        },
        Case {
            name: "invalid table",
            setup: |f| f.replace("\"public.orders\"", "\"a.b.c\""),
            expect: "line 11: `table` in [source.app] must be `table` or `schema.table`, each part at most 63 bytes",
        },
        Case {
            name: "missing slot",
            setup: |f| f.replace("slot         = \"slip_stream_app\"\n", ""),
            expect: "line 4: [source.app] is missing required key `slot`",
        },
        Case {
            name: "table on a destination",
            setup: |f| {
                f.replace(
                    "url_env = \"SEARCH_DATABASE_URL\"\n",
                    "url_env = \"SEARCH_DATABASE_URL\"\ntable = \"t\"\n",
                )
            },
            expect: "line 18: unknown key `table` in [destination.search]",
        },
        Case {
            name: "no source",
            setup: |f| f.replace(SOURCE_BLOCK, ""),
            expect: "no source configured: add a [source.<name>] section",
        },
        Case {
            name: "two sources",
            setup: |f| {
                f.replace(
                    DESTINATION_BLOCK,
                    &format!("{DESTINATION_BLOCK}\n[source.billing]\nkind = \"postgres\"\n"),
                )
            },
            expect: "line 19: only one source is allowed; found 2: [source.app], [source.billing]",
        },
        Case {
            name: "entry is not a table",
            setup: |f| f.replace(DESTINATION_BLOCK, "[destination]\nsearch = \"pg\"\n"),
            expect: "line 16: [destination.search] must be a table",
        },
        Case {
            name: "unnamed source section",
            setup: |f| f.replace("[source.app]", "[source]"),
            expect: "line 4: [source] needs a name: write it as [source.<name>]",
        },
        Case {
            name: "unnamed jsonl destination section",
            setup: |f| {
                f.replace(
                    DESTINATION_BLOCK,
                    "[destination]\nkind = \"jsonl\"\npath = \"./out.jsonl\"\n",
                )
            },
            expect: "line 15: [destination] needs a name: write it as [destination.<name>]",
        },
        Case {
            name: "invalid source name",
            setup: |f| f.replace("[source.app]", "[source.App]"),
            expect: "line 4: `App` is not a valid source name: use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters",
        },
        Case {
            name: "unknown kind",
            setup: |f| f.replace("kind    = \"postgres\"", "kind    = \"postgress\""),
            expect: "line 16: unknown kind `postgress` in [destination.search] (did you mean `postgres`?); valid kinds: jsonl, postgres",
        },
        Case {
            name: "mixed connection settings",
            setup: |f| {
                f.replace(
                    "url_env = \"SEARCH_DATABASE_URL\"",
                    "url_env = \"SEARCH_DATABASE_URL\"\nhost = \"pg\"",
                )
            },
            expect: "line 15: [destination.search] mixes connection settings: use `url_env` alone, or `url`, or `host`, `database`, and `user`",
        },
        Case {
            name: "no connection settings",
            setup: |f| f.replace("url_env = \"SEARCH_DATABASE_URL\"\n", ""),
            expect: "line 15: [destination.search] has no connection settings: set `url_env`, or `url`, or `host`, `database`, and `user`",
        },
        Case {
            name: "password key",
            setup: |f| {
                f.replace(
                    "password_env = \"APP_PG_PASSWORD\"",
                    "password = \"hunter2\"",
                )
            },
            expect: "line 10: `password` is not allowed in [source.app]: put the password in an environment variable and name it with `password_env`",
        },
        Case {
            name: "password in url",
            setup: |f| {
                f.replace(
                    "url_env = \"SEARCH_DATABASE_URL\"",
                    "url = \"postgres://search:hunter2@pg.example.com/search\"",
                )
            },
            expect: "line 17: the `url` in [destination.search] contains a password: put the password in an environment variable and name it with `password_env`",
        },
        Case {
            name: "invalid env var name",
            setup: |f| f.replace("\"APP_PG_PASSWORD\"", "\"APP-PG\""),
            expect: "line 10: `password_env` in [source.app] is not a valid environment variable name",
        },
        Case {
            name: "env var not set",
            setup: |f| f.remove_env("APP_PG_PASSWORD"),
            expect: "line 10: `password_env` in [source.app] names an environment variable that is not set",
        },
        Case {
            name: "password pasted into password_env",
            setup: |f| f.replace("\"APP_PG_PASSWORD\"", "\"hunter2\""),
            expect: "line 10: `password_env` in [source.app] names an environment variable that is not set",
        },
        Case {
            name: "env var empty",
            setup: |f| f.set_env("APP_PG_PASSWORD", ""),
            expect: "line 10: `password_env` in [source.app] names APP_PG_PASSWORD, which is empty",
        },
        Case {
            name: "env var not UTF-8",
            setup: |f| f.set_env("APP_PG_PASSWORD", OsString::from_vec(vec![0x70, 0xff])),
            expect: "line 10: `password_env` in [source.app] names APP_PG_PASSWORD, which is not valid UTF-8",
        },
        Case {
            name: "url_env not postgres",
            setup: |f| {
                f.set_env(
                    "SEARCH_DATABASE_URL",
                    "mysql://search:pw-dst-91c2@pg.example.com/search",
                )
            },
            expect: "line 17: SEARCH_DATABASE_URL (named by `url_env` in [destination.search]) is not a valid postgres:// URL",
        },
        Case {
            name: "url_env without database",
            setup: |f| {
                f.set_env(
                    "SEARCH_DATABASE_URL",
                    "postgres://search:pw-dst-91c2@pg.example.com",
                )
            },
            expect: "line 17: SEARCH_DATABASE_URL (named by `url_env` in [destination.search]) does not name a database",
        },
        Case {
            name: "sslmode key with a URL",
            setup: |f| {
                f.replace(
                    "url_env = \"SEARCH_DATABASE_URL\"\n",
                    "url_env = \"SEARCH_DATABASE_URL\"\nsslmode = \"require\"\n",
                )
            },
            expect: "line 18: `sslmode` in [destination.search] only works with `host`, `database`, and `user`: with a URL, use its `sslmode` parameter",
        },
        Case {
            name: "sslrootcert key with a URL",
            setup: |f| {
                f.replace(
                    "url_env = \"SEARCH_DATABASE_URL\"\n",
                    "url_env = \"SEARCH_DATABASE_URL\"\nsslrootcert = \"system\"\n",
                )
            },
            expect: "line 18: `sslrootcert` in [destination.search] only works with `host`, `database`, and `user`: with a URL, use its `sslrootcert` parameter",
        },
        Case {
            name: "unsupported URL parameter",
            setup: |f| {
                f.set_env(
                    "SEARCH_DATABASE_URL",
                    "postgres://search:pw-dst-91c2@pg.example.com/search?sslpassword=hunter2",
                )
            },
            expect: "line 17: SEARCH_DATABASE_URL (named by `url_env` in [destination.search]) has parameter `sslpassword`, which slip-stream does not support",
        },
        Case {
            name: "invalid sslmode in a URL",
            setup: |f| {
                f.set_env(
                    "SEARCH_DATABASE_URL",
                    "postgres://search:pw-dst-91c2@pg.example.com/search?sslmode=bogus",
                )
            },
            expect: "line 17: SEARCH_DATABASE_URL (named by `url_env` in [destination.search]) has an sslmode that is not one of: disable, prefer, require, verify-ca, verify-full",
        },
        Case {
            name: "unreadable sslrootcert in a URL",
            setup: |f| {
                f.set_env(
                    "SEARCH_DATABASE_URL",
                    "postgres://search:pw-dst-91c2@pg.example.com/search?sslmode=require&sslrootcert=nope.pem",
                )
            },
            expect: "line 17: SEARCH_DATABASE_URL (named by `url_env` in [destination.search]) names an `sslrootcert` file that cannot be read",
        },
        Case {
            name: "invalid sslmode",
            setup: |f| {
                f.replace(
                    "slot         = \"slip_stream_app\"\n",
                    "slot         = \"slip_stream_app\"\nsslmode      = \"verify_full\"\n",
                )
            },
            expect: "line 14: [source.app] has an sslmode that is not one of: disable, prefer, require, verify-ca, verify-full",
        },
        Case {
            name: "verify-ca without sslrootcert",
            setup: |f| {
                f.replace(
                    "slot         = \"slip_stream_app\"\n",
                    "slot         = \"slip_stream_app\"\nsslmode      = \"verify-ca\"\n",
                )
            },
            expect: "line 14: [source.app] sets sslmode verify-ca, which needs `sslrootcert`: a PEM file of trusted root certificates, or `system`",
        },
        Case {
            name: "system sslrootcert without verify-full",
            setup: |f| {
                f.replace(
                    "slot         = \"slip_stream_app\"\n",
                    "slot         = \"slip_stream_app\"\nsslrootcert  = \"system\"\nsslmode      = \"require\"\n",
                )
            },
            expect: "line 14: [source.app] sets sslrootcert system, which needs sslmode verify-full",
        },
        Case {
            name: "sslrootcert with prefer",
            setup: |f| {
                f.replace(
                    "slot         = \"slip_stream_app\"\n",
                    "slot         = \"slip_stream_app\"\nsslrootcert  = \"ca.pem\"\nsslmode      = \"prefer\"\n",
                )
            },
            expect: "line 14: [source.app] sets `sslrootcert` with sslmode prefer, where it has no effect: use require, verify-ca, or verify-full",
        },
        Case {
            name: "unreadable sslrootcert",
            setup: |f| {
                f.replace(
                    "slot         = \"slip_stream_app\"\n",
                    "slot         = \"slip_stream_app\"\nsslrootcert  = \"missing.pem\"\nsslmode      = \"require\"\n",
                )
            },
            expect: "line 14: `sslrootcert` {dir}/missing.pem in [source.app] cannot be read: No such file or directory (os error 2)",
        },
        Case {
            name: "state_dir is a file",
            setup: |f| f.write("state", ""),
            expect: "line 1: `state_dir` {dir}/state is not a folder",
        },
        Case {
            name: "state_dir cannot be created",
            setup: |f| {
                f.replace("\"./state\"", "\"./blocker/state\"");
                f.write("blocker", "");
            },
            expect: "line 1: `state_dir` {dir}/blocker/state cannot be created: Not a directory (os error 20)",
        },
        Case {
            name: "models_dir missing",
            setup: |f| f.replace("\"./models\"", "\"./nope\""),
            expect: "line 2: `models_dir` {dir}/nope does not exist",
        },
        Case {
            name: "models_dir not a folder",
            setup: |f| f.replace("\"./models\"", "\"./pipeline.toml\""),
            expect: "line 2: `models_dir` {dir}/pipeline.toml is not a folder",
        },
        Case {
            name: "invalid model name",
            setup: |f| f.write("models/OrderLines.sql", "select 1"),
            expect: "model file {dir}/models/OrderLines.sql has an invalid name: use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters",
        },
        Case {
            name: "model not UTF-8",
            setup: |f| f.write("models/bad.sql", b"\xff"),
            expect: "model file {dir}/models/bad.sql is not valid UTF-8",
        },
        Case {
            name: "empty model",
            setup: |f| f.write("models/blank.sql", " \n"),
            expect: "model file {dir}/models/blank.sql is empty",
        },
        Case {
            name: "no models",
            setup: |f| {
                f.remove("models/customers.sql");
                f.remove("models/orders.sql");
                f.write("models/README.md", "notes");
            },
            expect: "line 2: `models_dir` {dir}/models has no .sql files",
        },
        Case {
            name: "jsonl folder missing",
            setup: |f| {
                f.replace(
                    DESTINATION_BLOCK,
                    "[destination.out]\nkind = \"jsonl\"\npath = \"./missing/changes.jsonl\"\n",
                )
            },
            expect: "line 17: `path` {dir}/missing/changes.jsonl in [destination.out] is in a folder that does not exist",
        },
        Case {
            name: "jsonl path is a folder",
            setup: |f| {
                f.replace(
                    DESTINATION_BLOCK,
                    "[destination.out]\nkind = \"jsonl\"\npath = \"./models\"\n",
                )
            },
            expect: "line 17: `path` {dir}/models in [destination.out] is a folder",
        },
    ]
}
