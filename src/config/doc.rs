//! Reading the TOML tree by hand, so every problem can be collected with its line.

use std::ops::Range;

use toml::de::{DeTable, DeValue};

use super::problem::{Problem, column_of, line_of, suggest};

/// A value read from the config, with the byte span it came from.
#[derive(Debug, Clone)]
pub struct Field<T> {
    pub value: T,
    pub span: Range<usize>,
}

/// Parses `src` into a span-carrying table, or the first syntax error.
pub fn parse(src: &str) -> Result<DeTable<'_>, Problem> {
    match DeTable::parse(src) {
        Ok(doc) => Ok(doc.into_inner()),
        Err(error) => {
            let message = error.message().trim_end();
            Err(match error.span() {
                Some(span) => Problem::at(
                    line_of(src, span.start),
                    format!(
                        "TOML syntax error at column {}: {message}",
                        column_of(src, span.start)
                    ),
                ),
                None => Problem::general(format!("TOML syntax error: {message}")),
            })
        }
    }
}

/// Collects problems as the config is walked.
pub struct Ctx<'s> {
    src: &'s str,
    problems: Vec<Problem>,
}

impl<'s> Ctx<'s> {
    pub fn new(src: &'s str) -> Self {
        Ctx {
            src,
            problems: Vec::new(),
        }
    }

    /// Records a problem on the line where `span` starts.
    pub fn report(&mut self, span: &Range<usize>, message: impl Into<String>) {
        let line = line_of(self.src, span.start);
        self.problems.push(Problem::at(line, message));
    }

    /// Records a problem that belongs to no line.
    pub fn report_general(&mut self, message: impl Into<String>) {
        self.problems.push(Problem::general(message));
    }

    /// The problems in file order, with those that have no line last.
    pub fn into_problems(mut self) -> Vec<Problem> {
        self.problems
            .sort_by_key(|problem| (problem.line.is_none(), problem.line));
        self.problems
    }
}

/// One table of the config, with the label used for it in messages.
pub struct Section<'a, 'i> {
    label: String,
    span: Option<Range<usize>>,
    table: &'a DeTable<'i>,
}

impl<'a, 'i> Section<'a, 'i> {
    /// `span` is where the table starts (its header), or `None` for the top level.
    pub fn new(
        label: impl Into<String>,
        span: Option<Range<usize>>,
        table: &'a DeTable<'i>,
    ) -> Self {
        Section {
            label: label.into(),
            span,
            table,
        }
    }

    pub fn label(&self) -> &str {
        &self.label
    }

    pub fn has(&self, key: &str) -> bool {
        self.table.get(key).is_some()
    }

    pub fn key_span(&self, key: &str) -> Option<Range<usize>> {
        self.table.get_key_value(key).map(|(k, _)| k.span())
    }

    /// A string value; `None` without a problem when the key is absent.
    pub fn string(&self, ctx: &mut Ctx<'_>, key: &str) -> Option<Field<&'a str>> {
        let value = self.table.get(key)?;
        match value.get_ref() {
            DeValue::String(s) if s.is_empty() => {
                ctx.report(
                    &value.span(),
                    format!("`{key}` in {} must not be empty", self.label),
                );
                None
            }
            DeValue::String(s) => Some(Field {
                value: s.as_ref(),
                span: value.span(),
            }),
            _ => {
                ctx.report(
                    &value.span(),
                    format!("`{key}` in {} must be a string", self.label),
                );
                None
            }
        }
    }

    /// Like `string`, but an absent key is a problem.
    pub fn required_string(&self, ctx: &mut Ctx<'_>, key: &str) -> Option<Field<&'a str>> {
        if !self.has(key) {
            self.missing(ctx, key);
            return None;
        }
        self.string(ctx, key)
    }

    /// A port number from 1 to 65535; `None` without a problem when absent.
    pub fn port(&self, ctx: &mut Ctx<'_>, key: &str) -> Option<Field<u16>> {
        let value = self.table.get(key)?;
        let port = match value.get_ref() {
            DeValue::Integer(int) => i64::from_str_radix(int.as_str(), int.radix())
                .ok()
                .and_then(|n| u16::try_from(n).ok())
                .filter(|&n| n != 0),
            _ => None,
        };
        if port.is_none() {
            ctx.report(
                &value.span(),
                format!(
                    "`{key}` in {} must be a whole number from 1 to 65535",
                    self.label
                ),
            );
        }
        port.map(|port| Field {
            value: port,
            span: value.span(),
        })
    }

    /// A table value; `None` without a problem when absent.
    pub fn table(&self, ctx: &mut Ctx<'_>, key: &str) -> Option<Field<&'a DeTable<'i>>> {
        let value = self.table.get(key)?;
        match value.get_ref() {
            DeValue::Table(table) => Some(Field {
                value: table,
                span: value.span(),
            }),
            _ => {
                ctx.report(
                    &value.span(),
                    format!("`{key}` in {} must be a table", self.label),
                );
                None
            }
        }
    }

    /// Reports `key` as missing, at the table's line when it has one.
    pub fn missing(&self, ctx: &mut Ctx<'_>, key: &str) {
        self.report(
            ctx,
            format!("{} is missing required key `{key}`", self.label),
        );
    }

    /// Reports a problem with the whole table, at its line when it has one.
    pub fn report(&self, ctx: &mut Ctx<'_>, message: impl Into<String>) {
        match &self.span {
            Some(span) => ctx.report(span, message),
            None => ctx.report_general(message),
        }
    }

    /// Reports every key not in `allowed`, suggesting the closest allowed key.
    pub fn finish(&self, ctx: &mut Ctx<'_>, allowed: &[&str]) {
        for (key, _) in self.table.iter() {
            let name = key.get_ref().as_ref();
            if allowed.contains(&name) {
                continue;
            }
            let mut message = format!("unknown key `{name}` in {}", self.label);
            if let Some(near) = suggest(name, allowed) {
                message.push_str(&format!(" (did you mean `{near}`?)"));
            }
            ctx.report(&key.span(), message);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(src: &str, f: impl FnOnce(&mut Ctx<'_>, &Section<'_, '_>)) -> Vec<String> {
        let table = parse(src).unwrap();
        let mut ctx = Ctx::new(src);
        f(&mut ctx, &Section::new("[t]", Some(0..0), &table));
        ctx.into_problems()
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn syntax_error_gives_line_and_column() {
        let problem = parse("a = 1\n[t\n").unwrap_err();
        assert_eq!(
            problem.to_string(),
            "line 2: TOML syntax error at column 3: unclosed table, expected `]`"
        );
    }

    #[test]
    fn string_reads_strings_and_rejects_other_types_and_empty_values() {
        let problems = check("a = \"x\"\nb = 5\nc = \"\"\n", |ctx, s| {
            assert_eq!(s.string(ctx, "a").map(|f| f.value), Some("x"));
            assert!(s.string(ctx, "b").is_none());
            assert!(s.string(ctx, "c").is_none());
            assert!(s.string(ctx, "absent").is_none());
        });
        assert_eq!(
            problems,
            [
                "line 2: `b` in [t] must be a string",
                "line 3: `c` in [t] must not be empty"
            ]
        );
    }

    #[test]
    fn required_string_reports_a_missing_key_at_the_section_line() {
        let problems = check("a = \"x\"\n", |ctx, s| {
            assert!(s.required_string(ctx, "z").is_none())
        });
        assert_eq!(problems, ["line 1: [t] is missing required key `z`"]);
    }

    #[test]
    fn a_missing_key_at_the_top_level_has_no_line() {
        let table = parse("a = 1\n").unwrap();
        let mut ctx = Ctx::new("a = 1\n");
        Section::new("the config file", None, &table).missing(&mut ctx, "state_dir");
        assert_eq!(
            ctx.into_problems()[0].to_string(),
            "the config file is missing required key `state_dir`"
        );
    }

    #[test]
    fn port_accepts_whole_numbers_from_1_to_65535() {
        let src = "p = 5432\nhex = 0x10\nzero = 0\nbig = 70000\ntext = \"1\"\nhuge = 99999999999999999999\n";
        let problems = check(src, |ctx, s| {
            assert_eq!(s.port(ctx, "p").map(|f| f.value), Some(5432));
            assert_eq!(s.port(ctx, "hex").map(|f| f.value), Some(16));
            for key in ["zero", "big", "text", "huge"] {
                assert!(s.port(ctx, key).is_none());
            }
        });
        assert_eq!(
            problems,
            [
                "line 3: `zero` in [t] must be a whole number from 1 to 65535",
                "line 4: `big` in [t] must be a whole number from 1 to 65535",
                "line 5: `text` in [t] must be a whole number from 1 to 65535",
                "line 6: `huge` in [t] must be a whole number from 1 to 65535",
            ]
        );
    }

    #[test]
    fn table_rejects_non_tables() {
        let problems = check("a = 1\n[b]\nc = 1\n", |ctx, s| {
            assert!(s.table(ctx, "b").is_some());
            assert!(s.table(ctx, "a").is_none());
        });
        assert_eq!(problems, ["line 1: `a` in [t] must be a table"]);
    }

    #[test]
    fn finish_reports_unknown_keys_in_line_order_with_suggestions() {
        let src = "pasword_env = \"x\"\ncolour = \"red\"\nport = 1\n";
        let problems = check(src, |ctx, s| s.finish(ctx, &["password_env", "port"]));
        assert_eq!(
            problems,
            [
                "line 1: unknown key `pasword_env` in [t] (did you mean `password_env`?)",
                "line 2: unknown key `colour` in [t]",
            ]
        );
    }
}
