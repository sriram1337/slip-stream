//! Secrets read from the environment, held in a type that never prints.

use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt;

use super::doc::{Ctx, Field};

/// A secret value. `Debug` and `Display` print `[redacted]`.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: String) -> Secret {
        Secret(value)
    }

    /// The secret itself. Never put the result in a message.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

/// Where environment variables come from: the process, or a map in tests.
pub trait Env {
    fn var_os(&self, name: &str) -> Option<OsString>;
}

/// The process environment.
pub struct ProcessEnv;

impl Env for ProcessEnv {
    fn var_os(&self, name: &str) -> Option<OsString> {
        std::env::var_os(name)
    }
}

impl Env for HashMap<String, OsString> {
    fn var_os(&self, name: &str) -> Option<OsString> {
        self.get(name).cloned()
    }
}

fn is_valid_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Reads the variable that `key` in `label` names. Problems are reported at
/// `name.span`. They quote the name only once it is known to be a variable
/// that is set, and never quote the value.
pub fn read_env_secret(
    ctx: &mut Ctx<'_>,
    label: &str,
    key: &str,
    name: &Field<&str>,
    env: &dyn Env,
) -> Option<Secret> {
    let var = name.value;
    if !is_valid_var_name(var) {
        ctx.report(
            &name.span,
            format!("`{key}` in {label} is not a valid environment variable name"),
        );
        return None;
    }
    let fault = match env.var_os(var).map(OsString::into_string) {
        None => {
            // Not echoed: an unset "name" may be a password pasted in by mistake.
            ctx.report(
                &name.span,
                format!("`{key}` in {label} names an environment variable that is not set"),
            );
            return None;
        }
        Some(Err(_)) => "is not valid UTF-8",
        Some(Ok(value)) if value.is_empty() => "is empty",
        Some(Ok(value)) => return Some(Secret::new(value)),
    };
    ctx.report(
        &name.span,
        format!("`{key}` in {label} names {var}, which {fault}"),
    );
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::doc::{Section, parse};

    #[test]
    fn secrets_never_print() {
        let s = Secret::new("hunter2".into());
        assert_eq!(format!("{s:?} {s}"), "[redacted] [redacted]");
        assert_eq!(s.expose(), "hunter2");
    }

    #[test]
    fn read_env_secret_reports_each_problem() {
        use std::os::unix::ffi::OsStringExt;
        let src = "a = \"OK\"\nb = \"BAD-NAME\"\nc = \"UNSET\"\nd = \"EMPTY\"\ne = \"BYTES\"\n";
        let table = parse(src).unwrap();
        let section = Section::new("[source.app]", Some(0..0), &table);
        let env: HashMap<String, OsString> = HashMap::from([
            ("OK".into(), "v".into()),
            ("EMPTY".into(), "".into()),
            ("BYTES".into(), OsString::from_vec(vec![0x70, 0xff])),
        ]);
        let mut ctx = Ctx::new(src);
        let mut values = vec![];
        for key in ["a", "b", "c", "d", "e"] {
            let name = section.string(&mut ctx, key).unwrap();
            values.push(
                read_env_secret(&mut ctx, section.label(), key, &name, &env)
                    .map(|s| s.expose().to_string()),
            );
        }
        assert_eq!(values, [Some("v".to_string()), None, None, None, None]);
        let problems: Vec<String> = ctx
            .into_problems()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            problems,
            [
                "line 2: `b` in [source.app] is not a valid environment variable name",
                "line 3: `c` in [source.app] names an environment variable that is not set",
                "line 4: `d` in [source.app] names EMPTY, which is empty",
                "line 5: `e` in [source.app] names BYTES, which is not valid UTF-8",
            ]
        );
    }
}
