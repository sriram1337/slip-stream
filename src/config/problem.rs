//! Problems found in a config file, and the error `load` returns.

use std::fmt;
use std::path::PathBuf;

/// One thing wrong with the config, with the TOML line it is on when there is one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    pub line: Option<usize>,
    pub message: String,
}

impl Problem {
    pub fn at(line: usize, message: impl Into<String>) -> Problem {
        Problem {
            line: Some(line),
            message: message.into(),
        }
    }

    pub fn general(message: impl Into<String>) -> Problem {
        Problem {
            line: None,
            message: message.into(),
        }
    }
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.line {
            Some(line) => write!(f, "line {line}: {}", self.message),
            None => f.write_str(&self.message),
        }
    }
}

/// The 1-based line holding byte `offset` of `src`.
pub fn line_of(src: &str, offset: usize) -> usize {
    let end = offset.min(src.len());
    src.as_bytes()[..end]
        .iter()
        .filter(|&&b| b == b'\n')
        .count()
        + 1
}

/// The 1-based column, in characters, of byte `offset` of `src`.
pub fn column_of(src: &str, offset: usize) -> usize {
    let end = offset.min(src.len());
    let start = src.as_bytes()[..end]
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(0, |i| i + 1);
    String::from_utf8_lossy(&src.as_bytes()[start..end])
        .chars()
        .count()
        + 1
}

/// The candidate closest to `word`, if it is at most two edits away.
pub fn suggest<'a>(word: &str, candidates: &[&'a str]) -> Option<&'a str> {
    let mut best: Option<(usize, &'a str)> = None;
    for &candidate in candidates {
        let distance = strsim::damerau_levenshtein(word, candidate);
        if distance <= 2 && best.is_none_or(|(d, _)| distance < d) {
            best = Some((distance, candidate));
        }
    }
    best.map(|(_, candidate)| candidate)
}

/// Why a config file could not be loaded.
#[derive(Debug)]
pub enum LoadError {
    Read {
        path: PathBuf,
        error: std::io::Error,
    },
    NotUtf8 {
        path: PathBuf,
    },
    Problems {
        path: PathBuf,
        problems: Vec<Problem>,
    },
}

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LoadError::Read { path, error } => {
                write!(f, "cannot read {}: {error}", path.display())
            }
            LoadError::NotUtf8 { path } => write!(f, "{} is not valid UTF-8", path.display()),
            LoadError::Problems { path, problems } => {
                let noun = if problems.len() == 1 {
                    "problem"
                } else {
                    "problems"
                };
                write!(f, "{} has {} {noun}", path.display(), problems.len())?;
                for problem in problems {
                    write!(f, "\n  {problem}")?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for LoadError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_and_column_count_from_one() {
        let src = "a = 1\nbb = 2\r\nc = 3\n";
        assert_eq!(line_of(src, 0), 1);
        assert_eq!(line_of(src, 6), 2);
        assert_eq!(column_of(src, 9), 4);
        assert_eq!(line_of(src, 14), 3);
        assert_eq!(column_of(src, 14), 1);
    }

    #[test]
    fn suggest_picks_the_closest_word_within_two_edits() {
        assert_eq!(
            suggest("pasword_env", &["password_env", "port"]),
            Some("password_env")
        );
        assert_eq!(
            suggest("postgress", &["jsonl", "postgres"]),
            Some("postgres")
        );
        assert_eq!(suggest("colour", &["state_dir", "models_dir"]), None);
    }

    #[test]
    fn problems_display_with_and_without_a_line() {
        assert_eq!(Problem::at(7, "x").to_string(), "line 7: x");
        assert_eq!(Problem::general("y").to_string(), "y");
    }

    #[test]
    fn load_error_lists_problems_under_the_file() {
        let two = LoadError::Problems {
            path: "/p/pipeline.toml".into(),
            problems: vec![Problem::at(2, "a"), Problem::general("b")],
        };
        assert_eq!(
            two.to_string(),
            "/p/pipeline.toml has 2 problems\n  line 2: a\n  b"
        );
        let one = LoadError::Problems {
            path: "/p/pipeline.toml".into(),
            problems: vec![Problem::general("b")],
        };
        assert_eq!(one.to_string(), "/p/pipeline.toml has 1 problem\n  b");
    }
}
