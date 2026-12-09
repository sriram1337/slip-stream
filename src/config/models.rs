//! Finding the model files in `models_dir`.

use std::ffi::OsString;
use std::fs;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};

use super::doc::Ctx;
use super::names::{NAME_RULE, is_valid_name};

/// One model: a `.sql` file directly inside `models_dir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Model {
    pub name: String,
    pub path: PathBuf,
    pub sql: String,
}

/// Finds the models in `dir`, sorted by name. Folder problems are reported
/// at `key_span` (the `models_dir` value); file problems have no line.
pub fn discover_models(ctx: &mut Ctx<'_>, dir: &Path, key_span: &Range<usize>) -> Vec<Model> {
    let shown = dir.display();
    match fs::metadata(dir) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            ctx.report(key_span, format!("`models_dir` {shown} does not exist"));
            return Vec::new();
        }
        Ok(meta) if !meta.is_dir() => {
            ctx.report(key_span, format!("`models_dir` {shown} is not a folder"));
            return Vec::new();
        }
        _ => {}
    }
    let mut names: Vec<OsString> = match fs::read_dir(dir)
        .and_then(|entries| entries.map(|e| e.map(|e| e.file_name())).collect())
    {
        Ok(names) => names,
        Err(error) => {
            ctx.report(
                key_span,
                format!("`models_dir` {shown} cannot be read: {error}"),
            );
            return Vec::new();
        }
    };
    names.sort();

    let mut found = false;
    let mut models = Vec::new();
    for file_name in names {
        let path = dir.join(&file_name);
        // A `.sql` entry whose metadata cannot be read (a dangling symlink)
        // stays a candidate, so reading it reports the problem.
        let is_candidate = !file_name.as_encoded_bytes().starts_with(b".")
            && path.extension().is_some_and(|ext| ext == "sql")
            && !matches!(fs::metadata(&path), Ok(meta) if !meta.is_file());
        if !is_candidate {
            continue;
        }
        found = true;
        if let Some(model) = read_model(ctx, &file_name, path) {
            models.push(model);
        }
    }
    if !found {
        ctx.report(key_span, format!("`models_dir` {shown} has no .sql files"));
    }
    models
}

fn read_model(ctx: &mut Ctx<'_>, file_name: &OsString, path: PathBuf) -> Option<Model> {
    let shown = path.display();
    let name = file_name
        .to_str()
        .and_then(|n| n.strip_suffix(".sql"))
        .filter(|n| is_valid_name(n));
    let Some(name) = name else {
        ctx.report_general(format!(
            "model file {shown} has an invalid name: {NAME_RULE}"
        ));
        return None;
    };
    let sql = match fs::read(&path).map(String::from_utf8) {
        Err(error) => {
            ctx.report_general(format!("model file {shown} cannot be read: {error}"));
            return None;
        }
        Ok(Err(_)) => {
            ctx.report_general(format!("model file {shown} is not valid UTF-8"));
            return None;
        }
        Ok(Ok(sql)) => sql,
    };
    if sql.trim().is_empty() {
        ctx.report_general(format!("model file {shown} is empty"));
        return None;
    }
    Some(Model {
        name: name.to_string(),
        path: path.clone(),
        sql,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn discover(dir: &Path) -> (Vec<Model>, Vec<String>) {
        let mut ctx = Ctx::new("");
        let models = discover_models(&mut ctx, dir, &(0..0));
        (
            models,
            ctx.into_problems()
                .iter()
                .map(ToString::to_string)
                .collect(),
        )
    }

    #[test]
    fn finds_sql_files_sorted_by_name_and_ignores_everything_else() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        fs::write(dir.join("orders.sql"), "select 1").unwrap();
        fs::write(dir.join("customers.sql"), "select 2").unwrap();
        fs::write(dir.join(".hidden.sql"), "select 3").unwrap();
        fs::write(dir.join("notes.md"), "notes").unwrap();
        fs::write(dir.join("LOUD.SQL"), "select 4").unwrap();
        fs::create_dir(dir.join("sub")).unwrap();
        fs::write(dir.join("sub/inner.sql"), "select 5").unwrap();
        fs::create_dir(dir.join("folder.sql")).unwrap();

        let (models, problems) = discover(dir);
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(
            models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(),
            ["customers", "orders"]
        );
        assert_eq!(
            models[1],
            Model {
                name: "orders".into(),
                path: dir.join("orders.sql"),
                sql: "select 1".into()
            }
        );
    }

    #[test]
    fn reports_each_bad_model_file() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let d = dir.display();
        fs::write(dir.join("Orders.sql"), "select 1").unwrap();
        fs::write(dir.join("bad.sql"), b"\xff").unwrap();
        fs::write(dir.join("blank.sql"), " \n").unwrap();
        fs::write(dir.join("ok.sql"), "select 1").unwrap();

        let (models, problems) = discover(dir);
        assert_eq!(
            models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(),
            ["ok"]
        );
        assert_eq!(
            problems,
            [
                format!("model file {d}/Orders.sql has an invalid name: {NAME_RULE}"),
                format!("model file {d}/bad.sql is not valid UTF-8"),
                format!("model file {d}/blank.sql is empty"),
            ]
        );
    }

    #[test]
    fn reports_folder_problems_at_the_models_dir_line() {
        let tmp = tempfile::tempdir().unwrap();
        let d = tmp.path().display();
        assert_eq!(
            discover(&tmp.path().join("nope")).1,
            [format!("line 1: `models_dir` {d}/nope does not exist")]
        );
        fs::write(tmp.path().join("f"), "").unwrap();
        assert_eq!(
            discover(&tmp.path().join("f")).1,
            [format!("line 1: `models_dir` {d}/f is not a folder")]
        );
        let only_notes = tempfile::tempdir().unwrap();
        fs::write(only_notes.path().join("notes.md"), "notes").unwrap();
        assert_eq!(
            discover(only_notes.path()).1,
            [format!(
                "line 1: `models_dir` {} has no .sql files",
                only_notes.path().display()
            )]
        );
    }

    #[test]
    fn an_unreadable_model_file_is_reported() {
        let tmp = tempfile::tempdir().unwrap();
        let d = tmp.path().display();
        let file = tmp.path().join("orders.sql");
        fs::write(&file, "select 1").unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o000)).unwrap();
        if fs::read(&file).is_ok() {
            return; // permissions are not enforced, as for root
        }
        let problems = discover(tmp.path()).1;
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            problems,
            [format!(
                "model file {d}/orders.sql cannot be read: Permission denied (os error 13)"
            )]
        );
    }

    #[test]
    fn a_dangling_model_symlink_is_reported_not_skipped() {
        let tmp = tempfile::tempdir().unwrap();
        let d = tmp.path().display();
        fs::write(tmp.path().join("orders.sql"), "select 1").unwrap();
        std::os::unix::fs::symlink(
            tmp.path().join("gone.txt"),
            tmp.path().join("customers.sql"),
        )
        .unwrap();
        let (models, problems) = discover(tmp.path());
        assert_eq!(
            models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(),
            ["orders"]
        );
        assert_eq!(
            problems,
            [format!(
                "model file {d}/customers.sql cannot be read: No such file or directory (os error 2)"
            )]
        );
    }
}
