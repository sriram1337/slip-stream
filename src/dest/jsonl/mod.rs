//! The jsonl destination: one change file, locked while slip-stream writes to
//! it, checked against the source and recovered at startup, then appended to.

pub mod lines;
pub mod recover;

use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::change::ChangeBatch;
use crate::config::TableName;
use crate::dest::Destination;
use crate::position::Position;
use crate::source::StreamIdentity;
use lines::{
    Header, parse_header, write_change, write_commit, write_header, write_progress, write_truncate,
};
use recover::{Fault, recover};

/// How every header starts, so also one cut short by a crash.
const HEADER_START: &[u8] = b"{\"slip_stream\":";

/// Stands for a name the file or the source does not have, in F2.
const NO_VALUE: &str = "(none)";

#[derive(Debug)]
pub enum FileError {
    /// F1
    NotOurs { path: PathBuf },
    /// F2
    OtherStream {
        path: PathBuf,
        field: String,
        file_value: String,
        source_value: String,
    },
    /// F3
    Locked { path: PathBuf },
    /// F4
    SlotPastFile {
        path: PathBuf,
        confirmed: Position,
        last: Position,
    },
    /// F5. `action` is `open`, `read`, `write`, or `flush`.
    Io {
        path: PathBuf,
        action: &'static str,
        error: io::Error,
    },
    /// F6
    SlotReplaced { path: PathBuf, confirmed: Position },
    /// F7
    Timeline {
        path: PathBuf,
        file: u32,
        source: u32,
    },
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileError::NotOurs { path } => write!(
                f,
                "{} is not a slip-stream change file; slip-stream will not write to it",
                path.display()
            ),
            FileError::OtherStream {
                path,
                field,
                file_value,
                source_value,
            } => write!(
                f,
                "{} was written for {field} {file_value}, but the source has {field} {source_value}",
                path.display()
            ),
            FileError::Locked { path } => write!(
                f,
                "{} is in use by another slip-stream process",
                path.display()
            ),
            FileError::SlotPastFile {
                path,
                confirmed,
                last,
            } => write!(
                f,
                "the source has confirmed position {confirmed}, past the end of {} at {last}; the changes in between are missing from the file",
                path.display()
            ),
            FileError::Io {
                path,
                action,
                error,
            } => write!(f, "cannot {action} {}: {error}", path.display()),
            FileError::SlotReplaced { path, confirmed } => write!(
                f,
                "the source's confirmed position {confirmed} is behind {} but is not a position the file recorded, so the slot was probably replaced, for example after a restore; continuing would skip changes. Start a new change file.",
                path.display()
            ),
            FileError::Timeline { path, file, source } => write!(
                f,
                "the source is on timeline {source}, but {} was written on timeline {file}: the source failed over or was restored, and the file may hold changes the source no longer has. Start over with a new slot and a new change file.",
                path.display()
            ),
        }
    }
}

impl std::error::Error for FileError {}

fn io_error<'a>(path: &'a Path, action: &'static str) -> impl FnOnce(io::Error) -> FileError + 'a {
    move |error| FileError::Io {
        path: path.to_path_buf(),
        action,
        error,
    }
}

/// What `lock` found at the start of the file.
enum Found {
    /// An empty file, or a header cut short by a crash.
    New,
    /// A header; `header_end` is the offset just past its `\n`.
    Existing { header: Header, header_end: u64 },
}

/// A change file, locked against other slip-stream processes for as long as
/// this value lives.
pub struct JsonlFile {
    path: PathBuf,
    out: BufWriter<File>,
    found: Found,
    /// The last marker written or recovered.
    last: Option<Position>,
    /// Lines being encoded; kept to reuse its memory.
    line: Vec<u8>,
}

impl JsonlFile {
    /// Opens or creates the file at `path`, locks it, and reads its header. A
    /// file that does not start with a header slip-stream wrote is left alone.
    pub fn lock(path: &Path) -> Result<JsonlFile, FileError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(io_error(path, "open"))?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(FileError::Locked {
                    path: path.to_path_buf(),
                });
            }
            Err(TryLockError::Error(error)) => return Err(io_error(path, "open")(error)),
        }
        let not_ours = || FileError::NotOurs {
            path: path.to_path_buf(),
        };
        let mut first = Vec::new();
        BufReader::new(&file)
            .read_until(b'\n', &mut first)
            .map_err(io_error(path, "read"))?;
        let found = match first.strip_suffix(b"\n") {
            Some(line) => Found::Existing {
                header: parse_header(line).ok_or_else(not_ours)?,
                header_end: first.len() as u64,
            },
            None if first.is_empty() || first.starts_with(HEADER_START) => Found::New,
            None => return Err(not_ours()),
        };
        Ok(JsonlFile {
            path: path.to_path_buf(),
            out: BufWriter::new(file),
            found,
            last: None,
            line: Vec::new(),
        })
    }

    /// Starts the file over with `identity`'s header, durably.
    fn create(&mut self, identity: &StreamIdentity) -> Result<Option<Position>, FileError> {
        let path = &self.path;
        let file = self.out.get_mut();
        let mut header = Vec::new();
        write_header(identity, &mut header);
        file.set_len(0).map_err(io_error(path, "write"))?;
        file.seek(SeekFrom::Start(0))
            .map_err(io_error(path, "write"))?;
        file.write_all(&header).map_err(io_error(path, "write"))?;
        file.sync_data().map_err(io_error(path, "flush"))?;
        // The file's entry in its folder must last too.
        File::open(folder(path))
            .and_then(|folder| folder.sync_all())
            .map_err(io_error(path, "flush"))?;
        self.last = None;
        Ok(None)
    }

    fn append(&mut self) -> Result<(), FileError> {
        self.out
            .write_all(&self.line)
            .map_err(io_error(&self.path, "write"))
    }
}

/// The folder holding `path`, to sync after creating the file.
fn folder(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// The first name the file and the source disagree on: the name, the file's
/// value, and the source's.
fn other_name(
    file: &[(String, String)],
    source: &[(&'static str, String)],
) -> Option<(String, String, String)> {
    let in_file = |name: &str| file.iter().find(|(n, _)| n == name).map(|(_, v)| v);
    let in_source = |name: &str| source.iter().find(|(n, _)| *n == name).map(|(_, v)| v);
    let mut names = source
        .iter()
        .map(|(n, _)| *n)
        .chain(file.iter().map(|(n, _)| n.as_str()));
    names.find_map(|name| {
        let (file_value, source_value) = (in_file(name), in_source(name));
        (file_value != source_value).then(|| {
            let value = |v: Option<&String>| v.map_or(NO_VALUE, String::as_str).to_string();
            (name.to_string(), value(file_value), value(source_value))
        })
    })
}

impl Destination for JsonlFile {
    type Error = FileError;

    fn open(&mut self, identity: &StreamIdentity) -> Result<Option<Position>, FileError> {
        let (header, header_end) = match &self.found {
            Found::New => return self.create(identity),
            Found::Existing { header, header_end } => (header, *header_end),
        };
        let path = &self.path;
        if let Some((field, file_value, source_value)) = other_name(&header.names, &identity.names)
        {
            return Err(FileError::OtherStream {
                path: path.clone(),
                field,
                file_value,
                source_value,
            });
        }
        if header.timeline != identity.timeline {
            return Err(FileError::Timeline {
                path: path.clone(),
                file: header.timeline,
                source: identity.timeline,
            });
        }
        let confirmed = identity.confirmed;
        let file = self.out.get_mut();
        let len = file.metadata().map_err(io_error(path, "read"))?.len();
        let recovery = match recover(file, len, header_end, header, confirmed)
            .map_err(io_error(path, "read"))?
        {
            Ok(recovery) => recovery,
            Err(Fault::SlotPastFile { last }) => {
                return Err(FileError::SlotPastFile {
                    path: path.clone(),
                    confirmed,
                    last,
                });
            }
            Err(Fault::SlotReplaced) => {
                return Err(FileError::SlotReplaced {
                    path: path.clone(),
                    confirmed,
                });
            }
        };
        if recovery.cut < len {
            file.set_len(recovery.cut)
                .map_err(io_error(path, "write"))?;
        }
        // Always, even with nothing cut: recovery read the file through the page
        // cache, and the position returned may be confirmed to the source at
        // once, so the markers up to it must be on disk first. Syncing after
        // the cut also makes the cut durable before anything is appended.
        file.sync_data().map_err(io_error(path, "flush"))?;
        file.seek(SeekFrom::End(0))
            .map_err(io_error(path, "write"))?;
        self.last = recovery.position;
        Ok(recovery.position)
    }

    fn changes(&mut self, batch: &ChangeBatch) -> Result<(), FileError> {
        self.line.clear();
        for row in 0..batch.num_rows() {
            write_change(batch, row, &mut self.line);
        }
        self.append()
    }

    fn truncate(&mut self, table: &TableName) -> Result<(), FileError> {
        self.line.clear();
        write_truncate(table, &mut self.line);
        self.append()
    }

    fn commit(&mut self, end: Position, committed_at: SystemTime) -> Result<(), FileError> {
        self.line.clear();
        write_commit(end, committed_at, &mut self.line);
        self.append()?;
        self.last = Some(end);
        Ok(())
    }

    fn progress(&mut self, position: Position) -> Result<(), FileError> {
        self.line.clear();
        write_progress(position, &mut self.line);
        self.append()?;
        self.last = Some(position);
        Ok(())
    }

    fn flush(&mut self) -> Result<Option<Position>, FileError> {
        self.out.flush().map_err(io_error(&self.path, "flush"))?;
        self.out
            .get_ref()
            .sync_data()
            .map_err(io_error(&self.path, "flush"))?;
        Ok(self.last)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};

    fn identity(table: &str, timeline: u32, confirmed: u64) -> StreamIdentity {
        StreamIdentity {
            names: vec![
                ("system_id", "7381234567890123456".to_string()),
                ("database", "app".to_string()),
                ("table", table.to_string()),
                ("slot", "slip_stream_app".to_string()),
            ],
            timeline,
            confirmed: Position(confirmed),
        }
    }

    fn orders() -> TableName {
        TableName::parse("public.orders").unwrap()
    }

    fn batch() -> ChangeBatch {
        let cols = [
            ColumnSpec {
                name: "id".to_string(),
                kind: ValueKind::Int64,
            },
            ColumnSpec {
                name: "total".to_string(),
                kind: ValueKind::Text,
            },
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(Op::Upsert, &[ValueRef::Int(42), ValueRef::Text("129.50")]);
        b.push(Op::Delete, &[ValueRef::Int(17), ValueRef::Null]);
        b.finish(&orders())
    }

    fn at() -> SystemTime {
        UNIX_EPOCH + Duration::from_micros(1_796_824_991_204_517)
    }

    fn header(identity: &StreamIdentity) -> Vec<u8> {
        let mut out = Vec::new();
        write_header(identity, &mut out);
        out
    }

    fn commit(end: u64) -> Vec<u8> {
        let mut out = Vec::new();
        write_commit(Position(end), at(), &mut out);
        out
    }

    fn changes() -> Vec<u8> {
        let batch = batch();
        let mut out = Vec::new();
        for row in 0..batch.num_rows() {
            write_change(&batch, row, &mut out);
        }
        out
    }

    fn dir() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn a_new_file_gets_a_durable_header() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let id = identity("public.orders", 1, 0x16B0000);
        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(file.open(&id).unwrap(), None);
        assert_eq!(fs::read(&path).unwrap(), header(&id));
        assert_eq!(file.flush().unwrap(), None);
    }

    #[test]
    fn the_folder_synced_for_a_bare_file_name_is_the_current_one() {
        assert_eq!(folder(Path::new("changes.jsonl")), Path::new("."));
        assert_eq!(folder(Path::new("out/changes.jsonl")), Path::new("out"));
        assert_eq!(folder(Path::new("/var/changes.jsonl")), Path::new("/var"));
    }

    #[test]
    fn a_file_that_is_not_ours_is_f1_and_untouched() {
        let dir = dir();
        let path = dir.path().join("notes.txt");
        for bytes in [
            &b"hello\n"[..],
            b"hello",
            b"{\"table\":\"public.orders\",\"op\":\"truncate\"}\n",
            b"{\"slip_stream\":\"changes\",\"version\":2,\"timeline\":1,\"slot_start\":\"0/5\"}\n",
            b"\n{\"slip_stream\":",
        ] {
            fs::write(&path, bytes).unwrap();
            let error = JsonlFile::lock(&path).err().unwrap();
            assert!(matches!(error, FileError::NotOurs { .. }), "{error:?}");
            assert_eq!(
                error.to_string(),
                format!(
                    "{} is not a slip-stream change file; slip-stream will not write to it",
                    path.display()
                )
            );
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn a_cut_short_header_counts_as_new() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        fs::write(&path, b"{\"slip_stream\":\"cha").unwrap();
        let id = identity("public.orders", 1, 0x5);
        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(file.open(&id).unwrap(), None);
        assert_eq!(fs::read(&path).unwrap(), header(&id));
    }

    #[test]
    fn a_second_lock_is_f3() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let first = JsonlFile::lock(&path).unwrap();
        let error = JsonlFile::lock(&path).err().unwrap();
        assert!(matches!(error, FileError::Locked { .. }), "{error:?}");
        assert_eq!(
            error.to_string(),
            format!(
                "{} is in use by another slip-stream process",
                path.display()
            )
        );
        drop(first);
        JsonlFile::lock(&path).unwrap();
    }

    #[test]
    fn a_file_that_cannot_be_opened_is_f5() {
        let dir = dir();
        let path = dir.path().join("missing").join("changes.jsonl");
        let error = JsonlFile::lock(&path).err().unwrap();
        let FileError::Io { action, .. } = &error else {
            panic!("{error:?}");
        };
        assert_eq!(*action, "open");
        assert!(
            error
                .to_string()
                .starts_with(&format!("cannot open {}: ", path.display())),
            "{error}"
        );
    }

    #[test]
    fn another_table_or_slot_is_f2() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let mut written = header(&identity("public.a", 1, 0x5));
        written.extend(commit(0x10));
        fs::write(&path, &written).unwrap();

        let error = JsonlFile::lock(&path)
            .unwrap()
            .open(&identity("public.b", 1, 0x10))
            .err()
            .unwrap();
        assert!(matches!(error, FileError::OtherStream { .. }), "{error:?}");
        assert_eq!(
            error.to_string(),
            format!(
                "{} was written for table public.a, but the source has table public.b",
                path.display()
            )
        );
        assert_eq!(fs::read(&path).unwrap(), written);

        let mut other_slot = identity("public.a", 1, 0x10);
        other_slot.names[3].1 = "other_slot".to_string();
        let error = JsonlFile::lock(&path)
            .unwrap()
            .open(&other_slot)
            .err()
            .unwrap();
        assert_eq!(
            error.to_string(),
            format!(
                "{} was written for slot slip_stream_app, but the source has slot other_slot",
                path.display()
            )
        );
        assert_eq!(fs::read(&path).unwrap(), written);
    }

    #[test]
    fn another_timeline_is_f7() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let mut written = header(&identity("public.orders", 1, 0x5));
        written.extend(commit(0x10));
        fs::write(&path, &written).unwrap();

        let error = JsonlFile::lock(&path)
            .unwrap()
            .open(&identity("public.orders", 2, 0x10))
            .err()
            .unwrap();
        assert!(
            matches!(
                error,
                FileError::Timeline {
                    file: 1,
                    source: 2,
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "the source is on timeline 2, but {} was written on timeline 1: the source failed over or was restored, and the file may hold changes the source no longer has. Start over with a new slot and a new change file.",
                path.display()
            )
        );
        assert_eq!(fs::read(&path).unwrap(), written);
    }

    #[test]
    fn writes_are_appended_and_flush_returns_the_last_marker() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let id = identity("public.orders", 1, 0x5);
        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(file.open(&id).unwrap(), None);
        file.changes(&batch()).unwrap();
        assert_eq!(file.flush().unwrap(), None);
        file.truncate(&orders()).unwrap();
        file.commit(Position(0x10), at()).unwrap();
        file.progress(Position(0x20)).unwrap();
        assert_eq!(file.flush().unwrap(), Some(Position(0x20)));
        // Nothing new since: still the last marker.
        assert_eq!(file.flush().unwrap(), Some(Position(0x20)));

        let mut expected = header(&id);
        expected.extend(changes());
        write_truncate(&orders(), &mut expected);
        expected.extend(commit(0x10));
        write_progress(Position(0x20), &mut expected);
        assert_eq!(fs::read(&path).unwrap(), expected);
        drop(file);

        // The slot confirmed 0/10 before the stop: the file is ahead of it.
        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(
            file.open(&identity("public.orders", 1, 0x10)).unwrap(),
            Some(Position(0x20))
        );
        assert_eq!(file.flush().unwrap(), Some(Position(0x20)));
        file.commit(Position(0x30), at()).unwrap();
        assert_eq!(file.flush().unwrap(), Some(Position(0x30)));
        expected.extend(commit(0x30));
        assert_eq!(fs::read(&path).unwrap(), expected);
    }

    #[test]
    fn the_unfinished_tail_is_cut_before_appending() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let id = identity("public.orders", 1, 0x5);
        let mut kept = header(&id);
        kept.extend(changes());
        kept.extend(commit(0x10));
        let mut written = kept.clone();
        written.extend(changes());
        written.extend(b"{\"table\":\"public.ord");
        fs::write(&path, &written).unwrap();

        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(
            file.open(&identity("public.orders", 1, 0x10)).unwrap(),
            Some(Position(0x10))
        );
        assert_eq!(fs::read(&path).unwrap(), kept);
        file.changes(&batch()).unwrap();
        file.commit(Position(0x20), at()).unwrap();
        assert_eq!(file.flush().unwrap(), Some(Position(0x20)));
        kept.extend(changes());
        kept.extend(commit(0x20));
        assert_eq!(fs::read(&path).unwrap(), kept);
    }

    #[test]
    fn faults_leave_the_file_unchanged() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let mut written = header(&identity("public.orders", 1, 0x5));
        written.extend(commit(0x10));
        written.extend(changes());
        written.extend(commit(0x30));
        written.extend(changes());
        written.extend(b"{\"tab");
        fs::write(&path, &written).unwrap();
        let open = |confirmed| {
            JsonlFile::lock(&path)
                .unwrap()
                .open(&identity("public.orders", 1, confirmed))
                .err()
                .unwrap()
        };

        let error = open(0x40);
        assert!(
            matches!(
                error,
                FileError::SlotPastFile {
                    confirmed: Position(0x40),
                    last: Position(0x30),
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "the source has confirmed position 0/40, past the end of {} at 0/30; the changes in between are missing from the file",
                path.display()
            )
        );
        assert_eq!(fs::read(&path).unwrap(), written);

        for confirmed in [0x20, 0x1] {
            let error = open(confirmed);
            assert!(matches!(error, FileError::SlotReplaced { .. }), "{error:?}");
            assert_eq!(
                error.to_string(),
                format!(
                    "the source's confirmed position {} is behind {} but is not a position the file recorded, so the slot was probably replaced, for example after a restore; continuing would skip changes. Start a new change file.",
                    Position(confirmed),
                    path.display()
                )
            );
            assert_eq!(fs::read(&path).unwrap(), written);
        }
    }

    #[test]
    fn io_errors_name_the_action_and_the_path() {
        let error = FileError::Io {
            path: PathBuf::from("changes.jsonl"),
            action: "flush",
            error: io::Error::other("disk full"),
        };
        assert_eq!(error.to_string(), "cannot flush changes.jsonl: disk full");
        fn travels<E: std::error::Error + Send + Sync + 'static>(_: &E) {}
        travels(&error);
    }
}
