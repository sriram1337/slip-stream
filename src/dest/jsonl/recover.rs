//! Recovering the change file's tail at startup: where the slot's confirmed
//! position sits in the file, and where to cut what a crash left behind.

use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};

use super::lines::{Header, Line, parse_line};
use crate::position::Position;

/// The backward scan gives up after this many markers above the slot's
/// confirmed position: a matching slot is never that far behind.
pub const MAX_MARKERS_ABOVE_CONFIRMED: usize = 1_000_000;

/// How much the backward scan reads at a time.
const CHUNK: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Recovery {
    /// Where the file ends once its unfinished tail is cut: just past its last
    /// marker kept, or the header's end when it keeps none.
    pub cut: u64,
    /// The last marker kept, or `None` when the file keeps none.
    pub position: Option<Position>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// F4: the slot is past `last`, the file's last marker (or its `slot_start`).
    SlotPastFile { last: Position },
    /// F6: the slot is at a position the file never recorded.
    SlotReplaced,
}

/// Finds where `confirmed`, the slot's position, sits in the file and where to
/// cut it. `len` is the file's length and `header_end` the offset just past
/// the header's `\n`. Reads from `header_end` on, never before.
pub fn recover(
    file: &mut (impl Read + Seek),
    len: u64,
    header_end: u64,
    header: &Header,
    confirmed: Position,
) -> Result<Result<Recovery, Fault>, io::Error> {
    recover_with(
        file,
        len,
        header_end,
        header,
        confirmed,
        MAX_MARKERS_ABOVE_CONFIRMED,
        CHUNK,
    )
}

fn recover_with(
    file: &mut (impl Read + Seek),
    len: u64,
    header_end: u64,
    header: &Header,
    confirmed: Position,
    max_markers: usize,
    chunk: usize,
) -> Result<Result<Recovery, Fault>, io::Error> {
    let anchor = match scan_back(file, len, header_end, confirmed, max_markers, chunk)? {
        Back::Anchor(anchor) => Some(anchor),
        Back::NoAnchor => None,
        Back::TooMany => return Ok(Err(Fault::SlotReplaced)),
    };
    let start = anchor.map_or(header_end, |a| a.end);
    let last = scan_forward(file, start, len)?.or(anchor);
    let recovery = Recovery {
        cut: last.map_or(header_end, |m| m.end),
        position: last.map(|m| m.position),
    };
    let matched = match anchor {
        Some(anchor) => anchor.position == confirmed,
        None => confirmed == header.slot_start,
    };
    if matched {
        return Ok(Ok(recovery));
    }
    let last = recovery.position.unwrap_or(header.slot_start);
    Ok(Err(if confirmed > last {
        Fault::SlotPastFile { last }
    } else {
        Fault::SlotReplaced
    }))
}

/// A marker line: its position, and the offset just past its `\n`.
#[derive(Clone, Copy)]
struct Marker {
    position: Position,
    end: u64,
}

fn marker(line: &[u8]) -> Option<Position> {
    match parse_line(line)? {
        Line::Commit(position) | Line::Progress(position) => Some(position),
        Line::Change => None,
    }
}

enum Back {
    /// The last marker at or below the slot's position.
    Anchor(Marker),
    NoAnchor,
    /// More than the cap of markers above the slot's position.
    TooMany,
}

/// Reads lines backward from `len` to `header_end`, `chunk` bytes at a time,
/// until a marker at or below `confirmed`. Lines that are not markers, or do not
/// parse, are passed over. A last line without its `\n` was cut short before
/// it was ever flushed, so it is passed over too, as the forward pass would.
fn scan_back(
    file: &mut (impl Read + Seek),
    len: u64,
    header_end: u64,
    confirmed: Position,
    max_markers: usize,
    chunk: usize,
) -> io::Result<Back> {
    let mut above = 0;
    // What the line ending at `end` settles: the anchor, too many markers
    // above the slot, or nothing yet.
    let mut examine = |line: &[u8], end: u64| match marker(line.strip_suffix(b"\n")?) {
        Some(position) if position <= confirmed => Some(Back::Anchor(Marker { position, end })),
        Some(_) => {
            above += 1;
            (above > max_markers).then_some(Back::TooMany)
        }
        None => None,
    };
    let mut buf = vec![0; chunk];
    // Bytes from `read_from` on have been read; the line being put together
    // ends at `line_end`, and its bytes read so far are in `later`, the last
    // piece of the file first.
    let mut read_from = len;
    let mut line_end = len;
    let mut later: Vec<Vec<u8>> = Vec::new();
    let mut joined = Vec::new();
    while read_from > header_end {
        let start = read_from.saturating_sub(chunk as u64).max(header_end);
        let size = (read_from - start) as usize;
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut buf[..size])?;
        let data = &buf[..size];
        // `data[..unassigned]` is not yet part of a line; `data[..unsearched]`
        // has not been searched for a `\n`.
        let mut unassigned = data.len();
        let mut unsearched = data.len();
        while let Some(newline) = data[..unsearched].iter().rposition(|&b| b == b'\n') {
            let line_start = start + newline as u64 + 1;
            if line_start < line_end {
                let line = join(&data[newline + 1..unassigned], &mut later, &mut joined);
                if let Some(found) = examine(line, line_end) {
                    return Ok(found);
                }
            }
            // The `\n` ends the line before.
            line_end = line_start;
            unassigned = newline + 1;
            unsearched = newline;
        }
        if unassigned > 0 {
            later.push(data[..unassigned].to_vec());
        }
        read_from = start;
    }
    if header_end < line_end
        && let Some(found) = examine(join(&[], &mut later, &mut joined), line_end)
    {
        return Ok(found);
    }
    Ok(Back::NoAnchor)
}

/// `first` followed by the pieces in `later`, which hold the file's bytes last
/// first. Empties `later`.
fn join<'a>(first: &'a [u8], later: &mut Vec<Vec<u8>>, joined: &'a mut Vec<u8>) -> &'a [u8] {
    if later.is_empty() {
        return first;
    }
    joined.clear();
    joined.extend_from_slice(first);
    for piece in later.drain(..).rev() {
        joined.extend_from_slice(&piece);
    }
    joined
}

/// The last marker among the lines from `start`, stopping at the first line
/// that is not complete or does not parse.
fn scan_forward(file: &mut (impl Read + Seek), start: u64, len: u64) -> io::Result<Option<Marker>> {
    file.seek(SeekFrom::Start(start))?;
    let mut lines = BufReader::with_capacity(CHUNK, (&mut *file).take(len - start));
    let mut line = Vec::new();
    let mut end = start;
    let mut last = None;
    loop {
        line.clear();
        let n = lines.read_until(b'\n', &mut line)?;
        let Some(content) = line.strip_suffix(b"\n") else {
            return Ok(last);
        };
        let Some(kind) = parse_line(content) else {
            return Ok(last);
        };
        end += n as u64;
        if let Line::Commit(position) | Line::Progress(position) = kind {
            last = Some(Marker { position, end });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;
    use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::dest::jsonl::lines::{
        parse_header, write_change, write_commit, write_header, write_progress, write_truncate,
    };
    use crate::source::StreamIdentity;

    fn batch(value: &str) -> ChangeBatch {
        let cols = [
            ColumnSpec {
                name: "id".to_string(),
                kind: ValueKind::Int64,
            },
            ColumnSpec {
                name: "note".to_string(),
                kind: ValueKind::Text,
            },
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(Op::Upsert, &[ValueRef::Int(42), ValueRef::Text(value)]);
        b.finish(&TableName::parse("public.orders").unwrap())
    }

    /// A change file in memory, built line by line with Task 8's writers.
    struct File {
        bytes: Vec<u8>,
        header: Header,
        header_end: u64,
    }

    fn file(slot_start: u64) -> File {
        let identity = StreamIdentity {
            names: vec![
                ("system_id", "7381234567890123456".to_string()),
                ("table", "public.orders".to_string()),
            ],
            timeline: 1,
            confirmed: Position(slot_start),
        };
        let mut bytes = Vec::new();
        write_header(&identity, &mut bytes);
        let header = parse_header(&bytes[..bytes.len() - 1]).unwrap();
        let header_end = bytes.len() as u64;
        File {
            bytes,
            header,
            header_end,
        }
    }

    impl File {
        fn commit(&mut self, end: u64) -> &mut Self {
            let at = UNIX_EPOCH + Duration::from_micros(1_796_824_991_204_517);
            write_commit(Position(end), at, &mut self.bytes);
            self
        }

        fn progress(&mut self, position: u64) -> &mut Self {
            write_progress(Position(position), &mut self.bytes);
            self
        }

        fn change(&mut self) -> &mut Self {
            write_change(&batch("129.50"), 0, &mut self.bytes);
            self
        }

        fn raw(&mut self, bytes: &[u8]) -> &mut Self {
            self.bytes.extend_from_slice(bytes);
            self
        }

        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn recover(&self, confirmed: u64) -> Result<Recovery, Fault> {
            let mut cursor = Cursor::new(self.bytes.as_slice());
            recover(
                &mut cursor,
                self.len(),
                self.header_end,
                &self.header,
                Position(confirmed),
            )
            .unwrap()
        }

        fn recover_with(
            &self,
            confirmed: u64,
            max_markers: usize,
            chunk: usize,
        ) -> Result<Recovery, Fault> {
            let mut cursor = Cursor::new(self.bytes.as_slice());
            recover_with(
                &mut cursor,
                self.len(),
                self.header_end,
                &self.header,
                Position(confirmed),
                max_markers,
                chunk,
            )
            .unwrap()
        }
    }

    fn kept(cut: u64, position: u64) -> Result<Recovery, Fault> {
        Ok(Recovery {
            cut,
            position: Some(Position(position)),
        })
    }

    #[test]
    fn a_clean_file_whose_last_marker_is_confirmed_resumes_there() {
        let mut f = file(0x5);
        f.change().commit(0x10).change().commit(0x20).progress(0x30);
        assert_eq!(f.recover(0x30), kept(f.len(), 0x30));
    }

    #[test]
    fn a_file_ahead_of_the_slot_resumes_at_its_last_marker() {
        let mut f = file(0x5);
        f.change()
            .commit(0x10)
            .change()
            .commit(0x20)
            .change()
            .commit(0x30);
        assert_eq!(f.recover(0x20), kept(f.len(), 0x30));
    }

    #[test]
    fn a_partial_transaction_and_a_partial_line_are_cut() {
        let mut f = file(0x5);
        f.commit(0x10).change().commit(0x20).change().commit(0x30);
        let cut = f.len();
        f.change().change().raw(b"{\"tab");
        // The slot at the last marker, and behind it.
        assert_eq!(f.recover(0x30), kept(cut, 0x30));
        assert_eq!(f.recover(0x20), kept(cut, 0x30));
    }

    #[test]
    fn damage_after_the_last_flush_is_cut_back_to_a_marker() {
        let mut f = file(0x5);
        f.commit(0x10).change().commit(0x20).change().commit(0x30);
        let cut = f.len();
        f.change().raw(b"\0\0\0\n").commit(0x40);
        assert_eq!(f.recover(0x30), kept(cut, 0x30));
        // The marker after the damage is above the slot, so it does not anchor
        // the scan, and the forward pass stops at the damage.
        assert_eq!(f.recover(0x20), kept(cut, 0x30));
    }

    #[test]
    fn a_long_partial_transaction_is_cut_without_a_byte_cap() {
        let mut f = file(0x5);
        f.change().commit(0x10);
        let cut = f.len();
        // The cheapest change line to parse, 200,000 times: about 8 MB, far
        // past the 64 KiB chunks the backward scan reads.
        let mut line = Vec::new();
        write_truncate(&TableName::parse("t").unwrap(), &mut line);
        f.bytes.reserve(line.len() * 200_000);
        for _ in 0..200_000 {
            f.raw(&line);
        }
        assert_eq!(f.recover(0x10), kept(cut, 0x10));
    }

    #[test]
    fn a_never_confirmed_slot_matches_slot_start() {
        let mut f = file(0x5);
        f.change().commit(0x10).change().commit(0x20);
        let cut = f.len();
        f.change();
        assert_eq!(f.recover(0x5), kept(cut, 0x20));
    }

    #[test]
    fn a_header_only_file_resumes_with_no_position() {
        let f = file(0x5);
        let none = Ok(Recovery {
            cut: f.header_end,
            position: None,
        });
        assert_eq!(f.recover(0x5), none);
        // A transaction cut short before its first marker is cut back to the header.
        let mut f = file(0x5);
        f.change().change().raw(b"{\"table\":\"public.or");
        assert_eq!(f.recover(0x5), none);
    }

    #[test]
    fn a_slot_past_the_last_marker_is_f4() {
        let mut f = file(0x5);
        f.commit(0x10)
            .change()
            .commit(0x20)
            .change()
            .commit(0x30)
            .change();
        assert_eq!(
            f.recover(0x40),
            Err(Fault::SlotPastFile {
                last: Position(0x30)
            })
        );
    }

    #[test]
    fn a_slot_past_slot_start_with_no_markers_is_f4() {
        let past = Err(Fault::SlotPastFile {
            last: Position(0x5),
        });
        let mut f = file(0x5);
        assert_eq!(f.recover(0x10), past);
        f.change().change();
        assert_eq!(f.recover(0x10), past);
    }

    #[test]
    fn a_slot_between_markers_is_f6() {
        let mut f = file(0x5);
        f.change().commit(0x10).change().commit(0x30);
        assert_eq!(f.recover(0x20), Err(Fault::SlotReplaced));
    }

    #[test]
    fn a_slot_below_slot_start_is_f6() {
        let f = file(0x10);
        assert_eq!(f.recover(0x5), Err(Fault::SlotReplaced));
        let mut f = file(0x10);
        f.change().commit(0x20).change().commit(0x30);
        assert_eq!(f.recover(0x5), Err(Fault::SlotReplaced));
    }

    #[test]
    fn too_many_markers_above_the_slot_is_f6() {
        let mut f = file(0x5);
        f.commit(0x10).commit(0x20).commit(0x30).progress(0x40);
        // Three markers above 0/10 are within a cap of three; four above 0/5 are not.
        assert_eq!(f.recover_with(0x10, 3, CHUNK), kept(f.len(), 0x40));
        assert_eq!(f.recover_with(0x5, 3, CHUNK), Err(Fault::SlotReplaced));
        assert_eq!(f.recover_with(0x5, 4, CHUNK), kept(f.len(), 0x40));
        assert_eq!(MAX_MARKERS_ABOVE_CONFIRMED, 1_000_000);
    }

    #[test]
    fn lines_across_chunk_boundaries_are_read_whole() {
        let mut f = file(0x5);
        f.change().commit(0x10).change().progress(0x20).commit(0x30);
        let cut = f.len();
        f.change()
            .raw(b"\n\0\n")
            .commit(0x40)
            .raw(b"{\"commit\":\"0/50\"");
        for chunk in [1, 2, 3, 5, 8, 13, 64, 100, 1000, CHUNK] {
            assert_eq!(f.recover_with(0x10, 10, chunk), kept(cut, 0x30), "{chunk}");
            assert_eq!(f.recover_with(0x30, 10, chunk), kept(cut, 0x30), "{chunk}");
            assert_eq!(f.recover_with(0x5, 10, chunk), kept(cut, 0x30), "{chunk}");
            assert_eq!(
                f.recover_with(0x25, 10, chunk),
                Err(Fault::SlotReplaced),
                "{chunk}"
            );
            // 0/40 anchors the scan, and nothing after it is complete.
            assert_eq!(
                f.recover_with(0x50, 10, chunk),
                Err(Fault::SlotPastFile {
                    last: Position(0x40)
                }),
                "{chunk}"
            );
        }
    }

    #[test]
    fn lines_longer_than_a_chunk_are_read_whole() {
        let long = "x".repeat(3 * CHUNK / 2);
        let mut long_line = Vec::new();
        write_change(&batch(&long), 0, &mut long_line);
        let mut f = file(0x5);
        f.raw(&long_line).commit(0x10).raw(&long_line).commit(0x20);
        let cut = f.len();
        f.raw(&long_line).raw(&long_line[..long_line.len() - 1]);
        assert_eq!(f.recover(0x10), kept(cut, 0x20));
        assert_eq!(f.recover(0x20), kept(cut, 0x20));
        assert_eq!(f.recover(0x5), kept(cut, 0x20));
        assert_eq!(f.recover(0x15), Err(Fault::SlotReplaced));
    }

    #[test]
    fn a_marker_cut_short_before_its_newline_is_not_kept() {
        let mut f = file(0x5);
        f.change().commit(0x10);
        let cut = f.len();
        f.change().commit(0x20);
        f.bytes.pop();
        assert_eq!(f.recover(0x10), kept(cut, 0x10));
        // The marker without its `\n` was never flushed, so a slot at it does
        // not match the file.
        assert_eq!(
            f.recover(0x20),
            Err(Fault::SlotPastFile {
                last: Position(0x10)
            })
        );
    }
}
