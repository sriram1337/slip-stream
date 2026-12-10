//! Encoding and parsing of the change file's lines. Pure: no files, no Postgres.

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::change::{ChangeBatch, Op, ValueRef};
use crate::config::TableName;
use crate::position::Position;
use crate::source::StreamIdentity;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub names: Vec<(String, String)>,
    pub timeline: u32,
    pub slot_start: Position,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Line {
    Change,
    Commit(Position),
    Progress(Position),
}

fn string(s: &str, out: &mut Vec<u8>) {
    // Writing into a Vec cannot fail.
    let _ = serde_json::to_writer(&mut *out, s);
}

fn value(v: ValueRef<'_>, out: &mut Vec<u8>) {
    match v {
        ValueRef::Null => out.extend_from_slice(b"null"),
        ValueRef::Int(n) => out.extend_from_slice(n.to_string().as_bytes()),
        ValueRef::Bool(true) => out.extend_from_slice(b"true"),
        ValueRef::Bool(false) => out.extend_from_slice(b"false"),
        ValueRef::Text(t) => string(t, out),
    }
}

fn table_prefix(table: &TableName, op: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(b"{\"table\":");
    string(&table.to_string(), out);
    out.extend_from_slice(b",\"op\":\"");
    out.extend_from_slice(op.as_bytes());
    out.push(b'"');
}

pub fn write_change(batch: &ChangeBatch, row: usize, out: &mut Vec<u8>) {
    let upsert = batch.op(row) == Op::Upsert;
    table_prefix(&batch.table, if upsert { "upsert" } else { "delete" }, out);
    let columns = batch.columns();
    out.extend_from_slice(b",\"key\":{");
    for (i, column) in batch.key().into_iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        string(columns[column], out);
        out.push(b':');
        value(batch.value(column, row), out);
    }
    out.push(b'}');
    if upsert {
        out.extend_from_slice(b",\"row\":{");
        for (column, name) in columns.iter().enumerate() {
            if column > 0 {
                out.push(b',');
            }
            string(name, out);
            out.push(b':');
            value(batch.value(column, row), out);
        }
        out.push(b'}');
    }
    out.extend_from_slice(b"}\n");
}

pub fn write_truncate(table: &TableName, out: &mut Vec<u8>) {
    table_prefix(table, "truncate", out);
    out.extend_from_slice(b"}\n");
}

pub fn write_commit(end: Position, committed_at: SystemTime, out: &mut Vec<u8>) {
    out.extend_from_slice(format!("{{\"commit\":\"{end}\",\"committed_at\":\"").as_bytes());
    out.extend_from_slice(rfc3339_micros(committed_at).as_bytes());
    out.extend_from_slice(b"\"}\n");
}

pub fn write_progress(position: Position, out: &mut Vec<u8>) {
    out.extend_from_slice(format!("{{\"progress\":\"{position}\"}}\n").as_bytes());
}

fn name_field(name: &str, v: &str, out: &mut Vec<u8>) {
    string(name, out);
    out.push(b':');
    string(v, out);
}

pub fn write_header(identity: &StreamIdentity, out: &mut Vec<u8>) {
    out.extend_from_slice(b"{\"slip_stream\":\"changes\",\"version\":1,");
    let mut names = identity.names.iter();
    if let Some((name, v)) = names.next() {
        name_field(name, v, out);
        out.push(b',');
    }
    out.extend_from_slice(format!("\"timeline\":{},", identity.timeline).as_bytes());
    for (name, v) in names {
        name_field(name, v, out);
        out.push(b',');
    }
    out.extend_from_slice(format!("\"slot_start\":\"{}\"}}\n", identity.confirmed).as_bytes());
}

/// The members of a JSON object in file order, which `serde_json::Map` does not
/// keep. `None` unless `line` is one valid JSON object.
fn members(line: &[u8]) -> Option<Vec<(String, Value)>> {
    // Validates the whole line first, so the scan below can trust the syntax.
    if !matches!(
        serde_json::from_slice::<Value>(line).ok()?,
        Value::Object(_)
    ) {
        return None;
    }
    fn skip(rest: &[u8], past: &[u8]) -> usize {
        rest.iter()
            .position(|b| !b.is_ascii_whitespace() && !past.contains(b))
            .unwrap_or(rest.len())
    }
    fn next(rest: &[u8]) -> Option<(Value, usize)> {
        let mut it = serde_json::Deserializer::from_slice(rest).into_iter::<Value>();
        let v = it.next()?.ok()?;
        Some((v, it.byte_offset()))
    }
    let mut rest = &line[skip(line, b"{")..];
    let mut out = Vec::new();
    while rest.first() == Some(&b'"') {
        let (Value::String(key), n) = next(rest)? else {
            return None;
        };
        rest = &rest[n..];
        rest = &rest[skip(rest, b":")..];
        let (v, n) = next(rest)?;
        rest = &rest[n..];
        rest = &rest[skip(rest, b",")..];
        out.push((key, v));
    }
    Some(out)
}

pub fn parse_header(line: &[u8]) -> Option<Header> {
    let members = members(line)?;
    let mut marker = false;
    let mut version = false;
    let mut timeline = None;
    let mut slot_start = None;
    let mut names = Vec::new();
    for (key, v) in members {
        match (key.as_str(), v) {
            ("slip_stream", Value::String(s)) => marker = s == "changes",
            ("version", v) => version = v.as_u64() == Some(1),
            ("timeline", v) => timeline = Some(u32::try_from(v.as_u64()?).ok()?),
            ("slot_start", Value::String(s)) => slot_start = Some(s.parse().ok()?),
            (_, Value::String(s)) => names.push((key, s)),
            _ => {}
        }
    }
    if !(marker && version) {
        return None;
    }
    Some(Header {
        names,
        timeline: timeline?,
        slot_start: slot_start?,
    })
}

pub fn parse_line(line: &[u8]) -> Option<Line> {
    let Value::Object(map) = serde_json::from_slice(line).ok()? else {
        return None;
    };
    let position = |key: &str| map.get(key)?.as_str()?.parse::<Position>().ok();
    if map.contains_key("commit") {
        return position("commit").map(Line::Commit);
    }
    if map.contains_key("progress") {
        return position("progress").map(Line::Progress);
    }
    (map.get("table")?.is_string() && map.get("op")?.is_string()).then_some(Line::Change)
}

/// UTC, microsecond precision, from Unix microseconds (days-to-civil).
pub fn rfc3339_micros(t: SystemTime) -> String {
    let micros: i128 = match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_micros() as i128,
        Err(e) => -(e.duration().as_micros() as i128),
    };
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i128::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{frac:06}Z",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};

    fn table() -> TableName {
        TableName::parse("public.orders").unwrap()
    }

    fn spec(name: &str, kind: ValueKind) -> ColumnSpec {
        ColumnSpec {
            name: name.to_string(),
            kind,
        }
    }

    fn text(f: impl FnOnce(&mut Vec<u8>)) -> String {
        let mut out = Vec::new();
        f(&mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn upserts_deletes_and_truncates_match_the_spec() {
        let cols = [
            spec("id", ValueKind::Int64),
            spec("customer_id", ValueKind::Int32),
            spec("total", ValueKind::Text),
            spec("note", ValueKind::Text),
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(
            Op::Upsert,
            &[
                ValueRef::Int(42),
                ValueRef::Int(7),
                ValueRef::Text("129.50"),
                ValueRef::Null,
            ],
        );
        b.push(
            Op::Delete,
            &[
                ValueRef::Int(17),
                ValueRef::Null,
                ValueRef::Null,
                ValueRef::Null,
            ],
        );
        let batch = b.finish(&table());
        assert_eq!(
            text(|o| write_change(&batch, 0, o)),
            "{\"table\":\"public.orders\",\"op\":\"upsert\",\"key\":{\"id\":42},\"row\":{\"id\":42,\"customer_id\":7,\"total\":\"129.50\",\"note\":null}}\n"
        );
        assert_eq!(
            text(|o| write_change(&batch, 1, o)),
            "{\"table\":\"public.orders\",\"op\":\"delete\",\"key\":{\"id\":17}}\n"
        );
        assert_eq!(
            text(|o| write_truncate(&table(), o)),
            "{\"table\":\"public.orders\",\"op\":\"truncate\"}\n"
        );
    }

    #[test]
    fn markers_and_the_header_match_the_spec() {
        let at = UNIX_EPOCH + Duration::from_micros(1_796_824_991_204_517);
        assert_eq!(
            text(|o| write_commit(Position(0x16B3748), at, o)),
            "{\"commit\":\"0/16B3748\",\"committed_at\":\"2026-12-09T14:03:11.204517Z\"}\n"
        );
        assert_eq!(
            text(|o| write_progress(Position(0x16C0000), o)),
            "{\"progress\":\"0/16C0000\"}\n"
        );
        let identity = StreamIdentity {
            names: vec![
                ("system_id", "7381234567890123456".to_string()),
                ("database", "app".to_string()),
                ("table", "public.orders".to_string()),
                ("slot", "slip_stream_app".to_string()),
            ],
            timeline: 1,
            confirmed: Position(0x16B0000),
        };
        let line = text(|o| write_header(&identity, o));
        assert_eq!(
            line,
            "{\"slip_stream\":\"changes\",\"version\":1,\"system_id\":\"7381234567890123456\",\"timeline\":1,\"database\":\"app\",\"table\":\"public.orders\",\"slot\":\"slip_stream_app\",\"slot_start\":\"0/16B0000\"}\n"
        );
        let header = parse_header(line.as_bytes()).unwrap();
        assert_eq!(header.timeline, 1);
        assert_eq!(header.slot_start, Position(0x16B0000));
        let expected: Vec<(String, String)> = identity
            .names
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        assert_eq!(header.names, expected);
    }

    #[test]
    fn special_characters_stay_on_one_valid_line() {
        let name = "we\"ird\nname";
        let value = "line1\nline2 \"q\" \\ é 😀";
        let cols = [spec("id", ValueKind::Int64), spec(name, ValueKind::Text)];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(Op::Upsert, &[ValueRef::Int(1), ValueRef::Text(value)]);
        let batch = b.finish(&table());
        let line = text(|o| write_change(&batch, 0, o));
        assert_eq!(line.matches('\n').count(), 1);
        assert!(line.ends_with('\n'));
        let parsed: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(parsed["row"][name], value);
        assert_eq!(parse_line(line.as_bytes()), Some(Line::Change));

        let identity = StreamIdentity {
            names: vec![("system_id", "1".to_string()), ("table", name.to_string())],
            timeline: 1,
            confirmed: Position(0),
        };
        let header = text(|o| write_header(&identity, o));
        assert_eq!(header.matches('\n').count(), 1);
        assert_eq!(
            parse_header(header.as_bytes()).unwrap().names[1],
            ("table".to_string(), name.to_string())
        );
    }

    #[test]
    fn parse_line_classifies_and_rejects() {
        assert_eq!(
            parse_line(b"{\"table\":\"public.orders\",\"op\":\"truncate\"}\n"),
            Some(Line::Change)
        );
        assert_eq!(
            parse_line(
                b"{\"commit\":\"0/16B3748\",\"committed_at\":\"2026-12-09T14:03:11.204517Z\"}\n"
            ),
            Some(Line::Commit(Position(0x16B3748)))
        );
        assert_eq!(
            parse_line(b"{\"progress\":\"0/16C0000\"}"),
            Some(Line::Progress(Position(0x16C0000)))
        );
        assert_eq!(parse_line(b"\0\0\0"), None);
        assert_eq!(parse_line(b"{\"commit\":"), None);
        assert_eq!(parse_line(b"{}"), None);
        assert_eq!(parse_line(b"{\"commit\":\"nope\"}"), None);
        assert_eq!(parse_line(b"{\"commit\":5}"), None);
        assert_eq!(parse_line(b"{\"table\":\"t\"}"), None);
        assert_eq!(parse_line(b"[1]"), None);
        assert_eq!(parse_line(&[0xff, 0xfe, b'{']), None);
        assert_eq!(parse_header(&[0xff, 0xfe]), None);
        assert_eq!(
            parse_header(b"{\"slip_stream\":\"changes\",\"version\":2}"),
            None
        );
        assert_eq!(parse_header(b"{\"slip_stream\":\"changes\""), None);
    }

    #[test]
    fn rfc3339_handles_epoch_leap_days_and_micros() {
        let at = |us: u64| UNIX_EPOCH + Duration::from_micros(us);
        assert_eq!(rfc3339_micros(at(0)), "1970-01-01T00:00:00.000000Z");
        assert_eq!(
            rfc3339_micros(at(951_782_400_000_000)),
            "2000-02-29T00:00:00.000000Z"
        );
        assert_eq!(
            rfc3339_micros(at(4_102_444_799_999_999)),
            "2099-12-31T23:59:59.999999Z"
        );
    }
}
