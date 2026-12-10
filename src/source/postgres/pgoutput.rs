//! Decoder for `pgoutput` protocol version 1 messages (the `XLogData` payloads).
//!
//! Begin, Commit and logical messages are parsed by `pgwire-replication` and never reach
//! this decoder. Error text never includes value bytes, because values are customer data.

use bytes::Bytes;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Datum {
    Null,
    Unchanged,
    Text(Bytes),
}

pub type Tuple = Vec<Datum>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OldTuple {
    Key(Tuple),
    Full(Tuple),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelColumn {
    pub name: String,
    pub type_oid: u32,
    pub is_key: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub id: u32,
    pub namespace: String,
    pub name: String,
    pub replica_identity: u8,
    pub columns: Vec<RelColumn>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Relation(Relation),
    Insert {
        rel: u32,
        new: Tuple,
    },
    Update {
        rel: u32,
        old: Option<OldTuple>,
        new: Tuple,
    },
    Delete {
        rel: u32,
        old: OldTuple,
    },
    Truncate {
        rels: Vec<u32>,
    },
    Ignored,
}

struct Cursor<'a> {
    data: &'a Bytes,
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize, what: &str) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|end| *end <= self.data.len())
            .ok_or_else(|| format!("truncated pgoutput message: missing {what}"))?;
        let out = &self.data[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u8(&mut self, what: &str) -> Result<u8, String> {
        Ok(self.take(1, what)?[0])
    }

    fn u16(&mut self, what: &str) -> Result<u16, String> {
        Ok(u16::from_be_bytes(self.take(2, what)?.try_into().unwrap()))
    }

    fn u32(&mut self, what: &str) -> Result<u32, String> {
        Ok(u32::from_be_bytes(self.take(4, what)?.try_into().unwrap()))
    }

    fn cstring(&mut self, what: &str) -> Result<String, String> {
        let rest = &self.data[self.pos..];
        let len = rest
            .iter()
            .position(|b| *b == 0)
            .ok_or_else(|| format!("truncated pgoutput message: unterminated {what}"))?;
        let s = std::str::from_utf8(&rest[..len])
            .map_err(|_| format!("pgoutput {what} is not valid UTF-8"))?
            .to_string();
        self.pos += len + 1;
        Ok(s)
    }

    fn tuple(&mut self) -> Result<Tuple, String> {
        let count = self.u16("tuple column count")?;
        let mut out = Vec::with_capacity(usize::from(count).min(1024));
        for _ in 0..count {
            let kind = self.u8("datum kind")?;
            out.push(match kind {
                b'n' => Datum::Null,
                b'u' => Datum::Unchanged,
                b't' => {
                    let len = self.u32("datum length")? as usize;
                    let start = self.pos;
                    self.take(len, "datum bytes")?;
                    Datum::Text(self.data.slice(start..start + len))
                }
                b'b' => return Err("binary datum in pgoutput tuple is not supported".to_string()),
                other => {
                    return Err(format!(
                        "unknown datum kind 0x{other:02x} in pgoutput tuple"
                    ));
                }
            });
        }
        Ok(out)
    }

    fn expect_new_tuple(&mut self) -> Result<Tuple, String> {
        match self.u8("new tuple marker")? {
            b'N' => self.tuple(),
            other => Err(format!(
                "expected new tuple marker 'N' in pgoutput message, found 0x{other:02x}"
            )),
        }
    }
}

fn old_tuple(tag: u8, tuple: Tuple) -> OldTuple {
    if tag == b'K' {
        OldTuple::Key(tuple)
    } else {
        OldTuple::Full(tuple)
    }
}

pub fn decode(data: &Bytes) -> Result<Message, String> {
    let mut c = Cursor { data, pos: 0 };
    let tag = c.u8("message type")?;
    match tag {
        b'R' => {
            let id = c.u32("relation id")?;
            let namespace = c.cstring("relation namespace")?;
            let name = c.cstring("relation name")?;
            let replica_identity = c.u8("replica identity")?;
            let count = c.u16("column count")?;
            let mut columns = Vec::with_capacity(usize::from(count).min(1024));
            for _ in 0..count {
                let flags = c.u8("column flags")?;
                let name = c.cstring("column name")?;
                let type_oid = c.u32("column type oid")?;
                c.u32("column type modifier")?;
                columns.push(RelColumn {
                    name,
                    type_oid,
                    is_key: flags & 1 != 0,
                });
            }
            Ok(Message::Relation(Relation {
                id,
                namespace,
                name,
                replica_identity,
                columns,
            }))
        }
        b'I' => {
            let rel = c.u32("relation id")?;
            let new = c.expect_new_tuple()?;
            Ok(Message::Insert { rel, new })
        }
        b'U' => {
            let rel = c.u32("relation id")?;
            let mut old = None;
            let mut marker = c.u8("tuple marker")?;
            if marker == b'K' || marker == b'O' {
                old = Some(old_tuple(marker, c.tuple()?));
                marker = c.u8("new tuple marker")?;
            }
            if marker != b'N' {
                return Err(format!(
                    "unexpected tuple marker 0x{marker:02x} in pgoutput update"
                ));
            }
            let new = c.tuple()?;
            Ok(Message::Update { rel, old, new })
        }
        b'D' => {
            let rel = c.u32("relation id")?;
            let marker = c.u8("old tuple marker")?;
            if marker != b'K' && marker != b'O' {
                return Err(format!(
                    "unexpected tuple marker 0x{marker:02x} in pgoutput delete"
                ));
            }
            let old = old_tuple(marker, c.tuple()?);
            Ok(Message::Delete { rel, old })
        }
        b'T' => {
            let count = c.u32("relation count")?;
            c.u8("truncate options")?;
            let mut rels = Vec::with_capacity((count as usize).min(1024));
            for _ in 0..count {
                rels.push(c.u32("relation id")?);
            }
            Ok(Message::Truncate { rels })
        }
        b'Y' | b'O' => Ok(Message::Ignored),
        other => Err(format!(
            "unknown pgoutput message type '{}'",
            char::from(other)
        )),
    }
}

#[cfg(test)]
pub(crate) mod test_encode {
    //! Test-only encoder for pgoutput payloads, shared with the mapper tests.

    use super::RelColumn;
    use bytes::Bytes;

    /// Marker string that `tuple` encodes as an unchanged (`u`) datum.
    pub(crate) const UNCHANGED: &str = "\u{0}unchanged";

    pub(crate) fn tuple(values: &[Option<&str>]) -> Vec<u8> {
        let mut out = (values.len() as u16).to_be_bytes().to_vec();
        for v in values {
            match v {
                None => out.push(b'n'),
                Some(s) if *s == UNCHANGED => out.push(b'u'),
                Some(s) => {
                    out.push(b't');
                    out.extend_from_slice(&(s.len() as u32).to_be_bytes());
                    out.extend_from_slice(s.as_bytes());
                }
            }
        }
        out
    }

    pub(crate) fn relation(
        id: u32,
        namespace: &str,
        name: &str,
        replica_identity: u8,
        columns: &[RelColumn],
    ) -> Bytes {
        let mut out = vec![b'R'];
        out.extend_from_slice(&id.to_be_bytes());
        for s in [namespace, name] {
            out.extend_from_slice(s.as_bytes());
            out.push(0);
        }
        out.push(replica_identity);
        out.extend_from_slice(&(columns.len() as u16).to_be_bytes());
        for c in columns {
            out.push(u8::from(c.is_key));
            out.extend_from_slice(c.name.as_bytes());
            out.push(0);
            out.extend_from_slice(&c.type_oid.to_be_bytes());
            out.extend_from_slice(&(-1i32).to_be_bytes());
        }
        Bytes::from(out)
    }

    pub(crate) fn insert(rel: u32, new: &[Option<&str>]) -> Bytes {
        let mut out = vec![b'I'];
        out.extend_from_slice(&rel.to_be_bytes());
        out.push(b'N');
        out.extend(tuple(new));
        Bytes::from(out)
    }

    /// `old` is `Some((b'K' | b'O', tuple))` or `None`.
    pub(crate) fn update(
        rel: u32,
        old: Option<(u8, &[Option<&str>])>,
        new: &[Option<&str>],
    ) -> Bytes {
        let mut out = vec![b'U'];
        out.extend_from_slice(&rel.to_be_bytes());
        if let Some((tag, t)) = old {
            out.push(tag);
            out.extend(tuple(t));
        }
        out.push(b'N');
        out.extend(tuple(new));
        Bytes::from(out)
    }

    pub(crate) fn delete(rel: u32, tag: u8, old: &[Option<&str>]) -> Bytes {
        let mut out = vec![b'D'];
        out.extend_from_slice(&rel.to_be_bytes());
        out.push(tag);
        out.extend(tuple(old));
        Bytes::from(out)
    }

    pub(crate) fn truncate(rels: &[u32]) -> Bytes {
        let mut out = vec![b'T'];
        out.extend_from_slice(&(rels.len() as u32).to_be_bytes());
        out.push(0);
        for r in rels {
            out.extend_from_slice(&r.to_be_bytes());
        }
        Bytes::from(out)
    }
}

#[cfg(test)]
mod tests {
    use super::test_encode as enc;
    use super::*;

    fn col(name: &str, type_oid: u32, is_key: bool) -> RelColumn {
        RelColumn {
            name: name.to_string(),
            type_oid,
            is_key,
        }
    }

    fn text(s: &str) -> Datum {
        Datum::Text(Bytes::copy_from_slice(s.as_bytes()))
    }

    #[test]
    fn decodes_a_relation_with_key_flags() {
        let cols = [col("id", 23, true), col("name", 25, false)];
        let msg = decode(&enc::relation(16385, "public", "people", b'f', &cols)).unwrap();
        assert_eq!(
            msg,
            Message::Relation(Relation {
                id: 16385,
                namespace: "public".into(),
                name: "people".into(),
                replica_identity: b'f',
                columns: cols.to_vec(),
            })
        );
    }

    #[test]
    fn decodes_insert_update_delete_and_truncate() {
        let row = [Some("1"), Some("a")];
        assert_eq!(
            decode(&enc::insert(7, &row)).unwrap(),
            Message::Insert {
                rel: 7,
                new: vec![text("1"), text("a")]
            }
        );
        for (tag, expect) in [
            (b'O', OldTuple::Full(vec![text("1"), text("a")])),
            (b'K', OldTuple::Key(vec![text("1"), text("a")])),
        ] {
            let new = [Some("1"), Some("b")];
            assert_eq!(
                decode(&enc::update(7, Some((tag, &row)), &new)).unwrap(),
                Message::Update {
                    rel: 7,
                    old: Some(expect),
                    new: vec![text("1"), text("b")]
                }
            );
        }
        assert_eq!(
            decode(&enc::update(7, None, &row)).unwrap(),
            Message::Update {
                rel: 7,
                old: None,
                new: vec![text("1"), text("a")]
            }
        );
        assert_eq!(
            decode(&enc::delete(7, b'K', &[Some("1"), None])).unwrap(),
            Message::Delete {
                rel: 7,
                old: OldTuple::Key(vec![text("1"), Datum::Null])
            }
        );
        assert_eq!(
            decode(&enc::delete(7, b'O', &row)).unwrap(),
            Message::Delete {
                rel: 7,
                old: OldTuple::Full(vec![text("1"), text("a")])
            }
        );
        assert_eq!(
            decode(&enc::truncate(&[7, 9, 11])).unwrap(),
            Message::Truncate {
                rels: vec![7, 9, 11]
            }
        );
        assert_eq!(
            decode(&enc::truncate(&[])).unwrap(),
            Message::Truncate { rels: vec![] }
        );
    }

    #[test]
    fn decodes_null_unchanged_and_text_datums() {
        let msg = decode(&enc::insert(
            1,
            &[None, Some(enc::UNCHANGED), Some("é\n\"")],
        ))
        .unwrap();
        assert_eq!(
            msg,
            Message::Insert {
                rel: 1,
                new: vec![Datum::Null, Datum::Unchanged, text("é\n\"")]
            }
        );
    }

    #[test]
    fn type_and_origin_messages_are_ignored() {
        // Type: u32 oid, cstring namespace, cstring name. Origin: u64 lsn, cstring name.
        let mut ty = vec![b'Y'];
        ty.extend_from_slice(&25u32.to_be_bytes());
        ty.extend_from_slice(b"pg_catalog\0text\0");
        assert_eq!(decode(&Bytes::from(ty)).unwrap(), Message::Ignored);
        let mut origin = vec![b'O'];
        origin.extend_from_slice(&1234u64.to_be_bytes());
        origin.extend_from_slice(b"origin\0");
        assert_eq!(decode(&Bytes::from(origin)).unwrap(), Message::Ignored);
    }

    #[test]
    fn truncated_and_unknown_messages_are_errors() {
        let insert = enc::insert(7, &[Some("secret"), None, Some(enc::UNCHANGED)]);
        for n in 0..insert.len() {
            assert!(
                decode(&insert.slice(..n)).is_err(),
                "insert prefix of {n} bytes decoded"
            );
        }
        assert!(decode(&insert).is_ok());

        let rel = enc::relation(
            7,
            "public",
            "t",
            b'd',
            &[col("id", 23, true), col("v", 25, false)],
        );
        for n in 0..rel.len() {
            assert!(
                decode(&rel.slice(..n)).is_err(),
                "relation prefix of {n} bytes decoded"
            );
        }
        assert!(decode(&rel).is_ok());

        let err = decode(&Bytes::from_static(b"Z")).unwrap_err();
        assert_eq!(err, "unknown pgoutput message type 'Z'");

        // A binary datum is refused, and the error never carries value bytes.
        let mut bin = vec![b'I'];
        bin.extend_from_slice(&7u32.to_be_bytes());
        bin.push(b'N');
        bin.extend_from_slice(&1u16.to_be_bytes());
        bin.push(b'b');
        bin.extend_from_slice(&6u32.to_be_bytes());
        bin.extend_from_slice(b"secret");
        let err = decode(&Bytes::from(bin)).unwrap_err();
        assert!(err.contains("binary"), "{err}");
        assert!(!err.contains("secret"), "{err}");
    }
}
