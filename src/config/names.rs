//! The naming rule for sources, destinations, and models: a valid unquoted
//! Postgres identifier.

pub const NAME_RULE: &str =
    "use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters";

pub fn is_valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    bytes.len() <= 63
        && bytes.first().is_some_and(u8::is_ascii_lowercase)
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// A table in the source database.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableName {
    pub schema: String,
    pub name: String,
}

impl TableName {
    /// `table` (schema `public`) or `schema.table`; each part 1 to 63 bytes.
    pub fn parse(text: &str) -> Option<TableName> {
        let (schema, name) = match text.split_once('.') {
            None => ("public", text),
            Some(parts) => parts,
        };
        let fits = |part: &str| (1..=63).contains(&part.len());
        (fits(schema) && fits(name) && !name.contains('.')).then(|| TableName {
            schema: schema.to_string(),
            name: name.to_string(),
        })
    }

    /// The name as SQL, quoting each part only when needed.
    pub fn sql(&self) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(&self.name))
    }
}

impl std::fmt::Display for TableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.schema, self.name)
    }
}

/// An identifier as SQL: unchanged when it is a plain lowercase name, else
/// double-quoted with inner quotes doubled.
pub fn quote_ident(part: &str) -> String {
    let bytes = part.as_bytes();
    let plain = bytes
        .first()
        .is_some_and(|&b| b.is_ascii_lowercase() || b == b'_')
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if plain {
        part.to_string()
    } else {
        format!("\"{}\"", part.replace('"', "\"\""))
    }
}

/// Postgres's rule for slot names (and the rule slip-stream applies to
/// publications): 1 to 63 bytes of `[a-z0-9_]`.
pub fn is_valid_slot_name(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_names_parse_with_public_as_the_default_schema() {
        let t = TableName::parse("orders").unwrap();
        assert_eq!((t.schema.as_str(), t.name.as_str()), ("public", "orders"));
        assert_eq!(
            TableName::parse("Sales.Order Lines").unwrap().to_string(),
            "Sales.Order Lines"
        );
        for bad in ["", ".x", "x.", "a.b.c", &"x".repeat(64)] {
            assert!(TableName::parse(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn sql_quotes_identifiers_only_when_needed() {
        assert_eq!(
            TableName::parse("public.orders").unwrap().sql(),
            "public.orders"
        );
        assert_eq!(
            TableName::parse("Sales.Order \"Lines\"").unwrap().sql(),
            "\"Sales\".\"Order \"\"Lines\"\"\""
        );
    }

    #[test]
    fn slot_names_follow_postgres() {
        assert!(is_valid_slot_name("slip_stream_app") && is_valid_slot_name("1slot"));
        for bad in ["", "Slot", "my-slot", &"x".repeat(64)] {
            assert!(!is_valid_slot_name(bad), "{bad}");
        }
    }

    #[test]
    fn names_follow_the_postgres_identifier_rule() {
        for ok in ["a", "orders", "order_lines2", &"x".repeat(63)] {
            assert!(is_valid_name(ok), "{ok}");
        }
        for bad in [
            "",
            "Orders",
            "1st",
            "_x",
            "order-lines",
            "naïve",
            &"x".repeat(64),
        ] {
            assert!(!is_valid_name(bad), "{bad}");
        }
    }
}
