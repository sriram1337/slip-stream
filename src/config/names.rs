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

/// Postgres keywords that are not unreserved (reserved, column-name, and
/// type-or-function-name keywords), sorted; from `kwlist.h` of Postgres 17.5.
const QUOTED_KEYWORDS: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "authorization",
    "between",
    "bigint",
    "binary",
    "bit",
    "boolean",
    "both",
    "case",
    "cast",
    "char",
    "character",
    "check",
    "coalesce",
    "collate",
    "collation",
    "column",
    "concurrently",
    "constraint",
    "create",
    "cross",
    "current_catalog",
    "current_date",
    "current_role",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "dec",
    "decimal",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "exists",
    "extract",
    "false",
    "fetch",
    "float",
    "for",
    "foreign",
    "freeze",
    "from",
    "full",
    "grant",
    "greatest",
    "group",
    "grouping",
    "having",
    "ilike",
    "in",
    "initially",
    "inner",
    "inout",
    "int",
    "integer",
    "intersect",
    "interval",
    "into",
    "is",
    "isnull",
    "join",
    "json",
    "json_array",
    "json_arrayagg",
    "json_exists",
    "json_object",
    "json_objectagg",
    "json_query",
    "json_scalar",
    "json_serialize",
    "json_table",
    "json_value",
    "lateral",
    "leading",
    "least",
    "left",
    "like",
    "limit",
    "localtime",
    "localtimestamp",
    "merge_action",
    "national",
    "natural",
    "nchar",
    "none",
    "normalize",
    "not",
    "notnull",
    "null",
    "nullif",
    "numeric",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "out",
    "outer",
    "overlaps",
    "overlay",
    "placing",
    "position",
    "precision",
    "primary",
    "real",
    "references",
    "returning",
    "right",
    "row",
    "select",
    "session_user",
    "setof",
    "similar",
    "smallint",
    "some",
    "substring",
    "symmetric",
    "system_user",
    "table",
    "tablesample",
    "then",
    "time",
    "timestamp",
    "to",
    "trailing",
    "treat",
    "trim",
    "true",
    "union",
    "unique",
    "user",
    "using",
    "values",
    "varchar",
    "variadic",
    "verbose",
    "when",
    "where",
    "window",
    "with",
    "xmlattributes",
    "xmlconcat",
    "xmlelement",
    "xmlexists",
    "xmlforest",
    "xmlnamespaces",
    "xmlparse",
    "xmlpi",
    "xmlroot",
    "xmlserialize",
    "xmltable",
];

/// An identifier as SQL, like Postgres's `quote_ident`: unchanged when it
/// matches `[a-z_][a-z0-9_]*` and is not a keyword other than an unreserved
/// one, else double-quoted with inner quotes doubled.
pub fn quote_ident(part: &str) -> String {
    let bytes = part.as_bytes();
    let plain = bytes
        .first()
        .is_some_and(|&b| b.is_ascii_lowercase() || b == b'_')
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && QUOTED_KEYWORDS.binary_search(&part).is_err();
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
    fn keywords_are_quoted_unless_unreserved() {
        for kw in ["user", "order", "table", "select"] {
            assert_eq!(quote_ident(kw), format!("\"{kw}\""));
        }
        for ok in ["name", "value", "data"] {
            assert_eq!(quote_ident(ok), ok);
        }
        assert_eq!(
            TableName::parse("public.user").unwrap().sql(),
            "public.\"user\""
        );
    }

    #[test]
    fn the_keyword_list_is_sorted() {
        assert!(QUOTED_KEYWORDS.windows(2).all(|w| w[0] < w[1]));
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
