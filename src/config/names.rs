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

#[cfg(test)]
mod tests {
    use super::*;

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
