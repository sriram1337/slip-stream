//! An opaque, ordered position in a source's change stream. For Postgres it is
//! the WAL location (LSN), printed the way Postgres writes it.

use std::fmt;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position(pub u64);

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xFFFF_FFFF)
    }
}

/// The text is not a position such as `0/16B3748`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsePositionError;

impl fmt::Display for ParsePositionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not a position; expected two hex numbers separated by '/', like 0/16B3748")
    }
}

impl std::error::Error for ParsePositionError {}

impl FromStr for Position {
    type Err = ParsePositionError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (high, low) = text.split_once('/').ok_or(ParsePositionError)?;
        let part = |s: &str| {
            if s.is_empty() || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(ParsePositionError);
            }
            u32::from_str_radix(s, 16).map_err(|_| ParsePositionError)
        };
        Ok(Position(
            (u64::from(part(high)?) << 32) | u64::from(part(low)?),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_print_and_parse_like_postgres_lsns() {
        assert_eq!(Position(0x16B3748).to_string(), "0/16B3748");
        assert_eq!(Position((0x1 << 32) | 0xA).to_string(), "1/A");
        assert_eq!(
            "0/16b3748".parse::<Position>().unwrap(),
            Position(0x16B3748)
        );
        assert!("16B3748".parse::<Position>().is_err() && "0/".parse::<Position>().is_err());
        assert!(Position(1) < Position(2));
    }
}
