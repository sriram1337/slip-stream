//! Sources of changes.

pub mod postgres;

use crate::position::Position;

/// What a change stream belongs to: the names that identify it, the server's
/// timeline, and the position the source has confirmed. A change file records
/// it, so a file is never continued from a different stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamIdentity {
    /// For Postgres: `system_id`, `database`, `table`, and `slot`, in that
    /// order.
    pub names: Vec<(&'static str, String)>,
    pub timeline: u32,
    /// For Postgres, the slot's `confirmed_flush_lsn`.
    pub confirmed: Position,
}
