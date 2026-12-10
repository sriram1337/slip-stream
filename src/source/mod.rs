//! Sources of changes.

pub mod postgres;

use std::time::SystemTime;

use crate::change::ChangeBatch;
use crate::config::TableName;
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

/// One step of a source's stream. Transactions arrive whole and in commit order:
/// `Begin`, then any number of `Changes` and `Truncate`, then `Commit`.
#[derive(Debug, Clone)]
pub enum SourceEvent {
    /// A transaction's first event. `commit` places the transaction: at or after the
    /// previous transaction's `Commit.end`, and strictly before this transaction's own
    /// `Commit.end`. The engine skips a transaction whose `commit` is below the
    /// destination's position, so `commit` must never be the transaction's own end:
    /// the last transaction written would then be written again after every restart.
    /// Postgres uses the commit record's start (`final_lsn`).
    Begin {
        commit: Position,
        committed_at: SystemTime,
    },
    /// Rows of the tracked table, at most `BATCH_ROWS`.
    Changes(ChangeBatch),
    /// The tracked table was emptied. Rows sent earlier in the transaction come first.
    Truncate { table: TableName },
    /// A transaction's last event. `end` values strictly increase, and `end` is the
    /// position the engine confirms once the destination holds the transaction.
    Commit {
        end: Position,
        committed_at: SystemTime,
    },
    /// Only between transactions: every transaction still to come has a `Begin.commit`
    /// at or after `position`. Values below the last `Commit.end` are allowed and ignored.
    Progress { position: Position },
}

/// A source of committed changes for one table.
pub trait Source {
    type Error: std::error::Error + Send + Sync + 'static;
    /// What this stream is. The destination compares it with what it holds.
    fn identity(&self) -> &StreamIdentity;
    /// Starts the stream after `after`, the destination's position, or from the
    /// source's confirmed position (`identity().confirmed`) when it is `None`. The source
    /// may still yield transactions at or before `after`; the engine skips them.
    fn start(
        &mut self,
        after: Option<Position>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// The next event, or `None` when the stream has ended for good. Must be
    /// cancel-safe: the engine polls it in `select!` and drops it when a timer fires.
    fn next(&mut self) -> impl Future<Output = Result<Option<SourceEvent>, Self::Error>> + Send;
    /// The destination holds everything up to `position`. The source treats nothing
    /// after it as consumed. It may send the confirmation later.
    fn confirm(&mut self, position: Position);
    /// Delivers the last confirmation, if it has not gone out yet, then closes. Errors
    /// are dropped: the destination already holds everything that was confirmed.
    fn shutdown(self) -> impl Future<Output = ()> + Send;
}
