//! Destinations: where a stream's changes are written.

pub mod jsonl;

use std::time::SystemTime;

use crate::change::ChangeBatch;
use crate::config::TableName;
use crate::position::Position;
use crate::source::StreamIdentity;

/// Receives a stream's changes in order: change batches and truncates, each
/// transaction ended by `commit`, and `progress` between transactions.
pub trait Destination {
    type Error: std::error::Error;
    /// Checks the destination against the source and returns the last position it durably holds.
    fn open(&mut self, identity: &StreamIdentity) -> Result<Option<Position>, Self::Error>;
    fn changes(&mut self, batch: &ChangeBatch) -> Result<(), Self::Error>;
    fn truncate(&mut self, table: &TableName) -> Result<(), Self::Error>;
    fn commit(&mut self, end: Position, committed_at: SystemTime) -> Result<(), Self::Error>;
    fn progress(&mut self, position: Position) -> Result<(), Self::Error>;
    /// Makes everything received durable; returns the last marker position now durable.
    fn flush(&mut self) -> Result<Option<Position>, Self::Error>;
}
