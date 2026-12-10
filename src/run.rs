//! Running a loaded pipeline.

use std::fmt;

use crate::config::{DestinationKind, Pipeline, SourceKind};
use crate::source::postgres::PostgresSource;

#[derive(Debug)]
pub enum RunError {
    DestinationNotSupported {
        name: String,
    },
    /// Any source's error, its startup checks included.
    Source(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunError::DestinationNotSupported { name } => write!(
                f,
                "[destination.{name}] is a postgres destination, which slip-stream cannot write to yet: use a jsonl destination"
            ),
            RunError::Source(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for RunError {}

/// Runs `pipeline`: refuses a destination slip-stream cannot write to yet,
/// then connects to the source and checks it.
pub async fn run_pipeline(pipeline: &Pipeline) -> Result<(), RunError> {
    if let DestinationKind::Postgres(_) = pipeline.destination.kind {
        return Err(RunError::DestinationNotSupported {
            name: pipeline.destination.name.clone(),
        });
    }
    // The one place outside the source's own module that names a source
    // kind; a new kind adds an arm.
    match &pipeline.source.kind {
        SourceKind::Postgres(config) => {
            PostgresSource::connect(config)
                .await
                .map_err(|error| RunError::Source(Box::new(error)))?;
        }
    }
    Ok(())
}
