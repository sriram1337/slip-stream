//! Running a loaded pipeline.

use std::fmt;
use std::future::Future;

use crate::config::{DestinationKind, Pipeline, SourceKind};
use crate::dest::Destination;
use crate::dest::jsonl::{FileError, JsonlFile};
use crate::engine::{self, EngineError, Timings};
use crate::source::Source;
use crate::source::postgres::PostgresSource;

#[derive(Debug)]
pub enum RunError {
    DestinationNotSupported {
        name: String,
    },
    /// Any source's error: its startup checks, or the stream failing.
    Source(Box<dyn std::error::Error + Send + Sync>),
    File(FileError),
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunError::DestinationNotSupported { name } => write!(
                f,
                "[destination.{name}] is a postgres destination, which slip-stream cannot write to yet: use a jsonl destination"
            ),
            RunError::Source(error) => error.fmt(f),
            RunError::File(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for RunError {}

/// Runs `pipeline` until `stop` resolves: refuses a destination slip-stream
/// cannot write to yet, locks the change file, connects to the source and
/// checks it, then streams.
pub async fn run_pipeline(
    pipeline: &Pipeline,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<(), RunError> {
    let path = match &pipeline.destination.kind {
        DestinationKind::Jsonl { path } => path,
        DestinationKind::Postgres(_) => {
            return Err(RunError::DestinationNotSupported {
                name: pipeline.destination.name.clone(),
            });
        }
    };
    let dest = JsonlFile::lock(path).map_err(RunError::File)?;
    // The one place outside the source's own module that names a source
    // kind; a new kind adds an arm.
    match &pipeline.source.kind {
        SourceKind::Postgres(config) => {
            let source = PostgresSource::connect(config)
                .await
                .map_err(|error| RunError::Source(Box::new(error)))?;
            eprintln!(
                "info: connected to {} (Postgres {})",
                source.endpoint(),
                source.server_version()
            );
            eprintln!(
                "info: source checks passed for {}, publication {}, slot {}",
                config.table, config.publication, config.slot
            );
            run_with(source, dest, timings, stop).await
        }
    }
}

/// The run itself, for any source: checks the file against the source's
/// stream and recovers it, starts the source after the file's position, and
/// streams until `stop` resolves.
pub async fn run_with<S: Source>(
    mut source: S,
    mut dest: JsonlFile,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<(), RunError> {
    let confirmed = source.identity().confirmed;
    let file_position = dest.open(source.identity()).map_err(RunError::File)?;
    match file_position {
        Some(position) => eprintln!("info: resuming after {position}"),
        None => eprintln!("info: starting at the source's confirmed position {confirmed}"),
    }
    source
        .start(file_position)
        .await
        .map_err(|error| RunError::Source(Box::new(error)))?;
    // A new file starts at the source's confirmed position, its `slot_start`,
    // and so never records a position at or below it.
    let resume = file_position.unwrap_or(confirmed);
    let stopped = engine::stream(&mut source, &mut dest, resume, timings, stop)
        .await
        .map_err(|error| match error {
            EngineError::Source(error) => RunError::Source(Box::new(error)),
            EngineError::Destination(error) => RunError::File(error),
        })?;
    eprintln!("info: stopped cleanly at {stopped}");
    // Only after a clean stop. After an error the source is dropped with any
    // confirmation it has not sent: the file is then ahead of the source,
    // which recovery expects.
    source.shutdown().await;
    Ok(())
}
