//! The `slip-stream` command line. Exit codes: 0 after a clean stop (SIGINT
//! or SIGTERM), 1 on a config error or a failed run, 2 on a command-line
//! usage error (from clap).

use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use slip_stream::config::{Pipeline, ProcessEnv, load};
use slip_stream::engine::Timings;
use slip_stream::run::run_pipeline;
use slip_stream::summary::render;
use tokio::signal::unix::{SignalKind, signal};

#[derive(Parser)]
#[command(
    name = "slip-stream",
    version,
    about = "Streaming SQL transformations from Postgres to Postgres",
    color = clap::ColorChoice::Never
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Load a pipeline config, print what it describes, and run it.
    Run {
        /// The pipeline config file.
        #[arg(short, long, env = "SLIP_STREAM_CONFIG", value_name = "PATH")]
        config: Option<PathBuf>,
    },
}

fn main() -> ExitCode {
    match Cli::parse().command {
        Command::Run { config } => run(config),
    }
}

fn run(config: Option<PathBuf>) -> ExitCode {
    let Some(path) = config else {
        eprintln!("error: no config file given: pass --config <path> or set SLIP_STREAM_CONFIG");
        return ExitCode::from(1);
    };
    let pipeline = match load(&path, &ProcessEnv) {
        Ok(pipeline) => pipeline,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::from(1);
        }
    };
    print!("{}", render(&pipeline));
    start(&pipeline)
}

/// Runs the loaded pipeline on a multi-thread runtime until SIGINT or
/// SIGTERM.
fn start(pipeline: &Pipeline) -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: cannot start the async runtime: {error}");
            return ExitCode::from(1);
        }
    };
    let outcome = runtime.block_on(async {
        // Listening from before startup: a signal that arrives while
        // connecting stops the stream cleanly as soon as it starts.
        let stop = match stop_signal() {
            Ok(stop) => stop,
            Err(error) => return Err(format!("cannot listen for SIGINT and SIGTERM: {error}")),
        };
        run_pipeline(pipeline, Timings::default(), stop)
            .await
            .map_err(|error| error.to_string())
    });
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("error: {message}");
            ExitCode::from(1)
        }
    }
}

/// Resolves on the first SIGINT or SIGTERM, which are handled from now on.
fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}
