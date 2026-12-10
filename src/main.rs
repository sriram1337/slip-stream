//! The `slip-stream` command line. Exit codes: 0 on success, 1 on a config
//! error or a failed run, 2 on a command-line usage error (from clap).

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use slip_stream::config::{Pipeline, ProcessEnv, load};
use slip_stream::run::run_pipeline;
use slip_stream::summary::render;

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

/// Runs the loaded pipeline on a multi-thread runtime.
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
    match runtime.block_on(run_pipeline(pipeline)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(1)
        }
    }
}
