//! The `slip-stream` command line. Exit codes: 0 on success, 1 on a config
//! error, 2 on a command-line usage error (from clap).

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use slip_stream::config::{ProcessEnv, load};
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
    /// Load a pipeline config, check it, and print what it describes.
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
    match load(&path, &ProcessEnv) {
        Ok(pipeline) => {
            print!("{}", render(&pipeline));
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(1)
        }
    }
}
