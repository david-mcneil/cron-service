//! The `cron-service` program: reads the command line, starts a server, and
//! stops it when it is told to.
//!
//! Everything else is in the library, so that tests can start servers without
//! starting a program.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand, ValueEnum};
use cron_service::{Config, Role, Server, dev, logs};
use tokio::signal::unix::{SignalKind, signal};

type Error = Box<dyn std::error::Error>;

/// Delivers events over HTTP at a requested time.
///
/// Logs go to standard error. The variable RUST_LOG sets their level.
#[derive(Parser)]
#[command(version)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a server with a configuration file. It takes calls of the API and sends
    /// events.
    Serve {
        #[arg(long)]
        config: PathBuf,
        /// Do only one of the two. Other servers with the same table have to do the
        /// other.
        #[arg(long, value_enum)]
        only: Option<Only>,
    },
    /// Run a server for development: in memory, with the API key "dev" and an
    /// inbox at /dev/inbox that shows what was delivered.
    Dev {
        /// Use 0 for any free port.
        #[arg(long, default_value_t = 8080)]
        port: u16,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Only {
    /// Take calls of the API.
    Api,
    /// Send events.
    Worker,
}

fn role(only: Option<Only>) -> Role {
    match only {
        None => Role::Both,
        Some(Only::Api) => Role::Api,
        Some(Only::Worker) => Role::Worker,
    }
}

fn main() -> ExitCode {
    let command = Arguments::parse().command;
    // Is dropped last, so that the final lines are written.
    let _logs = logs::start(match &command {
        Command::Serve { .. } => logs::Format::Json,
        Command::Dev { .. } => logs::Format::Text,
    });
    match run(command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("{}", with_causes(error.as_ref()));
            ExitCode::FAILURE
        }
    }
}

/// The message of an error, followed by those of its causes.
fn with_causes(error: &dyn std::error::Error) -> String {
    let causes = std::iter::successors(Some(error), |error| error.source());
    let messages: Vec<_> = causes.map(ToString::to_string).collect();
    messages.join(": ")
}

fn run(command: Command) -> Result<(), Error> {
    let config = match &command {
        Command::Serve { config, only } => {
            let text = std::fs::read_to_string(config)
                .map_err(|error| format!("cannot read {}: {error}", config.display()))?;
            Config::parse(&text)?.with_role(role(*only))
        }
        Command::Dev { port } => dev::config(*port)?,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(config.blocking_threads())
        .build()?;
    let result = runtime.block_on(serve(command, config));
    // Does not wait for lookups of host names that still hang. Nobody needs
    // their results any more.
    runtime.shutdown_background();
    result
}

async fn serve(command: Command, config: Config) -> Result<(), Error> {
    // Installed before the server starts, so that a signal during startup is
    // not lost.
    let mut terminate = signal(SignalKind::terminate())?;

    let mut server = match command {
        Command::Serve { .. } => Server::start(config).await?,
        Command::Dev { port } => dev::start(port).await?,
    };
    // The only line on standard output, so that a script can read the address.
    println!("http://{}", server.address());

    tokio::select! {
        result = tokio::signal::ctrl_c() => result?,
        _ = terminate.recv() => {}
        () = server.failed() => return Err("a part of the server stopped".into()),
    }
    tracing::info!("stopping");
    server.stop().await;
    Ok(())
}
