use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use cron_service::{Config, Server, dev};
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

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
    /// Run a server with a configuration file.
    Serve {
        #[arg(long)]
        config: PathBuf,
    },
    /// Run a server for development: in memory, with the API key "dev" and an
    /// inbox at /dev/inbox that shows what was delivered.
    Dev {
        /// Use 0 for any free port.
        #[arg(long, default_value_t = 8080)]
        port: u16,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Arguments::parse().command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {}", with_causes(error.as_ref()));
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

async fn run(command: Command) -> Result<(), Error> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let logs = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    // Installed before the server starts, so that a signal during startup is
    // not lost.
    let mut terminate = signal(SignalKind::terminate())?;

    let mut server = match command {
        Command::Serve { config } => {
            logs.json().init();
            let text = std::fs::read_to_string(&config)
                .map_err(|error| format!("cannot read {}: {error}", config.display()))?;
            Server::start(Config::parse(&text)?).await?
        }
        Command::Dev { port } => {
            logs.init();
            dev::start(port).await?
        }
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
