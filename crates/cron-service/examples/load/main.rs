//! Measures how late events start under load, in real time and over real HTTP.
//!
//! It starts servers in a process of their own, creates one schedule for each of
//! many tenants, and receives the events itself. Every tenant has a target host
//! of its own. The store is in memory and takes as long as DynamoDB for a call,
//! so this measures the servers and not a database.
//!
//! ```sh
//! ulimit -n 100000
//! cargo run --release --example load -- run --tenants 80000 --seconds 32
//! ```

mod report;
mod servers;
mod store;
mod target;

use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use futures_util::StreamExt;
use futures_util::stream;
use sha2::{Digest, Sha256};

use report::Report;
use servers::Servers;
use target::Target;

type Error = Box<dyn std::error::Error + Send + Sync>;

/// The key that manages those of the tenants.
const ADMIN_KEY: &str = "admin";

const CALLS_AT_ONCE: usize = 64;

/// The schedules have to exist this long before their first run, so that the
/// servers find them with a usual poll.
const LEAD: Duration = Duration::from_secs(5);

#[derive(Parser)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Measures one load and prints the result as JSON.
    Run(Load),
    /// Used by `run`: the servers.
    Serve(ServerOptions),
}

#[derive(Args, Clone)]
struct Load {
    /// Each has one schedule, which runs every minute.
    #[arg(long, default_value_t = 10_000)]
    tenants: usize,
    /// How long the windows of the schedules are. With 0 they have none, and the
    /// service spreads the events over the first 30 seconds of the minute.
    #[arg(long, default_value_t = 0)]
    window_minutes: u32,
    /// How long to measure, from the full minute on. At most 55.
    #[arg(long, default_value_t = 32)]
    seconds: u64,
    /// How long a target takes to answer.
    #[arg(long, default_value_t = 200)]
    answer_ms: u64,
    /// Stops the first server in an orderly way this long after the full minute.
    #[arg(long)]
    stop_one_after: Option<u64>,
    #[command(flatten)]
    servers: ServerOptions,
}

#[derive(Args, Clone)]
struct ServerOptions {
    /// They share the process and the store.
    #[arg(long, default_value_t = 1)]
    servers: usize,
    /// How long one call to the store takes.
    #[arg(long, default_value_t = 5)]
    store_ms: u64,
    /// The most writes per second to one shard of the due index. DynamoDB allows
    /// 1000. Without this, there is no limit.
    #[arg(long)]
    shard_writes: Option<f64>,
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    match Arguments::parse().command {
        Command::Run(load) => {
            println!("{}", run(&load).await?.to_json());
            Ok(())
        }
        Command::Serve(options) => servers::serve(&options).await,
    }
}

async fn run(load: &Load) -> Result<Report, Error> {
    let target = Target::start(Duration::from_millis(load.answer_ms)).await?;
    let mut servers = Servers::start(&load.servers).await?;
    let client = reqwest::Client::new();
    stream::iter(0..load.tenants)
        .map(|index| create(&client, servers.url_of(index), index, load, target.port()))
        .buffer_unordered(CALLS_AT_ONCE)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    let minute = target::next_minute_after(LEAD);
    target::sleep_until(minute - LEAD.as_millis() as i64).await;
    target.forget_all();
    servers.start_measuring(&client).await?;
    if let Some(after) = load.stop_one_after {
        target::sleep_until(minute + after as i64 * 1000).await;
        servers.stop_first().await?;
    }
    target::sleep_until(minute + load.seconds as i64 * 1000).await;
    Report::new(
        load,
        minute,
        &target.received(),
        &servers.usage(&client).await?,
    )
}

/// Adds a tenant with its key and its schedule.
async fn create(
    client: &reqwest::Client,
    server: &str,
    index: usize,
    load: &Load,
    port: u16,
) -> Result<(), Error> {
    let key = format!("key-{index}");
    let hash: String = Sha256::digest(&key)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let mode = match load.window_minutes {
        0 => r#"{"Mode":"OFF"}"#.to_owned(),
        minutes => format!(r#"{{"Mode":"FLEXIBLE","MaximumWindowInMinutes":{minutes}}}"#),
    };
    // Every address from 127.0.0.1 to 127.255.255.254 leads to this machine.
    let host = format!(
        "127.{}.{}.{}",
        index >> 16 & 255,
        index >> 8 & 255,
        (index & 255).clamp(1, 254)
    );
    let schedule = format!(
        r#"{{
            "ScheduleExpression": "cron(* * * * ? *)",
            "FlexibleTimeWindow": {mode},
            "Target": {{ "Url": "http://{host}:{port}/", "Input": "{{}}" }}
        }}"#
    );
    let add_key = client
        .put(format!("{server}/admin/keys/{hash}"))
        .bearer_auth(ADMIN_KEY)
        .body(format!(r#"{{"Tenant":"tenant-{index}"}}"#));
    let add_schedule = client
        .post(format!("{server}/schedules/every-minute"))
        .bearer_auth(&key)
        .body(schedule);
    for call in [add_key, add_schedule] {
        let answer = call.send().await?;
        let status = answer.status();
        if !status.is_success() {
            return Err(format!("status {status}: {}", answer.text().await?).into());
        }
    }
    Ok(())
}
