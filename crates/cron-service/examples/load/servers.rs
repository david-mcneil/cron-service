//! The servers under test. They run in a process of their own, so that its use
//! of the processor and of memory is theirs alone.

use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use cron_service::{Config, Server, table_schema};
use kv::{KvStore, MemoryStore};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines, stdin};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::store::SlowStore;
use crate::{ADMIN_KEY, Error, ServerOptions};

/// What Linux counts processor time in.
const TICKS_PER_SECOND: f64 = 100.0;

/// Commands to the process with the servers, one to a line.
const STOP: &str = "stop";
const USAGE: &str = "usage";

/// The process with the servers.
pub struct Servers {
    /// Ends when this is dropped.
    _process: Child,
    commands: ChildStdin,
    answers: Lines<BufReader<ChildStdout>>,
    urls: Vec<String>,
    /// What the servers had used and reported before the measurement.
    before: Usage,
}

/// What the servers have used, all together and since they started.
#[derive(Clone, Default)]
pub struct Usage {
    pub cpu_seconds: f64,
    pub peak_memory_mb: f64,
    /// Lines of the metrics with their values, added up over the servers.
    pub metrics: Vec<(String, f64)>,
}

impl Servers {
    pub async fn start(options: &ServerOptions) -> Result<Self, Error> {
        let mut command = Command::new(std::env::current_exe()?);
        command
            .arg("serve")
            .args(["--servers", &options.servers.to_string()])
            .args(["--store-ms", &options.store_ms.to_string()]);
        if let Some(limit) = options.shard_writes {
            command.args(["--shard-writes", &limit.to_string()]);
        }
        let mut process = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let commands = process.stdin.take().ok_or("no input")?;
        let mut answers = BufReader::new(process.stdout.take().ok_or("no output")?).lines();
        let mut urls = Vec::new();
        while urls.len() < options.servers {
            urls.push(
                answers
                    .next_line()
                    .await?
                    .ok_or("the servers did not start")?,
            );
        }
        Ok(Self {
            _process: process,
            commands,
            answers,
            urls,
            before: Usage::default(),
        })
    }

    /// The server for one tenant. All of them accept calls.
    pub fn url_of(&self, tenant: usize) -> &str {
        &self.urls[tenant % self.urls.len()]
    }

    pub async fn start_measuring(&mut self, client: &reqwest::Client) -> Result<(), Error> {
        self.before = self.usage(client).await?;
        Ok(())
    }

    /// Stops the first server and leaves the others.
    pub async fn stop_first(&mut self) -> Result<(), Error> {
        self.command(STOP).await?;
        self.urls.remove(0);
        Ok(())
    }

    async fn command(&mut self, command: &str) -> Result<(), Error> {
        let line = format!("{command}\n");
        Ok(self.commands.write_all(line.as_bytes()).await?)
    }

    /// What has been used since the measurement started.
    pub async fn usage(&mut self, client: &reqwest::Client) -> Result<Usage, Error> {
        self.command(USAGE).await?;
        let answer = self.answers.next_line().await?;
        let answer = answer.ok_or("the servers have stopped")?;
        let (cpu, memory) = answer.split_once(' ').ok_or("a bad answer")?;
        let mut usage = Usage {
            cpu_seconds: cpu.parse::<f64>()? - self.before.cpu_seconds,
            peak_memory_mb: memory.parse()?,
            metrics: Vec::new(),
        };
        for url in &self.urls {
            let text = client.get(format!("{url}/metrics")).send().await?;
            for line in text.text().await?.lines() {
                let Some((name, value)) = line.rsplit_once(' ') else {
                    continue;
                };
                let (Ok(value), false) = (value.parse::<f64>(), line.starts_with('#')) else {
                    continue;
                };
                match usage.metrics.iter_mut().find(|(known, _)| known == name) {
                    Some((_, sum)) => *sum += value,
                    None => usage.metrics.push((name.to_owned(), value)),
                }
            }
        }
        for (name, value) in &mut usage.metrics {
            let before = self.before.metrics.iter().find(|(known, _)| known == name);
            *value -= before.map_or(0.0, |(_, value)| *value);
        }
        Ok(usage)
    }
}

/// How much processor time this process has used.
fn cpu_seconds() -> Result<f64, Error> {
    let stat = std::fs::read_to_string("/proc/self/stat")?;
    // The name of the program can contain spaces, and ends with a bracket.
    let fields = stat.rsplit(')').next().unwrap_or_default();
    let used = fields.split_whitespace().skip(11).take(2);
    let ticks = used.map(str::parse::<f64>).sum::<Result<f64, _>>()?;
    Ok(ticks / TICKS_PER_SECOND)
}

fn peak_memory_mb() -> Result<f64, Error> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let peak = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:")?.strip_suffix("kB"))
        .ok_or("no peak of memory")?;
    Ok(peak.trim().parse::<f64>()? / 1024.0)
}

/// What the `serve` command does: prints the URL of each server, and then does
/// what the lines of input say.
pub async fn serve(options: &ServerOptions) -> Result<(), Error> {
    let store: Arc<dyn KvStore> = Arc::new(SlowStore::new(
        MemoryStore::new(table_schema("load")),
        Duration::from_millis(options.store_ms),
        options.shard_writes,
    ));
    let mut servers = Vec::new();
    for _ in 0..options.servers {
        let server = Server::start_on(config()?, store.clone()).await?;
        println!("http://{}", server.address());
        servers.push(server);
    }
    let mut commands = BufReader::new(stdin()).lines();
    while let Some(command) = commands.next_line().await? {
        if command == USAGE {
            println!("{} {}", cpu_seconds()?, peak_memory_mb()?);
        } else if command == STOP && !servers.is_empty() {
            tokio::spawn(servers.remove(0).stop());
        }
    }
    Ok(())
}

/// The defaults, except that targets on this machine are allowed and the API
/// takes many calls.
fn config() -> Result<Config, Error> {
    let admin_key: String = Sha256::digest(ADMIN_KEY)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let signing_key = "0123456789abcdef".repeat(4);
    Ok(Config::parse(&format!(
        r#"
        listen = "127.0.0.1:0"
        store = {{ kind = "memory" }}
        admin_keys = ["{admin_key}"]
        signing_keys = ["{signing_key}"]
        delivery = {{ allow_any_address = true, require_registered_targets = false }}
        "#
    ))?)
}
