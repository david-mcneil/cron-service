//! Everything that the page runs: some servers, the store that they share, the
//! targets and the clock.
//!
//! The clock stands still except in [`Command::Pass`]. So the page decides how fast
//! time passes, and can stop it to have a look.

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use axum::body::{Body, to_bytes};
use axum::http::Request;
use cron_service::try_it::{Load, SimulatedClock, SimulatedServer, StoredSchedule, Table};
use cron_service::{Config, table_schema};
use kv::MemoryStore;
use serde::{Deserialize, Serialize};
use tokio::runtime::{Builder, Runtime};
use tokio::task::yield_now;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

use crate::contents::Contents;
use crate::happenings::{Happening, Happenings, TimedHappening};
use crate::store::{Connection, SharedStore, StoreBehavior};
use crate::targets::{Client, TargetBehavior, Targets};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// The tenants of the page. The API key of each is its name.
const TENANTS: [&str; 3] = ["acme", "globex", "initech"];

/// How often everything that can go on without time passing gets a turn. A call to
/// the API needs a few of them.
const TURNS: usize = 200;

/// What the page can ask for.
#[derive(Debug, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Command {
    /// Begins again. `now` is in milliseconds since 1970.
    Start {
        now: i64,
        servers: usize,
    },
    /// Lets time pass.
    Pass {
        milliseconds: u64,
    },
    /// Sends a request to the API of a server. The answer is a happening with the
    /// same `id`, which can come later.
    Call {
        id: u64,
        server: usize,
        method: String,
        path: String,
        key: String,
        body: String,
    },
    AddServer,
    StopServer {
        server: usize,
    },
    KillServer {
        server: usize,
    },
    SetTarget {
        host: String,
        behavior: TargetBehavior,
    },
    /// Breaks or repairs the network between one server and one target.
    SetNetwork {
        server: usize,
        host: String,
        works: bool,
    },
    SetStore {
        behavior: StoreBehavior,
    },
    /// Changes nothing. The view after it has everything that is stored.
    Look,
}

/// What the page draws.
#[derive(Debug, Serialize)]
pub struct View {
    pub now: i64,
    pub servers: Vec<ServerView>,
    /// For each shard, the number of the server that polls it.
    pub shards: Vec<Option<usize>>,
    pub schedules: Vec<StoredSchedule>,
    pub store: StoreBehavior,
    pub happenings: Vec<TimedHappening>,
    /// Only after [`Command::Look`], because it can be large.
    pub contents: Option<Contents>,
}

#[derive(Debug, Serialize)]
pub struct ServerView {
    /// The name that it has in the table.
    pub id: String,
    pub state: ServerState,
    pub load: Load,
    /// Pairs of a tenant and a host with a path that keeps failing.
    pub paused: Vec<(String, String)>,
    pub reads: u64,
    pub writes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ServerState {
    Runs,
    /// It was asked to stop, and hands over its shards.
    Stops,
    Stopped,
    Killed,
}

struct Server {
    server: SimulatedServer,
    state: ServerState,
    store: Arc<Connection>,
    /// Ends the answers in progress.
    killed: CancellationToken,
}

pub struct World {
    runtime: Runtime,
    clock: SimulatedClock,
    store: Arc<SharedStore>,
    targets: Arc<Targets>,
    happenings: Arc<Happenings>,
    /// Those that have ended stay, so that a server keeps its number.
    servers: Vec<Server>,
    /// Whether the next view has everything that is stored.
    is_looked_into: bool,
}

impl World {
    pub fn new(now: i64, servers: usize) -> Result<Self, Error> {
        let runtime = Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()?;
        let clock = runtime.block_on(async { SimulatedClock::starting_at(now) });
        let store_clock = clock.clone();
        let store = MemoryStore::new(table_schema("page")).with_clock(move || {
            UNIX_EPOCH + Duration::from_millis(store_clock.now().unsigned_abs())
        });
        let happenings = Arc::new(Happenings::new(clock.clone()));
        let mut world = Self {
            runtime,
            clock,
            store: Arc::new(SharedStore::new(store)),
            targets: Arc::new(Targets::new(happenings.clone())),
            happenings,
            servers: Vec::new(),
            is_looked_into: false,
        };
        for _ in 0..servers {
            world.add_server()?;
        }
        Ok(world)
    }

    /// Does what the page asks for.
    pub fn run(&mut self, command: Command) -> Result<(), Error> {
        self.is_looked_into = matches!(command, Command::Look);
        match command {
            // It must not let anything go on that waits for the next command.
            Command::Look => return Ok(()),
            Command::Start { now, servers } => *self = Self::new(now, servers)?,
            Command::Pass { milliseconds } => self.pass(Duration::from_millis(milliseconds)),
            Command::Call {
                id,
                server,
                method,
                path,
                key,
                body,
            } => {
                let request = Request::builder()
                    .method(method.as_str())
                    .uri(path)
                    .header("Authorization", format!("Bearer {key}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(body))?;
                self.call(id, server, request)?;
            }
            Command::AddServer => self.add_server()?,
            Command::StopServer { server } => {
                let server = self.running(server)?;
                server.server.stop();
                server.state = ServerState::Stops;
            }
            Command::KillServer { server } => {
                let server = self.running(server)?;
                server.server.kill();
                server.killed.cancel();
                server.state = ServerState::Killed;
            }
            Command::SetTarget { host, behavior } => self.targets.set_behavior(host, behavior),
            Command::SetNetwork {
                server,
                host,
                works,
            } => self.targets.set_network(server, host, works),
            Command::SetStore { behavior } => self.store.set_behavior(behavior),
        }
        self.settle();
        Ok(())
    }

    fn pass(&self, time: Duration) {
        self.runtime
            .block_on(async { tokio::time::sleep(time).await });
    }

    /// Lets everything go on that does not wait for time to pass.
    fn settle(&mut self) {
        self.runtime.block_on(async {
            for _ in 0..TURNS {
                yield_now().await;
            }
        });
        for (number, server) in self.servers.iter_mut().enumerate() {
            if server.state == ServerState::Stops && server.server.has_stopped() {
                server.state = ServerState::Stopped;
                self.happenings.add(Happening::Stopped { server: number });
            }
        }
    }

    fn add_server(&mut self) -> Result<(), Error> {
        let number = self.servers.len();
        let store = Arc::new(Connection::new(self.store.clone()));
        let client = Arc::new(Client {
            server: number,
            targets: self.targets.clone(),
        });
        let keys = TENANTS.map(|tenant| (tenant, tenant));
        let server = self.runtime.block_on(SimulatedServer::start(
            Config::parse(include_str!("../config.toml"))?,
            store.clone(),
            &self.clock,
            number as u64 + 1,
            client,
            &keys,
        ))?;
        self.servers.push(Server {
            server,
            state: ServerState::Runs,
            store,
            killed: CancellationToken::new(),
        });
        Ok(())
    }

    /// A server that has not been stopped or killed. A server that stops can still
    /// be killed.
    fn running(&mut self, server: usize) -> Result<&mut Server, Error> {
        let server = self.servers.get_mut(server);
        server
            .filter(|server| matches!(server.state, ServerState::Runs | ServerState::Stops))
            .ok_or_else(|| "this server does not run".into())
    }

    fn call(&mut self, id: u64, server: usize, request: Request<Body>) -> Result<(), Error> {
        let server = self.running(server)?;
        let (router, killed) = (server.server.router(), server.killed.clone());
        let happenings = self.happenings.clone();
        self.runtime.spawn(async move {
            let answer = async {
                let Ok(answer) = router.oneshot(request).await;
                let status = answer.status().as_u16();
                let body = to_bytes(answer.into_body(), usize::MAX).await;
                let body = String::from_utf8_lossy(&body.unwrap_or_default()).into_owned();
                Happening::Answered { id, status, body }
            };
            let happening = killed.run_until_cancelled(answer).await;
            happenings.add(happening.unwrap_or(Happening::Unanswered { id }));
        });
        Ok(())
    }

    /// The present state, and what has happened since the last view.
    pub fn view(&self) -> Result<View, Error> {
        let store = self.store.always_working();
        let table = Table::read(store.clone(), &self.clock, &TENANTS);
        let table = self.runtime.block_on(table)?;
        let contents = match self.is_looked_into {
            true => Some(self.runtime.block_on(Contents::read(&store))?),
            false => None,
        };
        let number_of = |id: String| {
            let mut servers = self.servers.iter();
            servers.position(|server| server.server.id() == id)
        };
        let servers = self.servers.iter().map(|server| {
            let (reads, writes) = server.store.calls();
            ServerView {
                id: server.server.id().to_owned(),
                state: server.state,
                load: server.server.load(),
                paused: server.server.paused(),
                reads,
                writes,
            }
        });
        Ok(View {
            now: self.clock.now(),
            servers: servers.collect(),
            shards: table
                .shards
                .into_iter()
                .map(|owner| owner.and_then(number_of))
                .collect(),
            schedules: table.schedules,
            store: self.store.behavior(),
            happenings: self.happenings.take(),
            contents,
        })
    }
}
