//! Sends an event to its target as an HTTP request, and decides what the answer
//! means.
//!
//! Targets belong to tenants, so some are slow, broken or malicious. Much of
//! this file makes sure that such a target cannot hold on to connections, open
//! files or threads of the server for long, and that no request goes to an
//! address that the rules in `policy` refuse.

use std::collections::HashMap;
use std::error::Error;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use reqwest::dns::{Addrs, Resolve, Resolving};
use reqwest::header::{CONNECTION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Response, StatusCode, redirect, retry};
use serde::de::IgnoredAny;
use tokio::time::Instant;
use url::Url;

use super::lookup::{Failed, LookUp, Lookups, look_up};
use super::{Deliver, DeliveryError, HeldSlots, TargetPolicy};
use crate::clock::Clock;
use crate::domain::{Name, Schedule, Target};
use crate::random::Random;
use crate::signing::{Message, Signer, SigningSecret};

pub const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");
pub const SCHEDULE_NAME: HeaderName = HeaderName::from_static("x-schedule-name");
/// The time that the caller asked for, or that the rule of a recurring schedule
/// gives for this run.
pub const SCHEDULE_TIME: HeaderName = HeaderName::from_static("x-schedule-time");
pub const SCHEDULE_ATTEMPT: HeaderName = HeaderName::from_static("x-schedule-attempt");
/// The names of the next three come from the Standard Webhooks specification.
/// This one has the same value as [`IDEMPOTENCY_KEY`].
const WEBHOOK_ID: HeaderName = HeaderName::from_static("webhook-id");
/// When the attempt was made, in seconds. A target can use it to refuse old
/// requests that somebody has recorded and sends again.
const WEBHOOK_TIMESTAMP: HeaderName = HeaderName::from_static("webhook-timestamp");
const WEBHOOK_SIGNATURE: HeaderName = HeaderName::from_static("webhook-signature");

/// A connection can be used again only once the answer's body has been read.
/// A target that sends more than this, or takes longer, costs a new connection.
const MAX_IGNORED_BODY: usize = 64 * 1024;
const MAX_IGNORED_BODY_TIME: Duration = Duration::from_secs(1);

/// How long looking up and connecting to a target may take, including TLS. A
/// server whose network drops packets then keeps its slots for this long and
/// not for the whole delivery timeout, and the event can go to another server.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// Many servers close a connection that has been idle for five seconds or
/// more. An event sent at that moment would be lost, and use up an attempt.
const MAX_IDLE_TIME: Duration = Duration::from_secs(4);

/// How many hosts can have idle connections. Without a limit, events that all
/// go to different hosts could use up the files that the process may have open.
const MAX_KEPT_HOSTS: usize = 100;

tokio::task_local! {
    /// The slots of the delivery that the current task is making. reqwest calls
    /// the resolver in the task that sends the request, and passes it only the
    /// host name.
    static SLOTS: HeldSlots;
}

/// Delivers events as HTTP POST requests. A 2xx answer accepts the event.
pub struct HttpDelivery {
    client: Client,
    policy: Arc<TargetPolicy>,
    signer: Arc<Signer>,
    clock: Arc<dyn Clock>,
    kept_hosts: KeptHosts,
    lookups: Arc<Lookups>,
}

pub struct Settings {
    /// How long a target may take for one delivery.
    pub timeout: Duration,
    /// How many connections to each host are kept for the next events. If that
    /// is less than the deliveries it gets at once, most are not reused.
    pub max_idle: usize,
}

pub struct Dependencies {
    pub policy: Arc<TargetPolicy>,
    pub signer: Arc<Signer>,
    pub clock: Arc<dyn Clock>,
    pub random: Arc<Random>,
}

impl HttpDelivery {
    pub fn new(settings: &Settings, dependencies: Dependencies) -> Result<Self, reqwest::Error> {
        Self::with_look_up(settings, dependencies, look_up)
    }

    /// Also takes the function that looks up a host, so that tests need no name
    /// server.
    fn with_look_up(
        settings: &Settings,
        dependencies: Dependencies,
        look_up: LookUp,
    ) -> Result<Self, reqwest::Error> {
        let Dependencies {
            policy,
            signer,
            clock,
            random,
        } = dependencies;
        let lookups = Arc::new(Lookups::new(look_up));
        let resolver = PolicyResolver {
            policy: policy.clone(),
            lookups: lookups.clone(),
            random,
        };
        let client = Client::builder()
            .user_agent(concat!("cron-service/", env!("CARGO_PKG_VERSION")))
            .timeout(settings.timeout)
            .connect_timeout(CONNECT_TIMEOUT)
            // The dispatcher retries. A second layer would multiply attempts.
            .retry(retry::never())
            // A redirect could lead to an address that the policy refuses.
            .redirect(redirect::Policy::none())
            // A proxy would look up names itself, which bypasses the policy.
            .no_proxy()
            .dns_resolver(Arc::new(resolver))
            .pool_max_idle_per_host(settings.max_idle)
            .pool_idle_timeout(MAX_IDLE_TIME)
            .build()?;
        Ok(Self {
            client,
            policy,
            signer,
            clock,
            kept_hosts: KeptHosts::default(),
            lookups,
        })
    }

    /// The secrets with which the target at `url` can check what is sent to it.
    pub fn secrets(&self, tenant: &Name, url: &Url) -> Vec<SigningSecret> {
        self.signer.secrets(tenant, url)
    }

    /// Sends a signed request once.
    pub async fn send(
        &self,
        tenant: &Name,
        target: &Target,
        id: &str,
        headers: HeaderMap,
        slots: HeldSlots,
    ) -> Result<(), DeliveryError> {
        // The URL was checked when the schedule was created, but the operator
        // may have blocked its host since then. The resolver does not see URLs
        // that contain an address instead of a name.
        self.policy
            .check_url(&target.url)
            .map_err(|error| DeliveryError::Permanent(error.to_string()))?;

        let message = Message {
            tenant,
            url: &target.url,
            id,
            sent_at: self.clock.now(),
            body: &target.input,
        };
        let mut request = self
            .client
            .post(target.url.clone())
            .headers(headers)
            .header(CONTENT_TYPE, content_type(&target.input))
            .header(WEBHOOK_ID, id)
            .header(WEBHOOK_TIMESTAMP, message.sent_at.as_seconds())
            .header(WEBHOOK_SIGNATURE, self.signer.sign(&message))
            .body(target.input.clone());
        if !self.kept_hosts.admit(target.host(), Instant::now()) {
            request = request.header(CONNECTION, "close");
        }
        let response = SLOTS
            .scope(slots.clone(), request.send())
            .await
            .map_err(|error| {
                if error.is_connect()
                    && let Some(name) = target.url.host_str()
                {
                    self.lookups.report_unreachable(name);
                }
                // For some targets, whoever knows the URL can use it. It is
                // therefore as secret as a key.
                describe(&error.without_url())
            })?;
        let status = response.status();
        // Only the status matters, so the outcome does not wait for the body.
        // The slots do. Otherwise targets that never send all of it could use
        // up the files that the process may have open.
        tokio::spawn(async move {
            let _ = tokio::time::timeout(MAX_IGNORED_BODY_TIME, discard_body(response)).await;
            drop(slots);
        });
        classify(status)
    }
}

#[async_trait]
impl Deliver for HttpDelivery {
    async fn deliver(&self, schedule: &Schedule, slots: HeldSlots) -> Result<(), DeliveryError> {
        let id = schedule.event_id();
        let text = |text: String| {
            let value = HeaderValue::try_from(text);
            // Names, IDs and times have no characters that a header cannot have.
            value.map_err(|error| DeliveryError::Permanent(error.to_string()))
        };
        let headers = HeaderMap::from_iter([
            (IDEMPOTENCY_KEY, text(id.to_string())?),
            (SCHEDULE_NAME, text(schedule.name.to_string())?),
            (SCHEDULE_TIME, text(schedule.time().to_string())?),
            (SCHEDULE_ATTEMPT, schedule.progress.attempts.into()),
        ]);
        let target = &schedule.request.target;
        self.send(&schedule.tenant, target, id.as_str(), headers, slots)
            .await
    }
}

/// The hosts whose connections are kept for the next event, with the time of
/// the last one.
#[derive(Default)]
struct KeptHosts(Mutex<HashMap<String, Instant>>);

impl KeptHosts {
    /// Whether to keep the connection of an event that is sent to `host` now.
    /// If there is no room, the connection closes after its answer.
    fn admit(&self, host: &str, now: Instant) -> bool {
        let mut hosts = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(last_used) = hosts.get_mut(host) {
            *last_used = now;
            return true;
        }
        if hosts.len() >= MAX_KEPT_HOSTS {
            hosts.retain(|_, last_used| now.duration_since(*last_used) < MAX_IDLE_TIME);
        }
        if hosts.len() >= MAX_KEPT_HOSTS {
            return false;
        }
        hosts.insert(host.to_owned(), now);
        true
    }
}

/// Reads what is left of an answer, because the connection can only be used
/// again after that. If there is too much, a new connection costs less.
async fn discard_body(mut response: Response) {
    let mut left = MAX_IGNORED_BODY;
    while let Ok(Some(chunk)) = response.chunk().await {
        match left.checked_sub(chunk.len()) {
            Some(rest) => left = rest,
            None => return,
        }
    }
}

fn content_type(input: &str) -> &'static str {
    if serde_json::from_str::<IgnoredAny>(input).is_ok() {
        "application/json"
    } else {
        "text/plain; charset=utf-8"
    }
}

/// What the owner of a schedule gets to know about a failed attempt. The
/// details are only for the log.
fn describe(error: &reqwest::Error) -> DeliveryError {
    tracing::debug!(error = ?error, "delivery failed");
    // A connection that took too long is both of the first two.
    let message = if error.is_connect() {
        describe_connect(error)
    } else if error.is_timeout() {
        "the target did not answer in time"
    } else {
        "the connection to the target failed"
    };
    DeliveryError::Temporary(message.to_owned())
}

/// Why there is no connection, for the person who chose the target.
fn describe_connect(error: &reqwest::Error) -> &'static str {
    let causes = || std::iter::successors(error.source(), |&cause| cause.source());
    if causes().any(|cause| cause.is::<NoUsableAddress>()) {
        // Does not say which of the two, or callers could find out which names
        // exist in the network of this service.
        return "the host name of the target could not be looked up, or has no public address";
    }
    if error.is_timeout() {
        return "could not connect to the target in time";
    }
    let kind = causes().find_map(|cause| cause.downcast_ref().map(kind_of));
    match kind {
        Some(io::ErrorKind::ConnectionRefused) => "the target refused the connection",
        // What the TLS library reports.
        Some(io::ErrorKind::InvalidData) => {
            "could not make a secure connection to the target; its certificate may be invalid"
        }
        _ => "could not connect to the target",
    }
}

/// Errors of the TLS library come inside another I/O error, which says nothing.
fn kind_of(error: &io::Error) -> io::ErrorKind {
    let inner = error.get_ref().and_then(|inner| inner.downcast_ref());
    inner.map_or_else(|| error.kind(), kind_of)
}

/// Decides whether the target has accepted an event, and if not, whether
/// another attempt could help.
fn classify(status: StatusCode) -> Result<(), DeliveryError> {
    if status.is_success() {
        return Ok(());
    }
    let message = format!("the target answered with status {}", status.as_u16());
    let temporary = status.is_server_error()
        || matches!(
            status,
            StatusCode::REQUEST_TIMEOUT
                | StatusCode::CONFLICT
                | StatusCode::TOO_EARLY
                | StatusCode::TOO_MANY_REQUESTS
        );
    Err(if temporary {
        DeliveryError::Temporary(message)
    } else {
        DeliveryError::Permanent(message)
    })
}

/// Drops the addresses of a host that the policy refuses, and mixes the others.
///
/// The check is made on the addresses that the connection will use. Checking
/// the name beforehand would leave a gap in which its owner could point it at
/// a different address.
struct PolicyResolver {
    policy: Arc<TargetPolicy>,
    lookups: Arc<Lookups>,
    random: Arc<Random>,
}

#[derive(Debug, thiserror::Error)]
#[error("the host name has no address that can be used")]
struct NoUsableAddress;

impl Resolve for PolicyResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> Resolving {
        let (policy, lookups) = (self.policy.clone(), self.lookups.clone());
        let slots = SLOTS.try_with(HeldSlots::clone);
        let random = self.random.clone();
        Box::pin(async move {
            let addresses = lookups.addresses(name.as_str(), slots?).await;
            let addresses = addresses.map_err(|Failed| NoUsableAddress)?;
            let allowed = addresses.iter().copied();
            let mut allowed: Vec<_> = allowed.filter(|a| policy.allows(a.ip())).collect();
            let Some(first) = allowed.first().copied() else {
                return Err(NoUsableAddress.into());
            };
            // Connections go to the first one that works. Name servers change
            // the order with every answer to spread the load, but an answer is
            // used many times here. The system knows whether IPv4 or IPv6 is
            // better to try first, so that stays.
            random.shuffle(&mut allowed);
            allowed.sort_by_key(|address| address.is_ipv6() != first.is_ipv6());
            Ok(Box::new(allowed.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use axum::Router;
    use axum::response::Redirect;
    use axum::routing::post;
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    use super::*;
    use crate::clock::TokioClock;
    use crate::delivery::AllowedAddresses;
    use crate::domain::retry_delay;
    use crate::signing::SigningKey;
    use crate::test_support::{name, seconds, test_schedule};

    /// Starts a server and returns its address.
    async fn serve(router: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await });
        format!("http://{address}")
    }

    fn schedule_to(url: &str) -> Schedule {
        let mut schedule = test_schedule("a");
        schedule.request.target.url = url.parse().unwrap();
        schedule.progress.attempts = 2;
        schedule
    }

    fn no_slots() -> HeldSlots {
        Arc::new(())
    }

    fn random() -> Arc<Random> {
        Arc::new(Random::from_seed(1))
    }

    fn any() -> Arc<TargetPolicy> {
        TargetPolicy::with(AllowedAddresses::Any)
    }

    fn public() -> Arc<TargetPolicy> {
        TargetPolicy::with(AllowedAddresses::Public)
    }

    const TEN_SECONDS: Duration = Duration::from_secs(10);

    fn new_delivery(policy: Arc<TargetPolicy>, timeout: Duration, look_up: LookUp) -> HttpDelivery {
        let max_idle = 10;
        with_settings(policy, &Settings { timeout, max_idle }, look_up)
    }

    fn with_settings(
        policy: Arc<TargetPolicy>,
        settings: &Settings,
        look_up: LookUp,
    ) -> HttpDelivery {
        let dependencies = Dependencies {
            policy,
            signer: Arc::new(signer()),
            clock: Arc::new(TokioClock::starting_at(seconds(5000))),
            random: random(),
        };
        HttpDelivery::with_look_up(settings, dependencies, look_up).unwrap()
    }

    fn signer() -> Signer {
        Signer::new(vec![
            SigningKey::try_from("01".repeat(32).as_str()).unwrap(),
        ])
    }

    fn local_target() -> HttpDelivery {
        new_delivery(any(), TEN_SECONDS, look_up)
    }

    #[tokio::test]
    async fn sends_the_input_with_identifying_headers() {
        let (sender, mut received) = mpsc::channel::<(HeaderMap, String)>(1);
        let router = Router::new().route(
            "/hook",
            post(async move |headers: HeaderMap, body: String| {
                sender.send((headers, body)).await.unwrap();
            }),
        );
        let url = serve(router).await + "/hook";
        local_target()
            .deliver(&schedule_to(&url), no_slots())
            .await
            .unwrap();

        let (headers, body) = received.recv().await.unwrap();
        assert_eq!(body, "{}");
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(headers["idempotency-key"], "ida");
        assert_eq!(headers["x-schedule-name"], "a");
        assert_eq!(headers["x-schedule-time"], "1970-01-01T00:16:40.000Z");
        assert_eq!(headers["x-schedule-attempt"], "2");

        assert_eq!(headers["webhook-id"], headers["idempotency-key"]);
        // When it was sent, and not when it was due.
        assert_eq!(headers["webhook-timestamp"], "5000");
        let signed = signer().sign(&Message {
            tenant: &name("acme"),
            url: &url.parse().unwrap(),
            id: "ida",
            sent_at: seconds(5000),
            body: "{}",
        });
        assert_eq!(headers["webhook-signature"], signed);
    }

    #[tokio::test]
    async fn a_connection_is_reused_unless_it_has_been_idle_for_long() {
        use axum::extract::ConnectInfo;
        use std::net::SocketAddr;

        let (sender, mut received) = mpsc::channel(3);
        let router = Router::new().route(
            "/",
            post(async move |ConnectInfo(from): ConnectInfo<SocketAddr>| {
                sender.send(from).await.unwrap();
                "x".repeat(10_000)
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let service = router.into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, service).await });

        let target = local_target();
        target
            .deliver(&schedule_to(&url), no_slots())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        target
            .deliver(&schedule_to(&url), no_slots())
            .await
            .unwrap();
        tokio::time::sleep(MAX_IDLE_TIME + Duration::from_millis(200)).await;
        target
            .deliver(&schedule_to(&url), no_slots())
            .await
            .unwrap();
        let first = received.recv().await;
        assert_eq!(received.recv().await, first);
        assert_ne!(received.recv().await, first);
    }

    #[tokio::test]
    async fn redirects_are_not_followed() {
        let router = Router::new().route("/", post(async || Redirect::temporary("/other")));
        let url = serve(router).await;
        let result = local_target().deliver(&schedule_to(&url), no_slots()).await;
        let message = "the target answered with status 307".to_owned();
        assert_eq!(result, Err(DeliveryError::Permanent(message)));
    }

    #[tokio::test]
    async fn slow_and_unreachable_targets_are_temporary_failures() {
        let router = Router::new().route(
            "/",
            post(async || tokio::time::sleep(Duration::from_secs(60)).await),
        );
        let impatient = new_delivery(any(), Duration::from_millis(100), look_up);
        let slow = impatient
            .deliver(&schedule_to(&serve(router).await), no_slots())
            .await;
        let message = "the target did not answer in time".to_owned();
        assert_eq!(slow, Err(DeliveryError::Temporary(message)));

        // The port is free again once the listener is dropped.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let unreachable = local_target().deliver(&schedule_to(&url), no_slots()).await;
        let message = "the target refused the connection".to_owned();
        assert_eq!(unreachable, Err(DeliveryError::Temporary(message)));
    }

    /// The listener accepts the connection and never takes part in the TLS
    /// handshake, so the connection is never complete.
    #[tokio::test]
    async fn a_connection_that_hangs_is_given_up_early() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let started = std::time::Instant::now();
        let result = local_target().deliver(&schedule_to(&url), no_slots()).await;
        let message = "could not connect to the target in time".to_owned();
        assert_eq!(result, Err(DeliveryError::Temporary(message)));
        let took = started.elapsed();
        assert!(
            took >= CONNECT_TIMEOUT && took < CONNECT_TIMEOUT * 2,
            "{took:?}"
        );
    }

    #[tokio::test]
    async fn a_name_that_resolves_to_a_private_address_is_refused() {
        let resolve = |policy| {
            let lookups = Arc::new(Lookups::new(look_up));
            let resolver = PolicyResolver {
                policy,
                lookups,
                random: random(),
            };
            SLOTS.sync_scope(no_slots(), || {
                resolver.resolve("localhost".parse().unwrap())
            })
        };
        assert!(resolve(any()).await.is_ok());
        assert!(resolve(public()).await.is_err());
    }

    #[tokio::test]
    async fn only_some_hosts_keep_their_connections() {
        let (sender, mut received) = mpsc::channel::<HeaderMap>(1);
        let router = Router::new().route(
            "/",
            post(async move |headers: HeaderMap| sender.send(headers).await.unwrap()),
        );
        let schedule = schedule_to(&serve(router).await);
        let target = local_target();
        let now = Instant::now();
        for number in 0..MAX_KEPT_HOSTS {
            assert!(target.kept_hosts.admit(&format!("{number}.example"), now));
        }
        target.deliver(&schedule, no_slots()).await.unwrap();
        assert_eq!(received.recv().await.unwrap()["connection"], "close");

        // The others have not been used for a while and make room.
        let later = now + MAX_IDLE_TIME;
        assert!(target.kept_hosts.admit("0.example", later));
        assert!(target.kept_hosts.admit("new.example", later));
        assert_eq!(target.kept_hosts.0.lock().unwrap().len(), 2);
        target.deliver(&schedule, no_slots()).await.unwrap();
        assert!(!received.recv().await.unwrap().contains_key("connection"));
    }

    #[tokio::test]
    async fn an_unfinished_answer_keeps_its_slots_for_a_while() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = stream.read(&mut [0; 4096]).await.unwrap();
            let start = b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\n";
            stream.write_all(start).await.unwrap();
            std::future::pending::<()>().await;
        });
        let slots = no_slots();
        let started = std::time::Instant::now();
        let result = local_target()
            .deliver(&schedule_to(&url), slots.clone())
            .await;
        assert_eq!(result, Ok(()));
        assert!(started.elapsed() < MAX_IGNORED_BODY_TIME);
        assert_eq!(Arc::strong_count(&slots), 2);
        while Arc::strong_count(&slots) > 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(started.elapsed() >= MAX_IGNORED_BODY_TIME);
    }

    #[tokio::test]
    async fn as_many_connections_as_deliveries_are_reused() {
        use axum::extract::ConnectInfo;
        use std::collections::HashSet;
        use std::sync::Mutex;
        use tokio::sync::Barrier;

        // Nobody gets an answer until all ten have asked, so each round needs
        // ten connections.
        let (seen, all_here) = (Arc::new(Mutex::new(HashSet::new())), Barrier::new(10));
        let (connections, all_here) = (seen.clone(), Arc::new(all_here));
        let router = Router::new().route(
            "/",
            post(async move |ConnectInfo(from): ConnectInfo<SocketAddr>| {
                connections.lock().unwrap().insert(from);
                all_here.wait().await;
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let service = router.into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, service).await });

        let (target, schedule) = (local_target(), schedule_to(&url));
        for _ in 0..5 {
            let round = (0..10).map(|_| target.deliver(&schedule, no_slots()));
            for result in futures_util::future::join_all(round).await {
                result.unwrap();
            }
            // Until all connections are idle again.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(seen.lock().unwrap().len(), 10);
    }

    #[tokio::test]
    async fn a_lookup_keeps_its_slots_until_it_ends() {
        static MAY_END: AtomicBool = AtomicBool::new(false);
        fn hang(_: &str) -> io::Result<Vec<SocketAddr>> {
            while !MAY_END.load(Relaxed) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(io::ErrorKind::TimedOut.into())
        }
        let target = new_delivery(any(), TEN_SECONDS, hang);
        let slots = no_slots();
        let schedule = schedule_to("http://hanging.example/");
        let delivery = target.deliver(&schedule, slots.clone());
        let waited = tokio::time::timeout(Duration::from_millis(200), delivery).await;
        let holders = Arc::strong_count(&slots);
        // Before any check, because a test that fails waits for the thread.
        MAY_END.store(true, Relaxed);
        // Nobody waited any more, and the thread was still busy.
        assert!(waited.is_err());
        assert_eq!(holders, 2);
        while Arc::strong_count(&slots) > 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn the_policy_is_checked_again_at_delivery() {
        let target = new_delivery(public(), Duration::from_secs(1), look_up);
        let result = target
            .deliver(&schedule_to("https://10.0.0.1/"), no_slots())
            .await;
        assert!(matches!(result, Err(DeliveryError::Permanent(_))));
    }

    #[tokio::test]
    async fn an_error_says_what_is_wrong_with_the_target() {
        fn local(name: &str) -> io::Result<Vec<SocketAddr>> {
            match name {
                "local.example" => Ok(vec![SocketAddr::from(([127, 0, 0, 1], 0))]),
                _ => Err(io::ErrorKind::NotFound.into()),
            }
        }
        let error_from = async |policy, url: &str| {
            let target = new_delivery(policy, Duration::from_secs(5), local);
            let schedule = schedule_to(url);
            let result = target.deliver(&schedule, no_slots()).await;
            result.unwrap_err().to_string()
        };
        // It answers without TLS.
        let url = serve(Router::new()).await.replace("http:", "https:");
        let error = error_from(any(), &url).await;
        assert!(error.contains("secure connection"), "{error}");

        // The same answer for both keeps the names of internal hosts private.
        let unknown = error_from(public(), "https://unknown.example/").await;
        let internal = error_from(public(), "https://local.example/").await;
        assert!(unknown.contains("looked up"), "{unknown}");
        assert_eq!(unknown, internal);
    }

    #[tokio::test]
    async fn every_address_of_a_host_gets_connections() {
        fn several(_: &str) -> io::Result<Vec<SocketAddr>> {
            let addresses = ["[::1]:0", "127.0.0.1:0", "[::2]:0", "127.0.0.2:0"];
            Ok(addresses.map(|address| address.parse().unwrap()).into())
        }
        let resolver = PolicyResolver {
            policy: any(),
            lookups: Arc::new(Lookups::new(several)),
            random: random(),
        };
        let mut firsts = std::collections::BTreeSet::new();
        for _ in 0..50 {
            let name = "some.example".parse().unwrap();
            let addresses = SLOTS.sync_scope(no_slots(), || resolver.resolve(name));
            let addresses: Vec<_> = addresses.await.unwrap().collect();
            // Those of the kind that the system put first still come first.
            let is_ipv6: Vec<_> = addresses.iter().map(SocketAddr::is_ipv6).collect();
            assert_eq!(is_ipv6, [true, true, false, false]);
            firsts.insert(addresses[0]);
        }
        assert_eq!(firsts.len(), 2);
    }

    #[test]
    fn statuses_decide_whether_to_retry() {
        let is_temporary = |status: u16| {
            let status = StatusCode::from_u16(status).unwrap();
            matches!(classify(status), Err(DeliveryError::Temporary(_)))
        };
        for status in [408, 409, 425, 429, 500, 502, 503, 504] {
            assert!(is_temporary(status), "{status}");
        }
        for status in [301, 400, 401, 403, 404, 410, 422] {
            assert!(!is_temporary(status), "{status}");
        }
        assert_eq!(classify(StatusCode::ACCEPTED), Ok(()));
    }

    #[test]
    fn the_content_type_depends_on_the_input() {
        assert_eq!(content_type(r#"{"a":1}"#), "application/json");
        assert_eq!(content_type("hello"), "text/plain; charset=utf-8");
    }

    /// Its addresses may have changed, so a retry asks again. The other attempts of
    /// that moment do not, or a host that is down would keep the name server busy.
    #[tokio::test]
    async fn a_host_is_looked_up_again_after_it_could_not_be_reached() {
        use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

        static LOOKUPS: AtomicU32 = AtomicU32::new(0);
        fn local(_: &str) -> io::Result<Vec<SocketAddr>> {
            LOOKUPS.fetch_add(1, SeqCst);
            Ok(vec![SocketAddr::from(([127, 0, 0, 1], 0))])
        }
        // Without idle connections, every delivery needs an address.
        let settings = Settings {
            timeout: Duration::from_secs(5),
            max_idle: 0,
        };
        let target = with_settings(any(), &settings, local);
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let unreachable = closed.local_addr().unwrap().port();
        drop(closed);
        let url = serve(Router::new().route("/", post(async || "ok"))).await;
        let works = url.parse::<reqwest::Url>().unwrap().port().unwrap();
        let deliver = async |port: u16| {
            let schedule = schedule_to(&format!("http://some.example:{port}/"));
            let result = target.deliver(&schedule, no_slots()).await;
            assert_eq!(result.is_ok(), port == works, "{result:?}");
            LOOKUPS.load(SeqCst)
        };
        assert_eq!([deliver(works).await, deliver(works).await], [1, 1]);

        let started = Instant::now();
        for _ in 0..100 {
            deliver(unreachable).await;
        }
        // A slow computer can take longer than it takes until the next lookup.
        let most = 1 + started.elapsed().as_millis().div_ceil(500);
        let lookups = deliver(unreachable).await;
        assert!(u128::from(lookups) <= most + 1, "{lookups}");

        tokio::time::sleep(retry_delay(1, 0.0)).await;
        assert_eq!(deliver(works).await, lookups + 1);
    }
}
