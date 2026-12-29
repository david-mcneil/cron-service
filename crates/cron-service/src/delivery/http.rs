use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{CONTENT_TYPE, HeaderName};
use reqwest::{Client, Response, StatusCode, redirect, retry};
use serde::de::IgnoredAny;

use super::{Deliver, DeliveryError, TargetPolicy};
use crate::domain::Schedule;

pub const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");
pub const SCHEDULE_NAME: HeaderName = HeaderName::from_static("x-schedule-name");
pub const SCHEDULE_ATTEMPT: HeaderName = HeaderName::from_static("x-schedule-attempt");

/// A connection can be used again only once the answer's body has been read.
/// A target that sends more than this, or takes longer, costs a new connection.
const MAX_IGNORED_BODY: usize = 64 * 1024;
const MAX_IGNORED_BODY_TIME: Duration = Duration::from_secs(1);

/// How long looking up and connecting to a target may take, including TLS. A
/// server whose network drops packets then keeps its slots for this long and
/// not for the whole delivery timeout, and the event can go to another server.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// Idle connections kept per target host.
const MAX_IDLE_CONNECTIONS: usize = 4;

/// Many servers close a connection that has been idle for five seconds or
/// more. An event sent at that moment would be lost, and use up an attempt.
const MAX_IDLE_TIME: Duration = Duration::from_secs(4);

/// Delivers events as HTTP POST requests. A 2xx answer accepts the event.
pub struct HttpTarget {
    client: Client,
    policy: TargetPolicy,
}

impl HttpTarget {
    pub fn new(policy: TargetPolicy, timeout: Duration) -> Result<Self, reqwest::Error> {
        let client = Client::builder()
            .user_agent(concat!("cron-service/", env!("CARGO_PKG_VERSION")))
            .timeout(timeout)
            .connect_timeout(CONNECT_TIMEOUT)
            // The dispatcher retries. A second layer would multiply attempts.
            .retry(retry::never())
            // A redirect could lead to an address that the policy refuses.
            .redirect(redirect::Policy::none())
            // A proxy would look up names itself, which bypasses the policy.
            .no_proxy()
            .dns_resolver(Arc::new(PolicyResolver(policy)))
            .pool_max_idle_per_host(MAX_IDLE_CONNECTIONS)
            .pool_idle_timeout(MAX_IDLE_TIME)
            .build()?;
        Ok(Self { client, policy })
    }
}

#[async_trait]
impl Deliver for HttpTarget {
    async fn deliver(&self, schedule: &Schedule) -> Result<(), DeliveryError> {
        let target = &schedule.request.target;
        // The URL was checked when the schedule was created, but the policy
        // may have become stricter since then. The resolver does not see URLs
        // that contain an address instead of a name.
        self.policy
            .check_url(&target.url)
            .map_err(|error| DeliveryError::Permanent(error.to_string()))?;

        let response = self
            .client
            .post(target.url.clone())
            .header(CONTENT_TYPE, content_type(&target.input))
            .header(IDEMPOTENCY_KEY, schedule.event_id.as_str())
            .header(SCHEDULE_NAME, schedule.name.as_str())
            .header(SCHEDULE_ATTEMPT, schedule.progress.attempts)
            .body(target.input.clone())
            .send()
            .await
            .map_err(|error| describe(&error))?;
        let status = response.status();
        // Only the status matters, so the outcome does not wait for the body.
        tokio::spawn(tokio::time::timeout(
            MAX_IGNORED_BODY_TIME,
            discard_body(response),
        ));
        classify(status)
    }
}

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

fn describe(error: &reqwest::Error) -> DeliveryError {
    tracing::debug!(error = ?error, "delivery failed");
    // A connection that took too long is both of the first two.
    let message = if error.is_connect() {
        "could not connect to the target"
    } else if error.is_timeout() {
        "the target did not answer in time"
    } else {
        "the connection to the target failed"
    };
    DeliveryError::Temporary(message.to_owned())
}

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

/// Looks up host names and drops the addresses that the policy refuses.
///
/// The check is made on the addresses that the connection will use. Checking
/// the name beforehand would leave a gap in which its owner could point it at
/// a different address.
struct PolicyResolver(TargetPolicy);

impl Resolve for PolicyResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let policy = self.0;
        Box::pin(async move {
            let addresses: Vec<_> = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|address| policy.allows(address.ip()))
                .collect();
            if addresses.is_empty() {
                return Err("the host name has no address that is allowed".into());
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::http::HeaderMap;
    use axum::response::Redirect;
    use axum::routing::post;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    use super::*;
    use crate::test_support::test_schedule;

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

    fn local_target() -> HttpTarget {
        HttpTarget::new(TargetPolicy::Any, Duration::from_secs(10)).unwrap()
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
        local_target().deliver(&schedule_to(&url)).await.unwrap();

        let (headers, body) = received.recv().await.unwrap();
        assert_eq!(body, "{}");
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(headers["idempotency-key"], "event-a");
        assert_eq!(headers["x-schedule-name"], "a");
        assert_eq!(headers["x-schedule-attempt"], "2");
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
        target.deliver(&schedule_to(&url)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        target.deliver(&schedule_to(&url)).await.unwrap();
        tokio::time::sleep(MAX_IDLE_TIME + Duration::from_millis(200)).await;
        target.deliver(&schedule_to(&url)).await.unwrap();
        let first = received.recv().await;
        assert_eq!(received.recv().await, first);
        assert_ne!(received.recv().await, first);
    }

    #[tokio::test]
    async fn redirects_are_not_followed() {
        let router = Router::new().route("/", post(async || Redirect::temporary("/other")));
        let url = serve(router).await;
        let result = local_target().deliver(&schedule_to(&url)).await;
        let message = "the target answered with status 307".to_owned();
        assert_eq!(result, Err(DeliveryError::Permanent(message)));
    }

    #[tokio::test]
    async fn slow_and_unreachable_targets_are_temporary_failures() {
        let router = Router::new().route(
            "/",
            post(async || tokio::time::sleep(Duration::from_secs(60)).await),
        );
        let impatient = HttpTarget::new(TargetPolicy::Any, Duration::from_millis(100)).unwrap();
        let slow = impatient.deliver(&schedule_to(&serve(router).await)).await;
        let message = "the target did not answer in time".to_owned();
        assert_eq!(slow, Err(DeliveryError::Temporary(message)));

        // The port is free again once the listener is dropped.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let unreachable = local_target().deliver(&schedule_to(&url)).await;
        let message = "could not connect to the target".to_owned();
        assert_eq!(unreachable, Err(DeliveryError::Temporary(message)));
    }

    /// The listener accepts the connection and never takes part in the TLS
    /// handshake, so the connection is never complete.
    #[tokio::test]
    async fn a_connection_that_hangs_is_given_up_early() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let started = std::time::Instant::now();
        let result = local_target().deliver(&schedule_to(&url)).await;
        let message = "could not connect to the target".to_owned();
        assert_eq!(result, Err(DeliveryError::Temporary(message)));
        let took = started.elapsed();
        assert!(
            took >= CONNECT_TIMEOUT && took < CONNECT_TIMEOUT * 2,
            "{took:?}"
        );
    }

    #[tokio::test]
    async fn a_name_that_resolves_to_a_private_address_is_refused() {
        let resolve = |policy| PolicyResolver(policy).resolve("localhost".parse().unwrap());
        assert!(resolve(TargetPolicy::Any).await.is_ok());
        assert!(resolve(TargetPolicy::Public).await.is_err());
    }

    #[tokio::test]
    async fn the_policy_is_checked_again_at_delivery() {
        let target = HttpTarget::new(TargetPolicy::Public, Duration::from_secs(1)).unwrap();
        let result = target.deliver(&schedule_to("https://10.0.0.1/")).await;
        assert!(matches!(result, Err(DeliveryError::Permanent(_))));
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
}
