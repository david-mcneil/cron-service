//! The HTTP API: its routes, and the checks that come before any work is done
//! for a caller.
//!
//! The checks are, cheapest first: is there room on this server, is the API key
//! valid, and is the tenant within its limits. A tenant is a customer of the
//! service. In this order, a server that gets too many calls spends little on
//! those that it refuses. The routes under `/admin` are for operators. They
//! take other keys and have no limits for a tenant.

mod admin;
#[cfg(test)]
mod any_call_tests;
mod auth;
#[cfg(test)]
mod contract;
mod error;
mod failure_messages;
mod json;
#[cfg(test)]
mod openapi;
mod request_body;
mod strict_json;
mod targets;
#[cfg(test)]
mod test_server;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Extension, Path, Query, Request, State};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::api_keys::ApiKeys;
use crate::domain::{KeyHash, MAX_INPUT_BYTES, Name};
use crate::failure_messages::MessageSettings;
use crate::host_rules::HostRules;
use crate::metrics::Metrics;
use crate::rate_limit::RateLimits;
use crate::service::{ScheduleService, ServiceError};
use crate::settings::{milliseconds, require, require_at_most, require_positive};
use crate::slots::{Slot, Slots};
use crate::targets::Targets;

use error::ApiError;
use json::{
    ListRequest, ListSchedulesBody, ListSchedulesQuery, ScheduleBody, ScheduleRequestBody,
    SigningSecretsBody, SigningSecretsQuery,
};

/// How many schedules a list call may read for each request that it counts as.
/// Without this, a tenant within its rate limit could cause a hundred times as
/// many reads, and use up what the table allows for all tenants.
const READS_PER_REQUEST: usize = 10;

/// How much input a call may store for each request that it counts as, in bytes.
///
/// Stores charge for the size of what is written. Without this, a few tenants within
/// their rate limit could use up all writes that DynamoDB allows for the table, by
/// sending the largest inputs.
const INPUT_PER_REQUEST: usize = 8 * 1024;

/// Leaves room for an input of the largest allowed size after JSON has
/// escaped it, which can turn one byte into six, and for the other fields.
const MAX_BODY_BYTES: usize = 6 * MAX_INPUT_BYTES + 16 * 1024;

/// How many characters of a path are logged, which is enough for every path that
/// exists. The rest could take up a lot of memory while it waits to be written,
/// and whoever sends it needs no key for that.
const MAX_LOGGED_PATH: usize = 300;

/// How many refused calls of a tenant are logged, at once and then per second. All
/// callers without a valid key count as one tenant.
///
/// Being refused costs a caller nothing, and no other limit holds for it. Whoever
/// goes on calling could otherwise fill the logs with thousands of lines a second,
/// and the queue for them, so that lines about other tenants are lost. The metrics
/// count every call.
const LOGGED_REFUSALS_BURST: u32 = 10;
const LOGGED_REFUSALS_PER_SECOND: f64 = 1.0;

/// More than a process can have files open.
const MOST_REQUESTS: usize = 1_000_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "request_timeout_ms", deserialize_with = "milliseconds")]
    pub request_timeout: Duration,
    /// Requests beyond this many at once are turned away.
    pub max_concurrent_requests: usize,
    /// Of these, how many one tenant can have. Otherwise a few tenants that send
    /// their requests slowly could keep everybody else out.
    pub max_concurrent_requests_per_tenant: usize,
    /// Connections beyond this many wait to be accepted.
    pub max_connections: usize,
    /// The steady rate each tenant may use on this server.
    pub requests_per_second: f64,
    /// How many requests a tenant that has been idle can make at once.
    pub burst: u32,
    /// How many runs the schedules of a tenant that have work left can have in a
    /// day. One that runs once counts as one. This holds for all servers together,
    /// although not exactly.
    pub max_runs_per_day: usize,
    /// How many schedules a tenant can have, with the finished ones that are still
    /// stored. It holds in the same way.
    pub max_stored_schedules: usize,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(5),
            max_concurrent_requests: 500,
            max_concurrent_requests_per_tenant: 100,
            max_connections: 2_000,
            requests_per_second: 50.0,
            burst: 100,
            max_runs_per_day: 10_000,
            max_stored_schedules: 100_000,
        }
    }
}

impl Settings {
    /// Refuses settings with which the API could not work, or with which one
    /// tenant could keep the others out. The server then does not start.
    pub fn check(&self) -> Result<(), String> {
        let (all, tenant) = (
            self.max_concurrent_requests,
            self.max_concurrent_requests_per_tenant,
        );
        let rate = self.requests_per_second;
        require_positive(&[
            ("api.request_timeout_ms", !self.request_timeout.is_zero()),
            ("api.max_concurrent_requests", all > 0),
            ("api.max_concurrent_requests_per_tenant", tenant > 0),
            ("api.max_connections", self.max_connections > 0),
            ("api.requests_per_second", rate > 0.0 && rate.is_finite()),
            ("api.burst", self.burst > 0),
            ("api.max_runs_per_day", self.max_runs_per_day > 0),
            ("api.max_stored_schedules", self.max_stored_schedules > 0),
        ])?;
        require_at_most("api.max_concurrent_requests", all, MOST_REQUESTS)?;
        require_at_most("api.max_connections", self.max_connections, MOST_REQUESTS)?;
        require(tenant < all, || {
            "api.max_concurrent_requests_per_tenant must be less than \
             api.max_concurrent_requests, so that one tenant cannot use all of it"
                .to_owned()
        })
    }
}

/// What the API works with.
pub struct Dependencies {
    pub service: ScheduleService,
    pub keys: Arc<ApiKeys>,
    pub host_rules: Arc<HostRules>,
    /// The keys for the routes under `/admin`.
    pub admin_keys: HashSet<KeyHash>,
    pub targets: Arc<Targets>,
    pub message_settings: Arc<MessageSettings>,
    pub metrics: Metrics,
}

struct Api {
    service: ScheduleService,
    keys: Arc<ApiKeys>,
    host_rules: Arc<HostRules>,
    admin_keys: HashSet<KeyHash>,
    targets: Arc<Targets>,
    message_settings: Arc<MessageSettings>,
    request_timeout: Duration,
    rate_limits: RateLimits<Name>,
    slots: Arc<Semaphore>,
    tenant_slots: Slots<Name>,
    logged_refusals: RateLimits<Option<Name>>,
    metrics: Metrics,
}

/// Builds the API: its routes, and around them the checks that every call has
/// to pass, such as its key, the rate of the tenant and the number of calls in
/// progress.
pub fn router(settings: &Settings, dependencies: Dependencies) -> Router {
    let Dependencies {
        service,
        keys,
        host_rules,
        admin_keys,
        targets,
        message_settings,
        metrics,
    } = dependencies;
    let api = Arc::new(Api {
        rate_limits: RateLimits::new(settings.requests_per_second, settings.burst),
        keys,
        host_rules,
        admin_keys,
        targets,
        message_settings,
        request_timeout: settings.request_timeout,
        service,
        slots: Arc::new(Semaphore::new(settings.max_concurrent_requests)),
        tenant_slots: Slots::new(settings.max_concurrent_requests_per_tenant),
        logged_refusals: RateLimits::new(LOGGED_REFUSALS_PER_SECOND, LOGGED_REFUSALS_BURST),
        metrics: metrics.clone(),
    });
    let admit = |access| middleware::from_fn_with_state((api.clone(), access), admit);
    let no_query = || middleware::from_fn(refuse_query);
    let admin = Router::new()
        .route(
            "/admin/keys/{sha256}",
            put(admin::add_key)
                .get(admin::get_key)
                .delete(admin::remove_key)
                .layer(no_query()),
        )
        .route("/admin/hosts", get(admin::list_hosts).layer(no_query()))
        .route(
            "/admin/hosts/{host}",
            put(admin::set_host)
                .delete(admin::remove_host)
                .layer(no_query()),
        )
        .route(
            "/admin/tenants/{tenant}/schedules",
            get(admin::list_schedules).delete(admin::stop_schedules),
        )
        .layer(DefaultBodyLimit::max(admin::MAX_BODY_BYTES))
        .layer(admit(Access::Admin));
    Router::new()
        .route("/schedules", get(list_schedules))
        .route("/signing-secrets", get(list_signing_secrets))
        .route(
            "/targets",
            // The layer is for the methods above it.
            post(targets::register)
                .get(targets::list)
                .layer(no_query())
                .delete(targets::remove),
        )
        .route("/targets/confirm", post(targets::confirm).layer(no_query()))
        .route(
            "/failure-messages",
            put(failure_messages::set)
                .get(failure_messages::get)
                .delete(failure_messages::remove)
                .layer(no_query()),
        )
        .route(
            "/schedules/{name}",
            post(create_schedule)
                .put(update_schedule)
                .get(get_schedule)
                .delete(cancel_schedule)
                .layer(no_query()),
        )
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(admit(Access::Tenant))
        .merge(admin)
        .with_state(api)
        .merge(for_operators(metrics))
        .fallback(async || ApiError::NoSuchRoute)
        .method_not_allowed_fallback(async || ApiError::MethodNotAllowed)
        .layer(middleware::from_fn(request_body::finish))
}

/// The routes of a server that only sends events.
pub fn router_of_worker(metrics: Metrics) -> Router {
    for_operators(metrics)
        .fallback(async || ApiError::NoApiHere)
        .method_not_allowed_fallback(async || ApiError::MethodNotAllowed)
        .layer(middleware::from_fn(request_body::finish))
}

/// What every server answers, without a key.
///
/// The health check has no limits of its own. A busy server that fails it would be
/// taken away, which leaves more work for the others.
fn for_operators(metrics: Metrics) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/metrics", get(render_metrics))
        .with_state(metrics)
}

impl Api {
    /// Counts a call as as many requests as its input is large. It has been counted
    /// as one already.
    fn charge_for_input(&self, tenant: &Name, input: &str) {
        let more = input.len().div_ceil(INPUT_PER_REQUEST).saturating_sub(1);
        self.rate_limits.charge(tenant, more, Instant::now());
    }

    /// What the lists for tenants and for operators have in common.
    async fn list(
        &self,
        tenant: &Name,
        request: &ListRequest,
    ) -> Result<Json<ListSchedulesBody>, ApiError> {
        let page = self
            .service
            .list(
                tenant,
                &request.listed,
                request.limit,
                request.after.as_ref(),
            )
            .await?;
        Ok(Json(page.into()))
    }
}

/// Who may use a route.
#[derive(Debug, Clone, Copy)]
enum Access {
    /// Whoever has a key of a tenant. The handler gets the tenant.
    Tenant,
    /// Whoever has a key that the configuration names.
    Admin,
}

/// Decides whether a request is handled at all, and bounds how long it takes.
async fn admit(
    State((api, access)): State<(Arc<Api>, Access)>,
    request: Request,
    next: Next,
) -> Response {
    let started = Instant::now();
    let method = request.method().clone();
    let path: String = request.uri().path().chars().take(MAX_LOGGED_PATH).collect();
    let mut tenant = None;
    let checked = api.check(access, request, &mut tenant);
    let is_logged = checked.is_ok() || api.logged_refusals.try_take(&tenant, started);
    let response = match checked {
        Ok((request, _slots)) => {
            match tokio::time::timeout(api.request_timeout, next.run(request)).await {
                Ok(response) => response,
                Err(_) => ApiError::Unavailable.into_response(),
            }
        }
        Err(error) => error.into_response(),
    };
    let status = response.status().as_u16();
    let took = started.elapsed();
    api.metrics.request(status, took);
    if is_logged {
        tracing::info!(
            tenant = tenant.as_ref().map(Name::as_str),
            %method,
            path,
            status,
            duration_ms = took.as_millis() as u64,
            "handled a request"
        );
    }
    response
}

/// For the routes that take no query. Ignoring one would hide a mistake, such as a
/// `ClientToken` that is in the URL and not in the body.
async fn refuse_query(request: Request, next: Next) -> Response {
    match request.uri().query() {
        None | Some("") => next.run(request).await,
        Some(_) => {
            ApiError::Validation("this call takes no query parameters".to_owned()).into_response()
        }
    }
}

impl Api {
    /// Fills in `tenant` as soon as it is known, so that a refusal can be logged
    /// with it.
    fn check(
        &self,
        access: Access,
        mut request: Request,
        tenant: &mut Option<Name>,
    ) -> Result<(Request, RequestSlots), ApiError> {
        let slot = self.slots.clone().try_acquire_owned();
        let slot = slot.map_err(|_| ApiError::Overloaded)?;
        let mut tenant_slot = None;
        let key = auth::key_of(request.headers()).ok_or(ApiError::Unauthorized)?;
        match access {
            Access::Admin => {
                if !self.admin_keys.contains(&key) {
                    return Err(ApiError::Unauthorized);
                }
            }
            Access::Tenant => {
                let known = self.keys.tenant_of(&key).ok_or(ApiError::Unauthorized)?;
                *tenant = Some(known.clone());
                let free = self.tenant_slots.try_take(&known);
                tenant_slot = Some(free.ok_or(ApiError::TooManyAtOnce)?);
                if !self.rate_limits.try_take(&known, Instant::now()) {
                    return Err(ApiError::RateLimited);
                }
                request.extensions_mut().insert(known);
            }
        }
        let slots = Arc::new((slot, tenant_slot));
        request.extensions_mut().insert(slots.clone());
        Ok((request, slots))
    }
}

/// The slots of the server and of the tenant, if it is a tenant's request. They
/// are free again when the last copy is dropped.
type RequestSlots = Arc<(OwnedSemaphorePermit, Option<Slot<Name>>)>;

/// Does what a call asks for to the end, even if the caller goes away or the
/// time for the call is over.
///
/// A schedule takes two writes if its input gets an item of its own. A call that stopped between
/// them would leave the input behind, and a tenant could fill the table that
/// way. The call keeps its slots until the end, so giving calls up does not let
/// a tenant have more of them in progress.
async fn finish<T: Send + 'static>(
    slots: RequestSlots,
    work: impl Future<Output = Result<T, ServiceError>> + Send + 'static,
) -> Result<T, ApiError> {
    let work = tokio::spawn(async move {
        let result = work.await;
        drop(slots);
        result
    });
    match work.await {
        Ok(result) => Ok(result?),
        Err(error) => Err(ApiError::Internal(error.to_string())),
    }
}

type ListQuery = Result<Query<ListSchedulesQuery>, QueryRejection>;

/// The name as it stands in the URL. A handler that took the path directly
/// would leave the answer to a bad one to axum, which does not send JSON.
type ScheduleName = Result<Path<String>, PathRejection>;

async fn create_schedule(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    Extension(slots): Extension<RequestSlots>,
    name: ScheduleName,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<ScheduleBody>, ApiError> {
    let name = parse_name(name)?;
    let body: ScheduleRequestBody = strict_json::read(body)?;
    let (request, client_token) = body.into_request()?;
    api.charge_for_input(&tenant, &request.target.input);
    let work = async move {
        let service = &api.service;
        service.create(tenant, name, request, client_token).await
    };
    Ok(Json(finish(slots, work).await?.into()))
}

async fn update_schedule(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    Extension(slots): Extension<RequestSlots>,
    name: ScheduleName,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<ScheduleBody>, ApiError> {
    let name = parse_name(name)?;
    let body: ScheduleRequestBody = strict_json::read(body)?;
    let request = body.into_update()?;
    api.charge_for_input(&tenant, &request.target.input);
    let work = async move { api.service.update(&tenant, &name, request).await };
    Ok(Json(finish(slots, work).await?.into()))
}

async fn list_schedules(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    query: ListQuery,
) -> Result<Json<ListSchedulesBody>, ApiError> {
    let request = read_query(query)?.parse()?;
    // It has been counted as one request already.
    let more = request.limit.div_ceil(READS_PER_REQUEST) - 1;
    api.rate_limits.charge(&tenant, more, Instant::now());
    api.list(&tenant, &request).await
}

async fn get_schedule(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    name: ScheduleName,
) -> Result<Json<ScheduleBody>, ApiError> {
    let schedule = api.service.get(&tenant, &parse_name(name)?).await?;
    Ok(Json(schedule.into()))
}

async fn cancel_schedule(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    name: ScheduleName,
) -> Result<Json<ScheduleBody>, ApiError> {
    let schedule = api.service.cancel(&tenant, &parse_name(name)?).await?;
    Ok(Json(schedule.into()))
}

/// Tells a tenant how its targets can check that an event is genuine.
async fn list_signing_secrets(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    query: Result<Query<SigningSecretsQuery>, QueryRejection>,
) -> Result<Json<SigningSecretsBody>, ApiError> {
    let url = read_query(query)?.parse()?;
    let secrets = api.targets.signing_secrets(&tenant, &url)?;
    Ok(Json(SigningSecretsBody::from(secrets)))
}

/// Says that this server is running. It does not test the store: a problem
/// there affects every server, and removing them all would not help.
async fn health() -> &'static str {
    "ok\n"
}

async fn render_metrics(State(metrics): State<Metrics>) -> Result<String, ApiError> {
    metrics
        .render()
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// Gives a query that cannot be read the same form of error as everything else.
/// The answer of axum would not be JSON.
fn read_query<T>(query: Result<Query<T>, QueryRejection>) -> Result<T, ApiError> {
    let Query(query) = query.map_err(|rejection| ApiError::Validation(rejection.body_text()))?;
    Ok(query)
}

fn parse_name(name: ScheduleName) -> Result<Name, ApiError> {
    let Path(name) = name.map_err(|_| {
        ApiError::Validation("the schedule name is not encoded correctly".to_owned())
    })?;
    Name::try_from(name).map_err(|error| ApiError::Validation(format!("the schedule name {error}")))
}
