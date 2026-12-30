//! The HTTP API: its routes, and the checks that come before any work is done
//! for a caller.
//!
//! The checks are, cheapest first: is there room on this server, is the API key
//! valid, and is the tenant within its limits. A tenant is a customer of the
//! service. In this order, a server that gets too many calls spends little on
//! those that it refuses. The routes under `/admin` are for operators. They
//! take other keys and have no limits for a tenant.

mod admin;
mod auth;
mod error;
mod json;
mod request_body;
mod targets;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Extension, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

use crate::api_keys::ApiKeys;
use crate::delivery::TargetPolicy;
use crate::domain::{KeyHash, Name};
use crate::host_rules::HostRules;
use crate::metrics::Metrics;
use crate::rate_limit::RateLimits;
use crate::service::ScheduleService;
use crate::settings::{milliseconds, require, require_at_most, require_positive};
use crate::signing::Signer;
use crate::slots::{Slot, Slots};
use crate::targets::{TargetError, Targets};

use error::ApiError;
use json::{
    ListRequest, ListSchedulesBody, ListSchedulesQuery, MAX_INPUT_BYTES, ScheduleBody,
    ScheduleRequestBody, SigningSecretsBody, SigningSecretsQuery,
};

/// How many schedules a list call may read for each request that it counts as.
/// Without this, a tenant within its rate limit could cause a hundred times as
/// many reads, and use up what the table allows for all tenants.
const READS_PER_REQUEST: usize = 10;

/// Leaves room for an input of the largest allowed size after JSON has
/// escaped it, which can turn one byte into six, and for the other fields.
const MAX_BODY_BYTES: usize = 6 * MAX_INPUT_BYTES + 16 * 1024;

/// How many characters of a path are logged, which is enough for every path that
/// exists. The rest could take up a lot of memory while it waits to be written,
/// and whoever sends it needs no key for that.
const MAX_LOGGED_PATH: usize = 300;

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
        }
    }
}

impl Settings {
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
    pub target_policy: Arc<TargetPolicy>,
    pub signer: Arc<Signer>,
    pub targets: Targets,
    pub metrics: Metrics,
}

struct Api {
    service: ScheduleService,
    keys: Arc<ApiKeys>,
    host_rules: Arc<HostRules>,
    admin_keys: HashSet<KeyHash>,
    target_policy: Arc<TargetPolicy>,
    signer: Arc<Signer>,
    targets: Targets,
    request_timeout: Duration,
    rate_limits: RateLimits<Name>,
    slots: Semaphore,
    tenant_slots: Slots<Name>,
    metrics: Metrics,
}

pub fn router(settings: &Settings, dependencies: Dependencies) -> Router {
    let Dependencies {
        service,
        keys,
        host_rules,
        admin_keys,
        target_policy,
        signer,
        targets,
        metrics,
    } = dependencies;
    let api = Arc::new(Api {
        rate_limits: RateLimits::new(settings.requests_per_second, settings.burst),
        keys,
        host_rules,
        admin_keys,
        target_policy,
        signer,
        targets,
        request_timeout: settings.request_timeout,
        service,
        slots: Semaphore::new(settings.max_concurrent_requests),
        tenant_slots: Slots::new(settings.max_concurrent_requests_per_tenant),
        metrics,
    });
    let admit = |access| middleware::from_fn_with_state((api.clone(), access), admit);
    let admin = Router::new()
        .route(
            "/admin/keys/{sha256}",
            put(admin::add_key)
                .get(admin::get_key)
                .delete(admin::remove_key),
        )
        .route("/admin/hosts", get(admin::list_hosts))
        .route(
            "/admin/hosts/{host}",
            put(admin::set_host).delete(admin::remove_host),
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
            post(targets::register)
                .get(targets::list)
                .delete(targets::remove),
        )
        .route("/targets/confirm", post(targets::confirm))
        .route(
            "/schedules/{name}",
            post(create_schedule)
                .put(update_schedule)
                .get(get_schedule)
                .delete(cancel_schedule),
        )
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(admit(Access::Tenant))
        .merge(admin)
        // The health check has no limits of its own. A busy server that fails
        // it would be taken away, which leaves more work for the others.
        .route("/health", get(health))
        .route("/metrics", get(render_metrics))
        .fallback(async || ApiError::NoSuchRoute)
        .method_not_allowed_fallback(async || ApiError::MethodNotAllowed)
        .layer(middleware::from_fn(request_body::finish))
        .with_state(api)
}

impl Api {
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
    let response = match api.check(access, request, &mut tenant) {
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
    tracing::info!(
        tenant = tenant.as_ref().map(Name::as_str),
        %method,
        path,
        status,
        duration_ms = took.as_millis() as u64,
        "handled a request"
    );
    response
}

impl Api {
    /// Fills in `tenant` as soon as it is known, so that a refusal can be logged
    /// with it.
    fn check(
        &self,
        access: Access,
        mut request: Request,
        tenant: &mut Option<Name>,
    ) -> Result<(Request, RequestSlots<'_>), ApiError> {
        let slot = self.slots.try_acquire().map_err(|_| ApiError::Overloaded)?;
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
        Ok((request, (slot, tenant_slot)))
    }
}

/// The slots of the server and of the tenant, if it is a tenant's request.
type RequestSlots<'a> = (SemaphorePermit<'a>, Option<Slot<Name>>);

type ListQuery = Result<Query<ListSchedulesQuery>, QueryRejection>;

/// The name as it stands in the URL. A handler that took the path directly
/// would leave the answer to a bad one to axum, which does not send JSON.
type ScheduleName = Result<Path<String>, PathRejection>;

async fn create_schedule(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    name: ScheduleName,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<ScheduleBody>, ApiError> {
    let name = parse_name(name)?;
    let (request, client_token) =
        ScheduleRequestBody::parse(&read_body(body)?)?.into_request(&api.target_policy)?;
    match api.targets.check(&tenant, &request.target.url).await {
        // The target may have been removed since the call that this one repeats.
        Err(TargetError::NotRegistered) => {
            let token = client_token.as_deref();
            let earlier = api.service.find_created(&tenant, &name, &request, token);
            let schedule = earlier.await?.ok_or(TargetError::NotRegistered)?;
            return Ok(Json(schedule.into()));
        }
        checked => checked?,
    }
    let schedule = api
        .service
        .create(tenant, name, request, client_token)
        .await?;
    Ok(Json(schedule.into()))
}

async fn update_schedule(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    name: ScheduleName,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<ScheduleBody>, ApiError> {
    let name = parse_name(name)?;
    let body = ScheduleRequestBody::parse(&read_body(body)?)?;
    let request = body.into_update(&api.target_policy)?;
    match api.targets.check(&tenant, &request.target.url).await {
        // As for a create call.
        Err(TargetError::NotRegistered) => {
            let earlier = api.service.find_updated(&tenant, &name, &request);
            let schedule = earlier.await?.ok_or(TargetError::NotRegistered)?;
            return Ok(Json(schedule.into()));
        }
        checked => checked?,
    }
    let schedule = api.service.update(&tenant, &name, request).await?;
    Ok(Json(schedule.into()))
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
    let url = read_query(query)?.parse(&api.target_policy)?;
    let secrets = api.signer.secrets(&tenant, &url);
    Ok(Json(SigningSecretsBody::from(secrets)))
}

/// Says that this server is running. It does not test the store: a problem
/// there affects every server, and removing them all would not help.
async fn health() -> &'static str {
    "ok
"
}

async fn render_metrics(State(api): State<Arc<Api>>) -> Result<String, ApiError> {
    api.metrics
        .render()
        .map_err(|error| ApiError::Internal(error.to_string()))
}

fn read_body(body: Result<Bytes, BytesRejection>) -> Result<Bytes, ApiError> {
    body.map_err(|rejection| match rejection.status() {
        StatusCode::PAYLOAD_TOO_LARGE => ApiError::TooLarge,
        _ => ApiError::Validation("the request body could not be read".to_owned()),
    })
}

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
