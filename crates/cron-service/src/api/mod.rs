//! The public HTTP API.
//!
//! A request passes these checks, cheapest first, before any work is done:
//! room on this server, a valid API key, and the tenant's limits. The
//! routes under `/admin` take other keys and have no such limits.

mod admin;
mod auth;
mod error;
mod json;
mod rate_limit;
mod request_body;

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
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

use crate::api_keys::ApiKeys;
use crate::delivery::TargetPolicy;
use crate::domain::{KeyHash, Name};
use crate::metrics::Metrics;
use crate::service::ScheduleService;
use crate::slots::{Slot, Slots};

use error::ApiError;
use json::{
    ListRequest, ListSchedulesBody, ListSchedulesQuery, MAX_INPUT_BYTES, ScheduleBody,
    ScheduleRequestBody,
};
use rate_limit::RateLimits;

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

#[derive(Debug, Clone)]
pub struct Settings {
    pub request_timeout: Duration,
    pub max_concurrent_requests: usize,
    pub max_concurrent_requests_per_tenant: usize,
    pub requests_per_second: f64,
    pub burst: u32,
    pub target_policy: TargetPolicy,
    /// The keys for the routes under `/admin`.
    pub admin_keys: HashSet<KeyHash>,
}

struct Api {
    service: ScheduleService,
    keys: Arc<ApiKeys>,
    rate_limits: RateLimits,
    slots: Semaphore,
    tenant_slots: Slots<Name>,
    metrics: Metrics,
    settings: Settings,
}

pub fn router(
    service: ScheduleService,
    keys: Arc<ApiKeys>,
    metrics: Metrics,
    settings: Settings,
) -> Router {
    let api = Arc::new(Api {
        rate_limits: RateLimits::new(settings.requests_per_second, settings.burst),
        keys,
        service,
        slots: Semaphore::new(settings.max_concurrent_requests),
        tenant_slots: Slots::new(settings.max_concurrent_requests_per_tenant),
        metrics,
        settings,
    });
    let admit = |access| middleware::from_fn_with_state((api.clone(), access), admit);
    let admin = Router::new()
        .route(
            "/admin/keys/{sha256}",
            put(admin::add_key)
                .get(admin::get_key)
                .delete(admin::remove_key),
        )
        .route(
            "/admin/tenants/{tenant}/schedules",
            get(admin::list_schedules).delete(admin::stop_schedules),
        )
        .layer(DefaultBodyLimit::max(admin::MAX_BODY_BYTES))
        .layer(admit(Access::Admin));
    Router::new()
        .route("/schedules", get(list_schedules))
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
            match tokio::time::timeout(api.settings.request_timeout, next.run(request)).await {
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
                if !self.settings.admin_keys.contains(&key) {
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
        ScheduleRequestBody::parse(&read_body(body)?)?.into_request(api.settings.target_policy)?;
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
    let request = body.into_update(api.settings.target_policy)?;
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
    api.rate_limits.charge(&tenant, more);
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
