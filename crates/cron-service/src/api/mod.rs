//! The public HTTP API.
//!
//! A request passes these checks, cheapest first, before any work is done:
//! room on this server, a valid API key, and the tenant's rate limit.

mod auth;
mod error;
mod json;
mod rate_limit;
mod request_body;

use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Extension, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::delivery::TargetPolicy;
use crate::domain::Name;
use crate::metrics::Metrics;
use crate::service::ScheduleService;

use auth::ApiKeys;
pub use auth::{ApiKey, hash_key};
use error::ApiError;
use json::{
    CreateScheduleBody, ListSchedulesBody, ListSchedulesQuery, MAX_INPUT_BYTES, ScheduleBody,
};
use rate_limit::RateLimits;

/// Leaves room for an input of the largest allowed size after JSON has
/// escaped it, which can turn one byte into six, and for the other fields.
const MAX_BODY_BYTES: usize = 6 * MAX_INPUT_BYTES + 16 * 1024;

#[derive(Debug, Clone)]
pub struct Settings {
    pub request_timeout: Duration,
    pub max_concurrent_requests: usize,
    pub requests_per_second: f64,
    pub burst: u32,
    pub target_policy: TargetPolicy,
}

struct Api {
    service: ScheduleService,
    keys: ApiKeys,
    rate_limits: RateLimits,
    slots: Semaphore,
    metrics: Metrics,
    settings: Settings,
}

pub fn router(
    service: ScheduleService,
    keys: Vec<ApiKey>,
    metrics: Metrics,
    settings: Settings,
) -> Router {
    let tenants = keys.iter().map(|key| key.tenant.clone());
    let api = Arc::new(Api {
        rate_limits: RateLimits::new(tenants, settings.requests_per_second, settings.burst),
        keys: ApiKeys::new(keys),
        service,
        slots: Semaphore::new(settings.max_concurrent_requests),
        metrics,
        settings,
    });
    Router::new()
        .route("/schedules", get(list_schedules))
        .route(
            "/schedules/{name}",
            post(create_schedule)
                .get(get_schedule)
                .delete(cancel_schedule),
        )
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(middleware::from_fn_with_state(api.clone(), admit))
        // The health check has no limits of its own. A busy server that fails
        // it would be taken away, which leaves more work for the others.
        .route("/health", get(health))
        .route("/metrics", get(render_metrics))
        .fallback(async || ApiError::NoSuchRoute)
        .method_not_allowed_fallback(async || ApiError::MethodNotAllowed)
        .layer(middleware::from_fn(request_body::finish))
        .with_state(api)
}

/// Decides whether a request is handled at all, and bounds how long it takes.
async fn admit(State(api): State<Arc<Api>>, request: Request, next: Next) -> Response {
    let started = Instant::now();
    let (method, path) = (request.method().clone(), request.uri().path().to_owned());
    let mut tenant = None;
    let response = match api.check(request, &mut tenant) {
        Ok((request, _slot)) => {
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
        mut request: Request,
        tenant: &mut Option<Name>,
    ) -> Result<(Request, tokio::sync::SemaphorePermit<'_>), ApiError> {
        let slot = self.slots.try_acquire().map_err(|_| ApiError::Overloaded)?;
        let known = self
            .keys
            .tenant_of(request.headers())
            .ok_or(ApiError::Unauthorized)?;
        *tenant = Some(known.clone());
        if !self.rate_limits.try_take(known, Instant::now()) {
            return Err(ApiError::RateLimited);
        }
        request.extensions_mut().insert(known.clone());
        Ok((request, slot))
    }
}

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
    let body = body.map_err(|rejection| match rejection.status() {
        StatusCode::PAYLOAD_TOO_LARGE => ApiError::TooLarge,
        _ => ApiError::Validation("the request body could not be read".to_owned()),
    })?;
    let (request, client_token) =
        CreateScheduleBody::parse(&body)?.into_request(api.settings.target_policy)?;
    let schedule = api
        .service
        .create(tenant, name, request, client_token)
        .await?;
    Ok(Json(schedule.into()))
}

async fn list_schedules(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    query: Result<Query<ListSchedulesQuery>, QueryRejection>,
) -> Result<Json<ListSchedulesBody>, ApiError> {
    let Query(query) = query.map_err(|rejection| ApiError::Validation(rejection.body_text()))?;
    let failed = query.parse()?;
    let page = api
        .service
        .list_failed(&tenant, failed.since, failed.limit, failed.after.as_ref())
        .await?;
    Ok(Json(page.into()))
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

fn parse_name(name: ScheduleName) -> Result<Name, ApiError> {
    let Path(name) = name.map_err(|_| {
        ApiError::Validation("the schedule name is not encoded correctly".to_owned())
    })?;
    Name::try_from(name).map_err(|error| ApiError::Validation(format!("the schedule name {error}")))
}
