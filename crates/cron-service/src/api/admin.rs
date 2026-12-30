//! The routes with which an operator manages tenants: their API keys and their
//! schedules.
//!
//! Those for keys take the hash of a key and never see the key itself. The
//! caller chooses the key, so a call whose answer was lost can simply be
//! repeated.

use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use super::error::ApiError;
use super::json::{ListSchedulesBody, StopSchedulesBody, StopSchedulesQuery};
use super::{Api, ListQuery, read_body, read_query};
use crate::domain::{ApiKey, KeyHash, Name};
use crate::repository::AddKeyOutcome;

pub const MAX_BODY_BYTES: usize = 1024;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct AddKeyBody {
    tenant: Name,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct KeyBody {
    sha256: String,
    tenant: String,
    creation_time: String,
}

impl From<ApiKey> for KeyBody {
    fn from(key: ApiKey) -> Self {
        Self {
            sha256: key.hash.to_string(),
            tenant: key.tenant.into(),
            creation_time: key.created_at.to_string(),
        }
    }
}

type Hash = Result<Path<String>, PathRejection>;

pub async fn add_key(
    State(api): State<Arc<Api>>,
    hash: Hash,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<KeyBody>, ApiError> {
    let hash = parse_hash(hash)?;
    let body: AddKeyBody = serde_json::from_slice(&read_body(body)?)
        .map_err(|error| ApiError::Validation(error.to_string()))?;
    match api.keys.add(hash, body.tenant).await? {
        AddKeyOutcome::Stored(key) => Ok(Json(key.into())),
        AddKeyOutcome::OtherTenant => Err(ApiError::Conflict(
            "the key belongs to another tenant".to_owned(),
        )),
    }
}

pub async fn get_key(State(api): State<Arc<Api>>, hash: Hash) -> Result<Json<KeyBody>, ApiError> {
    let key = api.keys.get(&parse_hash(hash)?).await?;
    key.map(|key| Json(key.into()))
        .ok_or_else(|| ApiError::NotFound("there is no such key".to_owned()))
}

pub async fn remove_key(State(api): State<Arc<Api>>, hash: Hash) -> Result<StatusCode, ApiError> {
    api.keys.remove(&parse_hash(hash)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

type Tenant = Result<Path<String>, PathRejection>;

pub async fn list_schedules(
    State(api): State<Arc<Api>>,
    tenant: Tenant,
    query: ListQuery,
) -> Result<Json<ListSchedulesBody>, ApiError> {
    let tenant = parse_tenant(tenant)?;
    api.list(&tenant, &read_query(query)?.parse()?).await
}

/// Stops a limited number of schedules. The caller goes on with the token in the
/// answer until there is none.
pub async fn stop_schedules(
    State(api): State<Arc<Api>>,
    tenant: Tenant,
    query: Result<Query<StopSchedulesQuery>, QueryRejection>,
) -> Result<Json<StopSchedulesBody>, ApiError> {
    let tenant = parse_tenant(tenant)?;
    let after = read_query(query)?.parse()?;
    let stopped = api.service.stop_some(&tenant, after.as_ref()).await?;
    Ok(Json(stopped.into()))
}

fn parse_tenant(tenant: Tenant) -> Result<Name, ApiError> {
    let Path(tenant) = tenant
        .map_err(|_| ApiError::Validation("the tenant is not encoded correctly".to_owned()))?;
    Name::try_from(tenant).map_err(|error| ApiError::Validation(format!("the tenant {error}")))
}

fn parse_hash(hash: Hash) -> Result<KeyHash, ApiError> {
    hash.ok()
        .and_then(|Path(text)| text.as_str().try_into().ok())
        .ok_or_else(|| {
            ApiError::Validation(
                "the path must end in the SHA-256 hash of the key, as 64 hexadecimal digits"
                    .to_owned(),
            )
        })
}
