//! The routes under `/admin`, for the operator of the service. An operator adds
//! and removes the API keys of tenants, stops the schedules of a tenant, and
//! sets the rules for hosts, which say where events may go.
//!
//! The routes for keys take the hash of a key and never see the key itself. The
//! operator chooses the key, so a call whose answer was lost can simply be
//! repeated.

use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use super::error::{ApiError, Reason};
use super::json::{ListSchedulesBody, StopSchedulesBody, StopSchedulesQuery};
use super::{Api, ListQuery, read_query, strict_json};
use crate::domain::{ApiKey, Host, HostAccess, HostRule, KeyHash, Name};
use crate::storage::AddKeyOutcome;

pub const MAX_BODY_BYTES: usize = 1024;

#[derive(Debug, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct AddKeyBody {
    #[cfg_attr(test, schemars(with = "String"))]
    tenant: Name,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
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

/// Gives a tenant an API key. The operator sends only its hash, which is all
/// that is stored.
pub async fn add_key(
    State(api): State<Arc<Api>>,
    hash: Hash,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<KeyBody>, ApiError> {
    let hash = parse_hash(hash)?;
    let body: AddKeyBody = strict_json::read(body)?;
    match api.keys.add(hash, body.tenant).await? {
        AddKeyOutcome::Stored(key) => Ok(Json(key.into())),
        AddKeyOutcome::OtherTenant => Err(ApiError::Conflict(
            Reason::KeyOfOtherTenant,
            "the key belongs to another tenant".to_owned(),
        )),
    }
}

/// Tells an operator which tenant a key belongs to.
pub async fn get_key(State(api): State<Arc<Api>>, hash: Hash) -> Result<Json<KeyBody>, ApiError> {
    let key = api.keys.get(&parse_hash(hash)?).await?;
    key.map(|key| Json(key.into()))
        .ok_or_else(|| ApiError::NotFound("there is no such key".to_owned()))
}

/// Ends a tenant's access with a key: on this server at once, and on the others
/// when they next read the keys.
pub async fn remove_key(State(api): State<Arc<Api>>, hash: Hash) -> Result<StatusCode, ApiError> {
    api.keys.remove(&parse_hash(hash)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct SetHostBody {
    #[serde(deserialize_with = "strict_json::word")]
    access: AccessBody,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "UPPERCASE")]
enum AccessBody {
    Allowed,
    Blocked,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase")]
pub struct HostBody {
    host: String,
    access: AccessBody,
    creation_time: String,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase")]
pub struct HostsBody {
    hosts: Vec<HostBody>,
}

impl From<HostRule> for HostBody {
    fn from(rule: HostRule) -> Self {
        Self {
            host: rule.host.to_string(),
            access: match rule.access {
                HostAccess::Allowed => AccessBody::Allowed,
                HostAccess::Blocked => AccessBody::Blocked,
            },
            creation_time: rule.created_at.to_string(),
        }
    }
}

type HostInPath = Result<Path<String>, PathRejection>;

/// Shows an operator all rules for hosts.
pub async fn list_hosts(State(api): State<Arc<Api>>) -> Result<Json<HostsBody>, ApiError> {
    let mut rules = api.host_rules.list().await?;
    rules.sort_by(|a, b| a.host.cmp(&b.host));
    let hosts = rules.into_iter().map(HostBody::from).collect();
    Ok(Json(HostsBody { hosts }))
}

/// Allows or blocks a host for all tenants, in place of the rule that it had.
pub async fn set_host(
    State(api): State<Arc<Api>>,
    host: HostInPath,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<HostBody>, ApiError> {
    let host = parse_host(host)?;
    let body: SetHostBody = strict_json::read(body)?;
    let access = match body.access {
        AccessBody::Allowed => HostAccess::Allowed,
        AccessBody::Blocked => HostAccess::Blocked,
    };
    Ok(Json(api.host_rules.set(host, access).await?.into()))
}

/// Removes the rule for a host. Whether events can go there then depends on the
/// rules for the names above it and on the configuration.
pub async fn remove_host(
    State(api): State<Arc<Api>>,
    host: HostInPath,
) -> Result<StatusCode, ApiError> {
    api.host_rules.remove(&parse_host(host)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

type Tenant = Result<Path<String>, PathRejection>;

/// Shows an operator the schedules of any tenant, for example those that
/// failed.
pub async fn list_schedules(
    State(api): State<Arc<Api>>,
    tenant: Tenant,
    query: ListQuery,
) -> Result<Json<ListSchedulesBody>, ApiError> {
    let tenant = parse_tenant(tenant)?;
    api.list(&tenant, &read_query(query)?.parse()?).await
}

/// Stops a limited number of schedules of a tenant without API keys. The caller goes
/// on with the token in the answer until there is none.
pub async fn stop_schedules(
    State(api): State<Arc<Api>>,
    tenant: Tenant,
    query: Result<Query<StopSchedulesQuery>, QueryRejection>,
) -> Result<Json<StopSchedulesBody>, ApiError> {
    let tenant = parse_tenant(tenant)?;
    let after = read_query(query)?.parse()?;
    let stopped = api.service.stop_some(&api.keys, &tenant, after.as_ref());
    Ok(Json(stopped.await?.into()))
}

fn parse_host(host: HostInPath) -> Result<Host, ApiError> {
    let Path(host) =
        host.map_err(|_| ApiError::Validation("the host is not encoded correctly".to_owned()))?;
    Host::try_from(host.as_str()).map_err(|error| ApiError::Validation(format!("the host {error}")))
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
