//! The routes with which a tenant says where it wants to be told of failures.
//!
//! This file only translates from and to HTTP. The work is done in
//! [`crate::failure_messages`].

use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{Extension, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use super::error::ApiError;
use super::{Api, strict_json};
use crate::domain::{MessageSetting, Name, parse_url};

#[derive(Debug, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct SetFailureMessagesBody {
    url: String,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase")]
pub struct FailureMessagesBody {
    url: String,
    creation_time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_message_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
}

impl From<MessageSetting> for FailureMessagesBody {
    fn from(setting: MessageSetting) -> Self {
        Self {
            url: setting.url.into(),
            creation_time: setting.created_at.to_string(),
            last_message_time: setting
                .progress
                .last_accepted_at
                .map(|time| time.to_string()),
            last_error: setting.progress.last_error,
        }
    }
}

/// Sets the URL that a tenant's failure messages go to.
pub async fn set(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<FailureMessagesBody>, ApiError> {
    let body: SetFailureMessagesBody = strict_json::read(body)?;
    let url = parse_url(&body.url)?;
    let setting = api.message_settings.set(&tenant, url).await?;
    Ok(Json(setting.into()))
}

/// Shows a tenant where its failure messages go, and whether they arrive.
pub async fn get(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
) -> Result<Json<FailureMessagesBody>, ApiError> {
    let setting = api.message_settings.get(&tenant).await?;
    Ok(Json(setting.into()))
}

/// Ends the messages.
pub async fn remove(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
) -> Result<StatusCode, ApiError> {
    api.message_settings.remove(&tenant).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::http::Method;
    use serde_json::{Value, json};

    use super::super::contract::{fields_of, table_of};
    use super::super::test_server::TestServer;
    use super::*;
    use crate::test_support::page;

    async fn call(server: &TestServer, method: Method, path: &str, body: Value) -> Value {
        let answer = server
            .call(method, path, "acme", body.to_string().into())
            .await;
        assert!(answer.status.is_success(), "{path}: {}", answer.status);
        serde_json::from_slice(&answer.body).unwrap_or_default()
    }

    async fn setting(server: &TestServer) -> Value {
        let path = "/failure-messages";
        let answer = server.call(Method::GET, path, "acme", Vec::new()).await;
        serde_json::from_slice(&answer.body).unwrap()
    }

    /// The whole way, from the failure to the request that the tenant gets.
    #[tokio::test(start_paused = true)]
    async fn a_tenant_gets_a_message_about_a_failure() {
        let mut server = TestServer::start().await;
        let target = json!({ "Url": "https://shop.example/" });
        call(&server, Method::POST, "/targets", target.clone()).await;
        let code: Value = serde_json::from_str(&server.client.last().body).unwrap();
        let confirmed = json!({ "Url": target["Url"], "Code": code["Code"] });
        call(&server, Method::POST, "/targets/confirm", confirmed).await;
        let messages = "https://shop.example/failures";
        let body = json!({ "Url": messages });
        call(&server, Method::PUT, "/failure-messages", body).await;
        let schedule = json!({
            "ScheduleExpression": "at(2027-01-04T12:10:00)",
            "FlexibleTimeWindow": { "Mode": "OFF" },
            "Target": { "Url": "https://shop.example/hook", "Input": "{}" },
        });
        call(&server, Method::POST, "/schedules/report", schedule).await;

        // The target refuses the event, and then the first message as well.
        *server.client.status.lock().unwrap() = StatusCode::BAD_REQUEST;
        server.start_dispatcher();
        tokio::time::sleep(Duration::from_secs(13 * 60 + 30)).await;
        let refused = server.client.last();
        assert_eq!(refused.url.as_str(), messages);
        let shown = setting(&server).await;
        assert_eq!(shown["LastError"], "the target answered with status 400");
        assert_eq!(shown.get("LastMessageTime"), None);

        *server.client.status.lock().unwrap() = StatusCode::OK;
        tokio::time::sleep(Duration::from_secs(5 * 60)).await;
        let message = server.client.last();
        assert_eq!(message.url.as_str(), messages);
        let header = |name: &str| message.headers[name].to_str().unwrap();
        assert_eq!(header("content-type"), "application/json");
        assert_eq!(header("webhook-id"), header("idempotency-key"));
        assert!(header("webhook-signature").starts_with("v1,"));
        let body: Value = serde_json::from_str(&message.body).unwrap();
        let failure = json!({
            "Name": "report",
            "Reason": "FAILED",
            "ScheduleTime": "2027-01-04T12:10:00.000Z",
            "Attempts": 1,
            "LastError": "the target answered with status 400",
        });
        assert_eq!(body, json!({ "Failures": [failure], "HasMore": false }));
        let shown = setting(&server).await;
        assert_eq!(shown.get("LastError"), None);
        assert!(shown["LastMessageTime"].is_string());

        // The failure in the list is the same one.
        let listed = call(&server, Method::GET, "/schedules?State=FAILED", Value::Null).await;
        let mut listed = listed["Schedules"][0]["LastFailure"].clone();
        listed["Name"] = json!("report");
        assert_eq!(listed, failure);

        let described = table_of(&page("api.html"), "failure-message");
        let described: Vec<_> = described.iter().map(|row| row[0].as_str()).collect();
        for field in fields_of(&[body]) {
            assert!(described.contains(&field.as_str()), "{field}");
        }
        for field in fields_of(&[failure]) {
            assert!(
                described.contains(&format!("Failures.{field}").as_str()),
                "{field}"
            );
        }
    }
}
