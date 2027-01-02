//! Compares `openapi.json` with the API, and writes it. Tools read this file to
//! generate clients, to send requests and to show documents.
//!
//! The fields come from the types that read and write JSON, their descriptions
//! from `api.html`, and the status codes and reasons from calls to a server. This
//! file only says which types belong to which call, and how the call is named.

use std::collections::BTreeMap;

use schemars::generate::SchemaSettings;
use schemars::{JsonSchema, SchemaGenerator};
use serde_json::{Map, Value, json};

use super::{admin, contract, error, failure_messages, json as schedules, targets};
use crate::failure_messages::MessageBody;
use crate::test_support::page;

/// What a call takes and returns, as references to schemas.
struct Call {
    /// What a generated client calls it. Clients depend on it, so it stays.
    name: &'static str,
    query: Option<Value>,
    body: Option<Value>,
    answer: Option<Value>,
}

impl Call {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            query: None,
            body: None,
            answer: None,
        }
    }

    fn query<T: JsonSchema>(mut self, all: &mut SchemaGenerator) -> Self {
        self.query = Some(all.subschema_for::<T>().to_value());
        self
    }

    fn body<T: JsonSchema>(mut self, all: &mut SchemaGenerator) -> Self {
        self.body = Some(all.subschema_for::<T>().to_value());
        self
    }

    fn answer<T: JsonSchema>(mut self, all: &mut SchemaGenerator) -> Self {
        self.answer = Some(all.subschema_for::<T>().to_value());
        self
    }
}

fn call(route: &str, all: &mut SchemaGenerator) -> Call {
    use admin::{AddKeyBody, HostBody, HostsBody, KeyBody, SetHostBody};
    use failure_messages::{FailureMessagesBody, SetFailureMessagesBody};
    use schedules::{
        ListSchedulesBody, ListSchedulesQuery, ScheduleBody, ScheduleRequestBody,
        SigningSecretsBody, SigningSecretsQuery, StopSchedulesBody, StopSchedulesQuery,
    };
    use targets::{ConfirmBody, TargetBody, TargetUrl, TargetsBody};
    match route {
        "POST /schedules/{name}" => Call::new("createSchedule")
            .body::<ScheduleRequestBody>(all)
            .answer::<ScheduleBody>(all),
        "PUT /schedules/{name}" => Call::new("updateSchedule")
            .body::<ScheduleRequestBody>(all)
            .answer::<ScheduleBody>(all),
        "GET /schedules/{name}" => Call::new("getSchedule").answer::<ScheduleBody>(all),
        "DELETE /schedules/{name}" => Call::new("cancelSchedule").answer::<ScheduleBody>(all),
        "GET /schedules" => Call::new("listSchedules")
            .query::<ListSchedulesQuery>(all)
            .answer::<ListSchedulesBody>(all),
        "POST /targets" => Call::new("registerTarget")
            .body::<TargetUrl>(all)
            .answer::<TargetBody>(all),
        "POST /targets/confirm" => Call::new("confirmTarget")
            .body::<ConfirmBody>(all)
            .answer::<TargetBody>(all),
        "GET /targets" => Call::new("listTargets").answer::<TargetsBody>(all),
        "DELETE /targets" => Call::new("removeTarget").query::<TargetUrl>(all),
        "GET /signing-secrets" => Call::new("getSigningSecrets")
            .query::<SigningSecretsQuery>(all)
            .answer::<SigningSecretsBody>(all),
        "PUT /failure-messages" => Call::new("setFailureMessages")
            .body::<SetFailureMessagesBody>(all)
            .answer::<FailureMessagesBody>(all),
        "GET /failure-messages" => {
            Call::new("getFailureMessages").answer::<FailureMessagesBody>(all)
        }
        "DELETE /failure-messages" => Call::new("removeFailureMessages"),
        "PUT /admin/keys/{sha256}" => Call::new("addKey")
            .body::<AddKeyBody>(all)
            .answer::<KeyBody>(all),
        "GET /admin/keys/{sha256}" => Call::new("getKey").answer::<KeyBody>(all),
        "DELETE /admin/keys/{sha256}" => Call::new("removeKey"),
        "GET /admin/hosts" => Call::new("listHosts").answer::<HostsBody>(all),
        "PUT /admin/hosts/{host}" => Call::new("setHost")
            .body::<SetHostBody>(all)
            .answer::<HostBody>(all),
        "DELETE /admin/hosts/{host}" => Call::new("removeHost"),
        "GET /admin/tenants/{tenant}/schedules" => Call::new("listSchedulesOfTenant")
            .query::<ListSchedulesQuery>(all)
            .answer::<ListSchedulesBody>(all),
        "DELETE /admin/tenants/{tenant}/schedules" => Call::new("stopSchedulesOfTenant")
            .query::<StopSchedulesQuery>(all)
            .answer::<StopSchedulesBody>(all),
        other => panic!("say here what {other} takes and returns"),
    }
}

/// The name of the type that a schema refers to.
fn type_of(schema: &Value) -> &str {
    // In a list, it is the type of what is in there.
    let schema = schema.get("items").unwrap_or(schema);
    let place = schema["$ref"].as_str().unwrap();
    place.rsplit('/').next().unwrap()
}

/// What stands in the path and in the query.
fn parameters(route: &str, query: Option<&Value>, types: &Map<String, Value>) -> Vec<Value> {
    let in_path = route.split('{').skip(1).map(|part| {
        let name = part.split('}').next().unwrap();
        json!({ "name": name, "in": "path", "required": true, "schema": { "type": "string" } })
    });
    let query = query.map_or(&Value::Null, |query| &types[type_of(query)]);
    let fields = query["properties"].as_object().into_iter().flatten();
    let in_query = fields.map(|(name, schema)| {
        let required = query["required"].as_array();
        let required = required.is_some_and(|all| all.contains(&json!(name)));
        json!({ "name": name, "in": "query", "required": required, "schema": schema })
    });
    in_path.chain(in_query).collect()
}

/// Leaves out what makes a generated client harder to use, and puts comments on
/// one line.
///
/// A field that is `null` counts as one that is left out, so nobody needs `null`.
/// Some generators demand a field that has a default, so the descriptions say what
/// happens without it. They also do not know the formats of numbers that Rust has.
fn simplify(schema: &mut Value) {
    if let Some(types) = schema["type"].as_array() {
        schema["type"] = types[0].clone();
    }
    if let Some(any) = schema["anyOf"].as_array() {
        *schema = any[0].clone();
    }
    if let Some(text) = schema["description"].as_str() {
        schema["description"] = text.replace('\n', " ").into();
    }
    if let Some(fields) = schema["properties"].as_object_mut() {
        fields.values_mut().for_each(simplify);
    }
    let parts = schema.as_object_mut().unwrap();
    // Looking for a part has added it as `null`.
    parts.retain(|name, value| !value.is_null() && name != "default" && name != "format");
}

/// Puts what a table of the page says about a field into the type that has it.
/// `Target.Url` is the field `Url` of the type that `Target` refers to.
fn describe(types: &mut Map<String, Value>, of: &str, api: &str, table: &str) {
    for row in contract::table_of(api, table) {
        let mut place = of.to_owned();
        let (objects, field) = row[0].rsplit_once('.').unwrap_or(("", &row[0]));
        for object in objects.split('.').filter(|object| !object.is_empty()) {
            place = type_of(&types[&place]["properties"][object]).to_owned();
        }
        let field = &mut types[&place]["properties"][field];
        assert!(field.is_object(), "{of} has no {}", row[0]);
        field["description"] = match &row[1..] {
            [says] => says.as_str().into(),
            [left_out, accepted] if left_out == "none" || left_out.starts_with("an error") => {
                accepted.as_str().into()
            }
            [left_out, accepted] => format!("{accepted} If left out: {left_out}.").into(),
            other => panic!("{other:?}"),
        };
    }
}

/// The first sentence about a call on the page.
fn summary(api: &str, route: &str) -> String {
    let heading = format!("<h3><code>{route}</code></h3>");
    let text = api.split_once(&heading).unwrap().1;
    let text = text.split_once("<p>").unwrap().1;
    let text = text.split_once("</p>").unwrap().0;
    let sentence = text.split(". ").next().unwrap().trim_end_matches('.');
    contract::without_tags(&format!("<p>{sentence}"))
}

/// What the file has to contain.
async fn generate() -> Value {
    let api = page("api.html");
    let settings = SchemaSettings::draft2020_12().with(|settings| {
        settings.definitions_path = "/components/schemas".into();
    });
    let mut all = settings.into_generator();
    let error = all.subschema_for::<error::ErrorBody>().to_value();
    let message = all.subschema_for::<MessageBody>().to_value();
    let calls: Vec<_> = contract::seen()
        .await
        .into_iter()
        // These two are for the operators' tools, and take no API key.
        .filter(|(route, _)| !["GET /health", "GET /metrics"].contains(&route.as_str()))
        .map(|(route, seen)| (call(&route, &mut all), route, seen))
        .collect();
    let mut types = all.take_definitions(true);
    types.values_mut().for_each(simplify);
    for (name, table) in [
        ("ScheduleRequestBody", "request"),
        ("ScheduleBody", "schedule"),
        ("ListSchedulesQuery", "list"),
        ("TargetBody", "target"),
        ("FailureMessagesBody", "failure-messages"),
        ("MessageBody", "failure-message"),
    ] {
        describe(&mut types, name, &api, table);
    }

    let any: Vec<String> = contract::rows(&contract::part(&api, "id=\"any-error\""))
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    let any = format!("What any call can get: {}", any.join(", "));
    let content = |schema: &Value| json!({ "application/json": { "schema": schema } });
    let mut paths: BTreeMap<String, Map<String, Value>> = BTreeMap::new();
    for (call, route, seen) in calls {
        let mut answers = Map::new();
        for (status, reasons) in &seen.answers {
            let reasons: Vec<_> = reasons.iter().map(String::as_str).collect();
            let answer = match (status, &call.answer) {
                (200, Some(schema)) => json!({ "description": "Done", "content": content(schema) }),
                (204, None) => json!({ "description": "Done" }),
                (400.., _) => {
                    let reasons = reasons.join(", ") + ", or what any call can get";
                    json!({ "description": reasons, "content": content(&error) })
                }
                other => panic!("{route}: {other:?}"),
            };
            answers.insert(status.to_string(), answer);
        }
        let other = json!({ "description": any, "content": content(&error) });
        answers.insert("default".to_owned(), other);
        let mut described = json!({
            "operationId": call.name,
            "summary": summary(&api, &route),
            "parameters": parameters(&route, call.query.as_ref(), &types),
            "responses": answers,
        });
        if let Some(body) = &call.body {
            described["requestBody"] = json!({ "required": true, "content": content(body) });
        }
        let (method, path) = route.split_once(' ').unwrap();
        let methods = paths.entry(path.to_owned()).or_default();
        methods.insert(method.to_lowercase(), described);
    }
    // The parameters have what is in these.
    types.retain(|name, _| !name.ends_with("Query"));
    json!({
        "openapi": "3.1.0",
        "info": { "title": "cron-service", "version": env!("CARGO_PKG_VERSION") },
        "externalDocs": {
            "description": "What each call guarantees and costs, and how it can fail",
            "url": "https://david-mcneil.github.io/cron-service/api.html",
        },
        "security": [{ "key": [] }],
        "paths": paths,
        // What the service sends, and not what it can be asked.
        "webhooks": { "failureMessage": { "post": {
            "operationId": "receiveFailureMessage",
            "summary": "Tells a tenant which schedules have failed",
            "requestBody": { "required": true, "content": content(&message) },
            "responses": {
                "2XX": { "description": "The tenant knows" },
                "default": { "description": "The message is sent again later" },
            },
        } } },
        "components": {
            "securitySchemes": { "key": {
                "type": "http",
                "scheme": "bearer",
                "description": "An API key of a tenant, or of an operator for paths under /admin",
            } },
            "schemas": types,
        },
    })
}

#[tokio::test(start_paused = true)]
async fn the_openapi_file_describes_the_api() {
    let expected = serde_json::to_string_pretty(&generate().await).unwrap() + "\n";
    if std::env::var_os("WRITE_OPENAPI").is_some() {
        let file = concat!(env!("CARGO_MANIFEST_DIR"), "/../../openapi.json");
        std::fs::write(file, &expected).unwrap();
    }
    let differs = page("openapi.json") != expected;
    assert!(
        !differs,
        "run this test with WRITE_OPENAPI=1, and look at what changes"
    );
}
