//! The JSON for schedules and signing secrets, and its conversion to and from
//! the types in `domain`. Those types can therefore change without changing the
//! API. The routes for operators and for targets have JSON of their own, in
//! `admin` and `targets`.
//!
//! The names follow EventBridge Scheduler's `CreateSchedule`, `UpdateSchedule`
//! and `ListSchedules`. A field or value that this service does not support is
//! an error. Ignoring it could deliver an event at a time the caller did not
//! mean.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use url::Url;

use super::error::ApiError;
use super::strict_json;
use crate::domain::{
    ClientToken, EventId, ListPosition, Listed, MAX_URL_LENGTH, Name, PastRun, Recurrence, Request,
    RequestError, RetryPolicy, Rule, Schedule, SchedulePage, State, Target, Timestamp, Timing,
    Window, Zone,
};
use crate::service::Stopped;
use crate::signing::SigningSecret;

/// Each schedule in a list costs a read.
const MAX_RESULTS: std::ops::RangeInclusive<usize> = 1..=100;
const DEFAULT_RESULTS: usize = 20;

/// About 7 to 14 minutes of waiting, so that an event survives the restart of
/// its target.
const DEFAULT_RETRIES: u32 = 10;
const DEFAULT_MAX_AGE_SECONDS: u32 = 60 * 60;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ScheduleRequestBody {
    schedule_expression: String,
    schedule_expression_timezone: Option<String>,
    start_date: Option<String>,
    end_date: Option<String>,
    #[serde(deserialize_with = "strict_json::object")]
    flexible_time_window: FlexibleTimeWindow,
    #[serde(deserialize_with = "strict_json::object")]
    target: TargetBody,
    client_token: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct FlexibleTimeWindow {
    #[serde(deserialize_with = "strict_json::word")]
    mode: WindowMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    maximum_window_in_minutes: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum WindowMode {
    Off,
    Flexible,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct TargetBody {
    url: String,
    #[serde(default)]
    input: String,
    #[serde(default, deserialize_with = "strict_json::object")]
    retry_policy: RetryPolicyBody,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default, deny_unknown_fields)]
struct RetryPolicyBody {
    maximum_retry_attempts: u32,
    maximum_event_age_in_seconds: u32,
}

impl Default for RetryPolicyBody {
    fn default() -> Self {
        Self {
            maximum_retry_attempts: DEFAULT_RETRIES,
            maximum_event_age_in_seconds: DEFAULT_MAX_AGE_SECONDS,
        }
    }
}

impl ScheduleRequestBody {
    /// Returns the request of an update.
    pub fn into_update(self) -> Result<Request, ApiError> {
        match self.into_request()? {
            (request, None) => Ok(request),
            (_, Some(_)) => Err(invalid(
                "ClientToken is only for creating a schedule; an update can be repeated without it",
            )),
        }
    }

    /// Returns the request and the client token.
    pub fn into_request(self) -> Result<(Request, Option<ClientToken>), ApiError> {
        let zone = match &self.schedule_expression_timezone {
            Some(name) => Zone::try_from(name.clone())
                .map_err(|error| invalid(format!("ScheduleExpressionTimezone: {error}")))?,
            None => Zone::UTC,
        };
        let client_token = self.client_token.clone().map(ClientToken::try_from);
        let client_token = client_token
            .transpose()
            .map_err(|error| invalid(format!("ClientToken {error}")))?;
        let request = Request {
            timing: self.timing(&zone)?,
            zone,
            retry: self.target.retry_policy.to_policy(),
            target: self.target.parse()?,
        };
        Ok((request, client_token))
    }

    /// Puts together what several fields say about when events fire. A field
    /// that makes no sense with the expression is an error.
    fn timing(&self, zone: &Zone) -> Result<Timing, ApiError> {
        let window_minutes = self.flexible_time_window.minutes()?;
        let expression = &self.schedule_expression;
        let bounds = [&self.start_date, &self.end_date];
        if expression.starts_with("at(") {
            if bounds.into_iter().any(Option::is_some) {
                return Err(invalid(
                    "StartDate and EndDate are only allowed with rate and cron expressions",
                ));
            }
            let length = Duration::from_secs(u64::from(window_minutes) * 60);
            let window = Window::new(parse_at(expression, zone)?, length)
                .map_err(|error| invalid(error.to_string()))?;
            return Ok(Timing::Once(window));
        }
        let rule = Rule::try_from(expression.clone())
            .map_err(|error| invalid(format!("ScheduleExpression: {error}")))?;
        // In UTC whatever the zone, as in EventBridge.
        let parse_date = |date: &Option<String>| {
            let parse = |text| {
                Timestamp::parse_local(text)
                    .filter(|local| local.second() == 0)
                    .and_then(|local| Zone::UTC.latest(local))
                    .ok_or_else(|| {
                        invalid(
                            "StartDate and EndDate must have the form yyyy-mm-ddThh:mm:00 and be \
                             before 9999-12-30. Without an EndDate, a schedule has no end",
                        )
                    })
            };
            date.as_deref().map(parse).transpose()
        };
        Ok(Timing::Recurring(Recurrence {
            rule,
            start: parse_date(&self.start_date)?,
            end: parse_date(&self.end_date)?,
            window_minutes,
        }))
    }
}

/// Reads `at(2027-01-05T13:00:00)`. Of a time that comes twice because the
/// clocks are set back, this is the second one, as for cron expressions.
fn parse_at(expression: &str, zone: &Zone) -> Result<Timestamp, ApiError> {
    let local = expression
        .strip_prefix("at(")
        .and_then(|rest| rest.strip_suffix(')'))
        .and_then(Timestamp::parse_local)
        .filter(|local| local.second() == 0)
        .ok_or_else(|| {
            invalid(
                "ScheduleExpression must have the form at(yyyy-mm-ddThh:mm:00), with a whole \
                 minute, rate(...) or cron(...)",
            )
        })?;
    zone.latest(local).ok_or_else(|| {
        invalid(format!(
            "ScheduleExpression: this time does not exist in {}. The clocks skip it, or it is too \
             far ahead",
            zone.name()
        ))
    })
}

impl FlexibleTimeWindow {
    /// The length of the window, or zero if there is none.
    fn minutes(&self) -> Result<u32, ApiError> {
        match (self.mode, self.maximum_window_in_minutes) {
            (WindowMode::Off, None) => Ok(0),
            (WindowMode::Off, Some(_)) => Err(invalid(
                "MaximumWindowInMinutes is only allowed when Mode is FLEXIBLE",
            )),
            (WindowMode::Flexible, Some(minutes @ 1..=1440)) => Ok(minutes),
            (WindowMode::Flexible, _) => Err(invalid(
                "MaximumWindowInMinutes must be between 1 and 1440 when Mode is FLEXIBLE",
            )),
        }
    }

    fn from_minutes(minutes: u32) -> Self {
        if minutes == 0 {
            Self {
                mode: WindowMode::Off,
                maximum_window_in_minutes: None,
            }
        } else {
            Self {
                mode: WindowMode::Flexible,
                maximum_window_in_minutes: Some(minutes),
            }
        }
    }
}

impl TargetBody {
    fn parse(self) -> Result<Target, ApiError> {
        Ok(Target {
            url: parse_url(&self.url)?,
            input: self.input,
        })
    }
}

/// Whether events can go to the URL is checked in `targets`.
///
/// The parser follows the rules of browsers and repairs a lot. It leaves out
/// tabs and line ends, takes a backslash for a slash, and adds slashes that are
/// missing. The service would then use a URL that its caller has never written,
/// so a URL that needs any of this is an error.
pub fn parse_url(text: &str) -> Result<Url, ApiError> {
    // The time that parsing takes grows with the length.
    if text.len() > MAX_URL_LENGTH {
        return Err(RequestError::UrlTooLong.into());
    }
    if text.contains(|c: char| c.is_control() || c == ' ' || c == '\\') {
        return Err(invalid(
            "Url must not contain spaces, control characters or backslashes",
        ));
    }
    let has_two_slashes = text
        .split_once(':')
        .is_some_and(|(_, rest)| rest.starts_with("//") && !rest.starts_with("///"));
    has_two_slashes
        .then(|| text.parse().ok())
        .flatten()
        .ok_or_else(|| invalid("Url is not a valid URL"))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct SigningSecretsQuery {
    url: String,
}

impl SigningSecretsQuery {
    /// The URL for which a tenant asks for its signing secrets.
    pub fn parse(&self) -> Result<Url, ApiError> {
        parse_url(&self.url)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct SigningSecretsBody {
    secrets: Vec<String>,
}

impl From<Vec<SigningSecret>> for SigningSecretsBody {
    fn from(secrets: Vec<SigningSecret>) -> Self {
        Self {
            secrets: secrets.iter().map(ToString::to_string).collect(),
        }
    }
}

impl RetryPolicyBody {
    fn to_policy(&self) -> RetryPolicy {
        RetryPolicy {
            max_retries: self.maximum_retry_attempts,
            max_age_seconds: self.maximum_event_age_in_seconds,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ListSchedulesQuery {
    state: Option<String>,
    since: Option<String>,
    max_results: Option<usize>,
    next_token: Option<String>,
}

/// Which part of which list a caller wants to see.
#[derive(Debug)]
pub struct ListRequest {
    pub listed: Listed,
    pub limit: usize,
    pub after: Option<ListPosition>,
}

impl ListSchedulesQuery {
    /// Checks what a caller asks for, and turns the token of an earlier answer
    /// back into a position in the list.
    pub fn parse(self) -> Result<ListRequest, ApiError> {
        let parse_since = |text: String| {
            Timestamp::parse_utc(&text)
                .ok_or_else(|| invalid("Since must have the form yyyy-mm-ddThh:mm:ss"))
        };
        let since = self.since.map(parse_since).transpose()?;
        let listed = match self.state.as_deref() {
            Some("FAILED") => Listed::Failed { since },
            None if since.is_none() => Listed::All,
            None => return Err(invalid("Since is only allowed with State=FAILED")),
            Some(_) => return Err(invalid("State must be FAILED or left out")),
        };
        let limit = self.max_results.unwrap_or(DEFAULT_RESULTS);
        if !MAX_RESULTS.contains(&limit) {
            return Err(invalid(format!(
                "MaxResults must be between {} and {}",
                MAX_RESULTS.start(),
                MAX_RESULTS.end()
            )));
        }
        let after = self.next_token.as_deref().map(parse_next_token);
        Ok(ListRequest {
            listed,
            limit,
            after: after.transpose()?,
        })
    }
}

/// The characters of a name need no escaping in a URL, and neither does this.
fn format_next_token(position: &ListPosition) -> String {
    format!("{}.{}", position.time.as_millis(), position.name)
}

fn parse_next_token(token: &str) -> Result<ListPosition, ApiError> {
    let parse = || {
        let (millis, name) = token.split_once('.')?;
        Some(ListPosition {
            time: Timestamp::from_millis(millis.parse().ok()?),
            name: Name::try_from(name).ok()?,
        })
    };
    parse().ok_or_else(|| invalid("NextToken is not one that this service returned"))
}

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError::Validation(message.into())
}

/// One page of a list of schedules.
#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct ListSchedulesBody {
    schedules: Vec<ScheduleBody>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_token: Option<String>,
}

impl From<SchedulePage> for ListSchedulesBody {
    fn from(page: SchedulePage) -> Self {
        let without_input = |schedule: Schedule| {
            let mut body = ScheduleBody::from(schedule);
            body.target.input = None;
            body
        };
        Self {
            schedules: page.schedules.into_iter().map(without_input).collect(),
            next_token: page.next.as_ref().map(format_next_token),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct StopSchedulesQuery {
    next_token: Option<String>,
}

impl StopSchedulesQuery {
    /// Where to go on, if an earlier call has not stopped all schedules.
    pub fn parse(self) -> Result<Option<ListPosition>, ApiError> {
        let after = self.next_token.as_deref().map(parse_next_token);
        after.transpose()
    }
}

/// What one call has stopped.
#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct StopSchedulesBody {
    stopped: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_token: Option<String>,
}

impl From<Stopped> for StopSchedulesBody {
    fn from(stopped: Stopped) -> Self {
        Self {
            stopped: stopped.count,
            next_token: stopped.next.as_ref().map(format_next_token),
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
struct ScheduleTarget {
    url: String,
    /// Left out of lists, because it can be large.
    #[serde(skip_serializing_if = "Option::is_none")]
    input: Option<String>,
    retry_policy: RetryPolicyBody,
}

/// A schedule as the API returns it.
#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct ScheduleBody {
    name: String,
    state: &'static str,
    schedule_expression: String,
    schedule_expression_timezone: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end_date: Option<String>,
    flexible_time_window: FlexibleTimeWindow,
    target: ScheduleTarget,
    /// Identifies the event of the present run. Its receiver sees it as the
    /// idempotency key.
    event_id: EventId,
    creation_time: String,
    /// The moment picked within the window, for the present run.
    fire_time: String,
    attempts: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_attempt_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    finish_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
    /// How the previous run of a recurring schedule ended.
    #[serde(skip_serializing_if = "Option::is_none")]
    last_run: Option<LastRunBody>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
struct LastRunBody {
    schedule_time: String,
    state: &'static str,
    attempts: u32,
    finish_time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
}

impl From<PastRun> for LastRunBody {
    fn from(run: PastRun) -> Self {
        Self {
            schedule_time: run.time.to_string(),
            state: if run.error.is_none() {
                "DELIVERED"
            } else {
                "FAILED"
            },
            attempts: run.attempts,
            finish_time: run.finished_at.to_string(),
            last_error: run.error,
        }
    }
}

impl From<Schedule> for ScheduleBody {
    fn from(schedule: Schedule) -> Self {
        let (event_id, fire_time) = (schedule.event_id(), schedule.fire_at().to_string());
        let Request {
            timing,
            zone,
            target,
            retry,
        } = schedule.request;
        let format_date = |date: Option<Timestamp>| date.map(Timestamp::format_utc);
        let (expression, start_date, end_date, window_minutes) = match timing {
            Timing::Once(window) => (
                format!("at({})", window.start().format_local(&zone)),
                None,
                None,
                (window.length().as_secs() / 60) as u32,
            ),
            Timing::Recurring(recurrence) => (
                recurrence.rule.into(),
                format_date(recurrence.start),
                format_date(recurrence.end),
                recurrence.window_minutes,
            ),
        };
        let next_attempt = match schedule.progress.state {
            State::Scheduled { due_at } => Some(due_at),
            _ => None,
        };
        let state = match schedule.progress.state {
            State::Scheduled { .. } => "SCHEDULED",
            State::Delivering { .. } => "DELIVERING",
            State::Delivered { .. } => "DELIVERED",
            State::Failed { .. } => "FAILED",
            State::Cancelled { .. } => "CANCELLED",
        };
        let finish_time = match schedule.progress.state {
            State::Delivered { at } | State::Failed { at } | State::Cancelled { at } => {
                Some(at.to_string())
            }
            State::Scheduled { .. } | State::Delivering { .. } => None,
        };
        Self {
            name: schedule.name.into(),
            state,
            schedule_expression: expression,
            schedule_expression_timezone: zone.into(),
            start_date,
            end_date,
            flexible_time_window: FlexibleTimeWindow::from_minutes(window_minutes),
            target: ScheduleTarget {
                url: target.url.into(),
                input: Some(target.input),
                retry_policy: RetryPolicyBody {
                    maximum_retry_attempts: retry.max_retries,
                    maximum_event_age_in_seconds: retry.max_age_seconds,
                },
            },
            event_id,
            creation_time: schedule.created_at.to_string(),
            fire_time,
            attempts: schedule.progress.attempts,
            next_attempt_time: next_attempt.map(|at| at.to_string()),
            finish_time,
            last_error: schedule.progress.last_error,
            last_run: schedule
                .progress
                .run
                .and_then(|run| run.last)
                .map(Into::into),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::super::error::Reason;
    use super::*;
    use crate::domain::Run;
    use crate::test_support::{test_request, test_schedule};

    fn valid() -> Value {
        json!({
            "ScheduleExpression": "at(1970-01-01T00:17:00)",
            "FlexibleTimeWindow": { "Mode": "FLEXIBLE", "MaximumWindowInMinutes": 1 },
            "Target": {
                "Url": "https://example.com/hook",
                "Input": "{}",
                "RetryPolicy": {
                    "MaximumRetryAttempts": 2,
                    "MaximumEventAgeInSeconds": 3600
                }
            },
            "ClientToken": "token"
        })
    }

    fn parse(body: &Value) -> Result<(Request, Option<ClientToken>), String> {
        strict_json::parse(body.to_string().as_bytes())
            .and_then(ScheduleRequestBody::into_request)
            .map_err(|error| match error {
                ApiError::Validation(message) => message,
                other => panic!("unexpected error {other:?}"),
            })
    }

    /// Changes one field, given as a JSON pointer, and returns the error.
    fn error_with(pointer: &str, value: Value) -> String {
        let mut body = valid();
        *body.pointer_mut(pointer).unwrap() = value;
        parse(&body).unwrap_err()
    }

    #[test]
    fn parses_a_complete_request() {
        let (request, token) = parse(&valid()).unwrap();
        assert_eq!(request, test_request(Timestamp::from_millis(1_020_000)));
        assert_eq!(token, Some("token".to_owned().try_into().unwrap()));
    }

    #[test]
    fn optional_fields_have_defaults() {
        let body = json!({
            "ScheduleExpression": "at(2027-01-05T13:00:00)",
            "FlexibleTimeWindow": { "Mode": "OFF" },
            "Target": { "Url": "https://example.com/" }
        });
        let (request, token) = parse(&body).unwrap();
        let start = Timestamp::parse_utc("2027-01-05T13:00:00").unwrap();
        let window = Window::new(start, Duration::ZERO).unwrap();
        assert_eq!(request.timing, Timing::Once(window));
        assert_eq!(request.target.input, "");
        assert_eq!(request.retry.max_retries, DEFAULT_RETRIES);
        assert_eq!(request.retry.max_age_seconds, DEFAULT_MAX_AGE_SECONDS);
        assert_eq!(token, None);
    }

    #[test]
    fn unsupported_expressions_are_errors() {
        for expression in [
            "rate(30 seconds)",
            "cron(0 12 * * *)",
            "at(tomorrow)",
            "at(2027-01-05T13:00:00Z)",
            "at(2027-01-05T13:00:01)",
            "2027-01-05T13:00:00",
        ] {
            let message = error_with("/ScheduleExpression", expression.into());
            assert!(message.contains("ScheduleExpression"), "{message}");
        }
    }

    #[test]
    fn recurring_schedules_are_returned_as_they_were_created() {
        let mut body = valid();
        body["StartDate"] = json!("2027-01-05T13:00:00");
        assert!(parse(&body).unwrap_err().contains("StartDate"));
        body["ScheduleExpression"] = json!("cron(0/5 9-17 ? * MON-FRI *)");
        body["EndDate"] = json!("2027-02-05T13:00:00");
        let run = Run {
            time: Timestamp::from_millis(300_000),
            last: Some(PastRun {
                time: Timestamp::from_millis(0),
                attempts: 3,
                finished_at: Timestamp::from_millis(9000),
                error: Some("status 503".to_owned()),
            }),
        };
        let mut schedule = test_schedule("a");
        schedule.request = parse(&body).unwrap().0;
        schedule.run_delay = Duration::from_secs(7);
        schedule.progress.run = Some(run);
        let returned = serde_json::to_value(ScheduleBody::from(schedule)).unwrap();
        for field in [
            "ScheduleExpression",
            "StartDate",
            "EndDate",
            "FlexibleTimeWindow",
        ] {
            assert_eq!(returned[field], body[field]);
        }
        assert_eq!(returned["EventId"], "ida-300000");
        assert_eq!(returned["FireTime"], "1970-01-01T00:05:07.000Z");
        let last_run = json!({
            "ScheduleTime": "1970-01-01T00:00:00.000Z",
            "State": "FAILED",
            "Attempts": 3,
            "FinishTime": "1970-01-01T00:00:09.000Z",
            "LastError": "status 503"
        });
        assert_eq!(returned["LastRun"], last_run);

        for date in ["soon", "2027-02-05T13:00:30"] {
            body["EndDate"] = json!(date);
            assert!(parse(&body).unwrap_err().contains("EndDate"));
        }
    }

    #[test]
    fn unknown_fields_are_errors() {
        let mut body = valid();
        body["GroupName"] = json!("default");
        assert!(parse(&body).unwrap_err().contains("GroupName"));
        let mut body = valid();
        body["Target"]["RoleArn"] = json!("arn:aws:iam::1:role/r");
        assert!(parse(&body).unwrap_err().contains("RoleArn"));
    }

    #[test]
    fn times_are_in_the_given_zone() {
        let mut body = valid();
        body["ScheduleExpression"] = json!("at(2027-07-01T09:00:00)");
        body["ScheduleExpressionTimezone"] = json!("Europe/Paris");
        let request = parse(&body).unwrap().0;
        let Timing::Once(window) = &request.timing else {
            panic!("it runs once");
        };
        assert_eq!(window.start().format_utc(), "2027-07-01T07:00:00");
        let mut schedule = test_schedule("a");
        schedule.request = request;
        let returned = serde_json::to_value(ScheduleBody::from(schedule)).unwrap();
        for field in ["ScheduleExpression", "ScheduleExpressionTimezone"] {
            assert_eq!(returned[field], body[field]);
        }

        body["ScheduleExpression"] = json!("at(2027-03-28T02:30:00)");
        assert!(parse(&body).unwrap_err().contains("does not exist"));
        body["ScheduleExpressionTimezone"] = json!("Paris");
        assert!(parse(&body).unwrap_err().contains("Timezone"));
    }

    /// Callers use the last day that can be written for "never".
    #[test]
    fn the_end_of_time_gets_a_message_that_helps() {
        let mut body = valid();
        body["ScheduleExpression"] = json!("at(9999-12-31T23:59:00)");
        assert!(parse(&body).unwrap_err().contains("too far ahead"));
        body["ScheduleExpression"] = json!("rate(1 day)");
        body["EndDate"] = json!("9999-12-31T23:59:00");
        assert!(parse(&body).unwrap_err().contains("Without an EndDate"));
        body["EndDate"] = json!("9999-12-29T23:59:00");
        parse(&body).unwrap();
    }

    #[test]
    fn the_window_length_must_fit_the_mode() {
        let window = "/FlexibleTimeWindow";
        for value in [
            json!({ "Mode": "OFF", "MaximumWindowInMinutes": 5 }),
            json!({ "Mode": "FLEXIBLE" }),
            json!({ "Mode": "FLEXIBLE", "MaximumWindowInMinutes": 0 }),
            json!({ "Mode": "FLEXIBLE", "MaximumWindowInMinutes": 1441 }),
        ] {
            let message = error_with(window, value);
            assert!(message.contains("MaximumWindowInMinutes"), "{message}");
        }
    }

    #[test]
    fn bad_tokens_and_urls_are_errors() {
        assert!(error_with("/ClientToken", json!("a b")).contains("ClientToken"));
        assert!(error_with("/ClientToken", json!("")).contains("ClientToken"));
        assert!(error_with("/Target/Url", json!("nonsense")).contains("Url"));
    }

    #[test]
    fn a_url_is_not_repaired() {
        let is_valid = |url: &str| match parse_url(url) {
            Ok(_) => true,
            Err(ApiError::Validation(_)) => false,
            Err(other) => panic!("unexpected error {other:?}"),
        };
        for url in [
            "https://example.com",
            "https://example.com:8443/a%20b?c=d:e",
            "https://b\u{fc}cher.example/\u{e4}",
        ] {
            assert!(is_valid(url), "{url:?}");
        }
        for url in [
            " https://example.com/",
            "https://example.com/\n",
            "https://exam\tple.com/",
            "https://example.com/a b",
            "https://example.com/\0",
            "https://example.com/\u{85}",
            r"https:\\example.com\a",
            r"https://example.com\a",
            "https:example.com",
            "https:/example.com",
            "https:///example.com",
            "//example.com",
            "https://",
        ] {
            assert!(!is_valid(url), "{url:?}");
        }
        // The parser would leave most of this out.
        let long = format!("https://example.com/{}", "a/../".repeat(1000));
        assert!(matches!(
            parse_url(&long),
            Err(ApiError::Refused(Reason::TargetNotAllowed, _))
        ));
    }

    #[test]
    fn a_schedule_is_returned_in_the_form_it_was_created_in() {
        let body = serde_json::to_value(ScheduleBody::from(test_schedule("a"))).unwrap();
        let request = valid();
        for field in ["FlexibleTimeWindow", "Target"] {
            assert_eq!(body[field], request[field]);
        }
        assert_eq!(body["ScheduleExpression"], "at(1970-01-01T00:16:40)");
        assert_eq!(body["ScheduleExpressionTimezone"], "UTC");
        assert_eq!(body["Name"], "a");
        assert_eq!(body["State"], "SCHEDULED");
        assert_eq!(body["FireTime"], "1970-01-01T00:16:40.000Z");
        assert_eq!(body["NextAttemptTime"], "1970-01-01T00:16:40.000Z");
        assert_eq!(body.get("FinishTime"), None);
    }

    #[test]
    fn a_list_query_is_checked() {
        let parse = |change: fn(&mut ListSchedulesQuery)| {
            let mut query = ListSchedulesQuery {
                state: Some("FAILED".to_owned()),
                since: None,
                max_results: None,
                next_token: None,
            };
            change(&mut query);
            query.parse()
        };
        let plain = parse(|_| {}).unwrap();
        assert_eq!(plain.listed, Listed::Failed { since: None });
        assert_eq!((plain.limit, plain.after), (20, None));
        let all = parse(|query| query.state = None).unwrap();
        assert_eq!(all.listed, Listed::All);
        assert!(parse(|query| query.max_results = Some(100)).is_ok());

        let bad: [fn(&mut ListSchedulesQuery); 10] = [
            |query| query.state = Some("DELIVERED".to_owned()),
            |query| {
                query.state = None;
                query.since = Some("2027-01-05T13:00:00".to_owned());
            },
            |query| query.max_results = Some(0),
            |query| query.max_results = Some(101),
            |query| query.since = Some("yesterday".to_owned()),
            |query| query.next_token = Some(String::new()),
            |query| query.next_token = Some("5".to_owned()),
            |query| query.next_token = Some("x.a".to_owned()),
            |query| query.next_token = Some("5.a#b".to_owned()),
            |query| query.next_token = Some("99999999999999999999.a".to_owned()),
        ];
        for change in bad {
            assert!(matches!(parse(change), Err(ApiError::Validation(_))));
        }
    }

    #[test]
    fn a_next_token_leads_back_to_its_position() {
        for name in ["a", "1.5", "-x_.y"] {
            let position = ListPosition {
                time: Timestamp::from_millis(1_799_154_000_123),
                name: name.try_into().unwrap(),
            };
            let token = format_next_token(&position);
            assert_eq!(parse_next_token(&token).unwrap(), position);
        }
    }
}
