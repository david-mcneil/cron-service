//! Checks that a server goes on delivering events when nobody reads its logs, and
//! that nothing secret is in them. These tests start the real program, because the
//! logs belong to the whole process.

#![expect(
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used,
    reason = "a test fails by panicking"
)]

use std::io::{BufRead, BufReader, PipeReader, PipeWriter, Read, Write};
use std::net::TcpListener;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::Duration;

use cron_service::logs;
use reqwest::{Client, Method, StatusCode};
use sha2::{Digest, Sha256};

struct Process(Child);

impl Drop for Process {
    #[expect(clippy::let_underscore_must_use, reason = "the process may have ended")]
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts a server whose logs go to a pipe, and returns its address.
fn start() -> (Process, String) {
    start_at("info")
}

fn start_at(level: &str) -> (Process, String) {
    let mut process = Command::new(env!("CARGO_BIN_EXE_cron-service"))
        .args(["dev", "--port", "0"])
        .env("RUST_LOG", level)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut address = String::new();
    let output = process.stdout.take().unwrap();
    BufReader::new(output).read_line(&mut address).unwrap();
    (Process(process), address.trim().to_owned())
}

fn client() -> Client {
    let client = Client::builder().no_proxy();
    client.timeout(Duration::from_secs(5)).build().unwrap()
}

/// The minute that has begun, for which an event is delivered at once.
fn this_minute() -> String {
    let time = jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:00");
    time.to_string()
}

/// Schedules an event for the minute that has begun, and waits until its
/// delivery is stored.
async fn deliver(client: &Client, url: &str) {
    let time = this_minute();
    let schedule = serde_json::json!({
        "ScheduleExpression": format!("at({time})"),
        "FlexibleTimeWindow": { "Mode": "OFF" },
        "Target": { "Url": format!("{url}/dev/inbox/a") }
    });
    let address = format!("{url}/schedules/a");
    let request = client.post(&address).bearer_auth("dev").json(&schedule);
    assert_eq!(request.send().await.unwrap().status(), StatusCode::OK);
    wait_for_state(client, &address, "dev", "DELIVERED").await;
}

async fn wait_for_state(client: &Client, address: &str, key: &str, state: &str) {
    for _ in 0..100 {
        let answer = client.get(address).bearer_auth(key).send().await;
        let schedule: serde_json::Value = answer.unwrap().json().await.unwrap();
        if schedule["State"] == state {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the event did not become {state}");
}

/// Kills a server and returns what it has logged.
fn logs_of(mut process: Process) -> String {
    thread::sleep(Duration::from_millis(300));
    process.0.kill().unwrap();
    let mut text = String::new();
    let mut output = process.0.stderr.take().unwrap();
    output.read_to_string(&mut text).unwrap();
    text
}

#[tokio::test]
async fn logs_that_nobody_reads_do_not_stop_a_server() {
    let (_process, url) = start();
    let client = client();
    // A pipe usually holds 64 KB, and each request writes a line of about 200
    // bytes.
    for _ in 0..1000 {
        let request = client.get(format!("{url}/schedules/none"));
        let answer = request.bearer_auth("dev").send().await.unwrap();
        assert_eq!(answer.status(), StatusCode::NOT_FOUND);
    }
    deliver(&client, &url).await;
}

#[tokio::test]
async fn a_server_goes_on_when_the_reader_of_its_logs_dies() {
    let (mut process, url) = start();
    drop(process.0.stderr.take());
    deliver(&client(), &url).await;
    assert!(process.0.try_wait().unwrap().is_none());
}

/// A pipe that takes nothing more. It stays full until the reader is dropped.
fn full_pipe() -> (PipeReader, PipeWriter) {
    let (reader, writer) = std::io::pipe().unwrap();
    let mut filler = writer.try_clone().unwrap();
    thread::spawn(move || while filler.write_all(&[b'x'; 1024]).is_ok() {});
    thread::sleep(Duration::from_millis(300));
    (reader, writer)
}

/// Fails if the process does not end.
fn wait(mut process: Process) -> ExitStatus {
    for _ in 0..100 {
        if let Some(status) = process.0.try_wait().unwrap() {
            return status;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!("the process does not end");
}

/// Otherwise a server that cannot go on would never be replaced.
#[test]
fn an_error_ends_the_program_even_if_nobody_reads_it() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port().to_string();
    let mut command = Command::new(env!("CARGO_BIN_EXE_cron-service"));
    command.args(["dev", "--port", &port]).stdout(Stdio::null());

    let output = command.output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(text.contains("cannot listen on"), "{text}");

    let (_reader, writer) = full_pipe();
    let process = Process(command.stderr(writer).spawn().unwrap());
    assert_eq!(wait(process).code(), Some(1));
}

/// Panics in a thread while logging as a server does.
#[test]
#[ignore = "is started by the test below, in a process of its own"]
fn panics_in_a_thread() {
    let _logs = logs::start(logs::Format::Json);
    let thread = thread::spawn(|| panic!("a test of panics"));
    assert!(thread.join().is_err());
}

#[test]
fn a_panic_is_logged_and_waits_for_nobody() {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "panics_in_a_thread", "--ignored", "--nocapture"])
        .env("RUST_LOG", "info")
        .stdout(Stdio::null());

    let output = command.output().unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stderr).unwrap();
    let line: serde_json::Value = serde_json::from_str(text.trim()).unwrap();
    assert_eq!(line["level"], "ERROR");
    assert_eq!(line["fields"]["reason"], "a test of panics");

    let (_reader, writer) = full_pipe();
    let process = Process(command.stderr(writer).spawn().unwrap());
    assert!(wait(process).success());
}

/// The lines wait in memory, and no key is needed to cause one.
#[tokio::test]
async fn no_request_makes_a_long_line() {
    let (process, url) = start();
    let long = "a".repeat(20_000);
    for (method, path) in [
        (Method::GET, format!("/schedules/{long}")),
        (Method::GET, format!("/{long}")),
        (
            Method::from_bytes(long.as_bytes()).unwrap(),
            "/schedules/a".to_owned(),
        ),
        (
            Method::from_bytes(long.as_bytes()).unwrap(),
            "/admin/keys/a".to_owned(),
        ),
    ] {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "only what the server logs matters"
        )]
        let _ = client()
            .request(method, format!("{url}{path}"))
            .send()
            .await;
    }
    let text = logs_of(process);
    assert!(text.contains("handled a request"), "{text}");
    let longest = text.lines().map(str::len).max().unwrap();
    assert!(longest < 1000, "{longest}");
}

/// Being refused is free, so a caller can go on without an end. Everybody else is
/// logged as before.
#[tokio::test]
async fn refused_calls_do_not_fill_the_log() {
    let (process, url) = start();
    let client = client();
    let call = async |key: &str, status: StatusCode| {
        let request = client.get(format!("{url}/schedules/none"));
        let answer = request.bearer_auth(key).send().await.unwrap();
        assert_eq!(answer.status(), status);
    };
    for _ in 0..500 {
        call("wrong", StatusCode::UNAUTHORIZED).await;
    }
    for _ in 0..50 {
        call("dev", StatusCode::NOT_FOUND).await;
    }
    let text = logs_of(process);
    let count = |status: &str| {
        let lines = text
            .lines()
            .filter(|line| line.contains("handled a request"));
        // The time at the start of a line can have the same digits.
        let after = lines.filter_map(|line| line.split_once("status"));
        after.filter(|(_, rest)| rest.contains(status)).count()
    };
    // Some seconds may have passed.
    assert!((10..50).contains(&count("401")), "{text}");
    assert_eq!(count("404"), 50);
}

/// Neither keys nor inputs nor the URLs of targets, also at the level that somebody
/// sets to look for a problem. Whoever knows the URL of a target can often use it.
#[tokio::test]
async fn nothing_secret_is_logged() {
    let (process, url) = start_at("debug");
    let client = client();
    let key = "secret-key";
    let hash: String = Sha256::digest(key)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let add_key = client
        .put(format!("{url}/admin/keys/{hash}"))
        .bearer_auth("admin")
        .body(r#"{"Tenant":"acme"}"#);
    assert_eq!(add_key.send().await.unwrap().status(), StatusCode::OK);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let refuses = listener.local_addr().unwrap();
    drop(listener);
    let works = format!("{url}/dev/inbox/secret-path");
    let fails = format!("http://{refuses}/secret-path?token=secret-token");
    for (name, target, state) in [("a", works, "DELIVERED"), ("b", fails, "FAILED")] {
        let schedule = serde_json::json!({
            "ScheduleExpression": format!("at({})", this_minute()),
            "FlexibleTimeWindow": { "Mode": "OFF" },
            "Target": {
                "Url": target,
                "Input": "secret-input",
                "RetryPolicy": { "MaximumRetryAttempts": 0 }
            }
        });
        let address = format!("{url}/schedules/{name}");
        let request = client.post(&address).bearer_auth(key).json(&schedule);
        assert_eq!(request.send().await.unwrap().status(), StatusCode::OK);
        wait_for_state(&client, &address, key, state).await;
    }

    let text = logs_of(process);
    assert!(text.contains("delivery failed"), "{text}");
    let bad = text.lines().find(|line| line.contains("secret"));
    assert_eq!(bad, None);
}
