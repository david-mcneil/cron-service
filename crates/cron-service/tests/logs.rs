//! Checks that a server does its work whatever happens to its logs.

#![allow(clippy::unwrap_used)]

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use reqwest::{Client, StatusCode};

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts a server whose logs go to a pipe, and returns its address.
fn start() -> (Process, String) {
    let mut process = Command::new(env!("CARGO_BIN_EXE_cron-service"))
        .args(["dev", "--port", "0"])
        .env("RUST_LOG", "info")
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

/// Schedules an event for the minute that has begun, and waits until its
/// delivery is stored.
async fn deliver(client: &Client, url: &str) {
    let time = jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:00");
    let schedule = serde_json::json!({
        "ScheduleExpression": format!("at({time})"),
        "FlexibleTimeWindow": { "Mode": "OFF" },
        "Target": { "Url": format!("{url}/dev/inbox/a") }
    });
    let address = format!("{url}/schedules/a");
    let request = client.post(&address).bearer_auth("dev").json(&schedule);
    assert_eq!(request.send().await.unwrap().status(), StatusCode::OK);
    for _ in 0..100 {
        let answer = client.get(&address).bearer_auth("dev").send().await;
        let schedule: serde_json::Value = answer.unwrap().json().await.unwrap();
        if schedule["State"] == "DELIVERED" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the event was not delivered");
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
