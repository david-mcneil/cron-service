//! Checks that the world of the page behaves as the guides in the page say.

#![expect(
    clippy::indexing_slicing,
    clippy::unwrap_used,
    reason = "a test fails by panicking"
)]

use std::collections::BTreeSet;

use cron_service::table_schema;
use serde_json::{Map, Value, json};

use try_it::contents::Contents;
use try_it::happenings::{Happening, TimedHappening};
use try_it::targets::Outcome;
use try_it::world::{Command, ServerState, View, World};

/// Monday, 4 January 2027, 12:00:00.
const NOON: i64 = 1_799_064_000_000;
const MINUTE: i64 = 60_000;

/// A world with everything that has happened in it.
struct Page {
    world: World,
    happenings: Vec<TimedHappening>,
    last_id: u64,
}

impl Page {
    /// Three servers that have divided the shards, and a registered target.
    fn open() -> Self {
        let mut page = Self {
            world: World::new(NOON - MINUTE, 3).unwrap(),
            happenings: Vec::new(),
            last_id: 0,
        };
        page.pass(MINUTE / 2);
        page.call(
            "POST",
            "/targets",
            json!({ "Url": "https://shop.example/" }),
        );
        page.pass(1000);
        let code = page
            .sent()
            .find_map(|(_, _, body)| body["Code"].as_str().map(str::to_owned));
        let confirmation = json!({ "Url": "https://shop.example/", "Code": code.unwrap() });
        assert_eq!(
            page.call("POST", "/targets/confirm", confirmation),
            Some(200)
        );
        page.pass(MINUTE);
        page.happenings.clear();
        page
    }

    fn run(&mut self, command: Value) -> View {
        let command: Command = serde_json::from_value(command).unwrap();
        self.world.run(command).unwrap();
        let mut view = self.world.view().unwrap();
        self.happenings.append(&mut view.happenings);
        view
    }

    fn now(&self) -> i64 {
        self.world.view().unwrap().now
    }

    fn pass(&mut self, milliseconds: i64) -> View {
        self.run(json!({ "do": "pass", "milliseconds": milliseconds }))
    }

    /// Returns the status if the answer needs no time to pass.
    fn call(&mut self, method: &str, path: &str, body: Value) -> Option<u16> {
        self.last_id += 1;
        let mine = self.last_id;
        self.run(json!({
            "do": "call", "id": mine, "server": 0, "method": method, "path": path, "key": "acme",
            "body": body.to_string(),
        }));
        self.happenings
            .iter()
            .find_map(|timed| match timed.happening {
                Happening::Answered { id, status, .. } if id == mine => Some(status),
                _ => None,
            })
    }

    /// Creates a schedule for 12:01 and returns the moment that the service has picked.
    fn create(&mut self, name: &str) -> i64 {
        let body = json!({
            "ScheduleExpression": "at(2027-01-04T12:01:00)",
            "FlexibleTimeWindow": { "Mode": "OFF" },
            "Target": { "Url": "https://shop.example/hook", "Input": "{}" },
        });
        let status = self.call("POST", &format!("/schedules/{name}"), body);
        assert_eq!(status, Some(200));
        let view = self.world.view().unwrap();
        let schedule = view.schedules.iter().find(|s| s.name == name).unwrap();
        let minute = NOON + MINUTE;
        assert!((minute..=minute + MINUTE / 2).contains(&schedule.at));
        schedule.at
    }

    /// The time, the server and the body of every request to a target.
    fn sent(&self) -> impl Iterator<Item = (i64, usize, Value)> {
        self.happenings
            .iter()
            .filter_map(|timed| match &timed.happening {
                Happening::Sent { server, body, .. } => {
                    Some((timed.at, *server, serde_json::from_str(body).unwrap()))
                }
                _ => None,
            })
    }

    fn outcomes(&self) -> Vec<Outcome> {
        let outcome = |timed: &TimedHappening| match timed.happening {
            Happening::Ended { outcome, .. } => Some(outcome),
            _ => None,
        };
        self.happenings.iter().filter_map(outcome).collect()
    }
}

#[test]
fn an_event_is_sent_on_time_and_the_view_shows_it() {
    let mut page = Page::open();
    let due = page.create("a");
    let before = page.pass(due - 1000 - page.now());
    let schedule = &before.schedules[0];
    assert_eq!((before.now, schedule.state), (due - 1000, "scheduled"));
    assert_eq!(schedule.at, due);
    let after = page.pass(2000);
    assert_eq!(after.schedules[0].state, "delivered");
    let (at, server, _) = page.sent().next().unwrap();
    assert!((due..due + 50).contains(&at), "{}", at - due);
    assert_eq!(after.schedules[0].shard, None);
    let shard = before.schedules[0].shard.unwrap() as usize;
    assert_eq!(before.shards[shard], Some(server));
}

/// A retry is in another shard than the first attempt.
#[test]
fn the_view_shows_which_server_makes_the_next_attempt() {
    let mut page = Page::open();
    page.run(json!({
        "do": "set_target", "host": "shop.example",
        "behavior": { "answers": { "status": 503, "after_ms": 100 } },
    }));
    let due = page.create("a");
    let mut view = page.pass(due - 1000 - page.now());
    let mut shards = Vec::new();
    for attempt in 0..6 {
        let shard = view.schedules[0].shard.unwrap();
        let expected = view.shards[shard as usize];
        shards.push(shard);
        while page.outcomes().len() == attempt {
            page.pass(100);
        }
        // Lets the server store the outcome.
        view = page.pass(50);
        assert_eq!(view.schedules[0].state, "scheduled");
        let (_, server, _) = page.sent().nth(attempt).unwrap();
        assert_eq!(expected, Some(server), "attempt {attempt}");
    }
    assert!(shards.iter().any(|shard| *shard != shards[0]), "{shards:?}");
}

#[test]
fn time_stands_still_between_commands() {
    let mut page = Page::open();
    let before = page.now();
    std::thread::sleep(std::time::Duration::from_millis(20));
    page.create("a");
    assert_eq!(page.now(), before);
}

#[test]
fn the_others_take_over_from_a_killed_server() {
    let mut page = Page::open();
    page.run(json!({
        "do": "set_target", "host": "shop.example",
        "behavior": { "answers": { "status": 200, "after_ms": 3000 } },
    }));
    let due = page.create("a");
    page.pass(due + 1000 - page.now());
    let (_, killed, _) = page.sent().next().unwrap();
    let view = page.run(json!({ "do": "kill_server", "server": killed }));
    assert_eq!(view.servers[killed].state, ServerState::Killed);
    assert_eq!(view.schedules[0].state, "delivering");

    let view = page.pass(MINUTE);
    assert!(view.shards.iter().all(|s| s.is_some_and(|s| s != killed)));
    assert_eq!(view.schedules[0].state, "delivered");
    let servers: Vec<_> = page.sent().map(|(_, server, _)| server).collect();
    assert!(servers.len() == 2 && servers[1] != killed, "{servers:?}");
    assert_eq!(page.outcomes(), [Outcome::CutOff, Outcome::Status(200)]);
}

#[test]
fn a_server_that_stops_hands_its_shards_over() {
    let mut page = Page::open();
    page.run(json!({ "do": "stop_server", "server": 0 }));
    for _ in 0..200 {
        let view = page.pass(100);
        assert!(view.shards.iter().all(Option::is_some));
        if view.servers[0].state == ServerState::Stopped {
            assert!(!view.shards.contains(&Some(0)));
            return;
        }
    }
    panic!("the server did not stop");
}

#[test]
fn nothing_is_lost_while_the_store_fails() {
    let mut page = Page::open();
    let due = page.create("a");
    page.run(json!({ "do": "set_store", "behavior": "fails" }));
    let refused = page.call("GET", "/schedules/a", Value::Null);
    let view = page.pass(due + 30_000 - page.now());
    assert_eq!((refused, view.schedules[0].state), (None, "scheduled"));
    assert!(view.shards.iter().all(Option::is_none));
    assert_eq!(page.sent().count(), 0);

    page.run(json!({ "do": "set_store", "behavior": "works" }));
    let view = page.pass(MINUTE);
    assert_eq!(view.schedules[0].state, "delivered");
}

#[test]
fn a_target_that_is_silent_or_down_gets_more_attempts() {
    for (behavior, outcome) in [
        ("is_silent", Outcome::TimedOut),
        ("is_down", Outcome::Refused),
    ] {
        let mut page = Page::open();
        page.run(json!({ "do": "set_target", "host": "shop.example", "behavior": behavior }));
        let due = page.create("a");
        page.pass(due + MINUTE - page.now());
        let outcomes = page.outcomes();
        assert!(
            outcomes.len() > 1 && outcomes.iter().all(|o| *o == outcome),
            "{outcomes:?}"
        );
    }
}

#[test]
fn the_other_servers_send_what_one_cannot() {
    for is_repaired in [false, true] {
        let mut page = Page::open();
        let mut set_network = |works: bool| {
            page.run(json!({
                "do": "set_network", "server": 1, "host": "shop.example", "works": works,
            }));
        };
        set_network(false);
        if is_repaired {
            set_network(true);
        }
        let due = (0..30)
            .map(|n| page.create(&format!("a{n}")))
            .max()
            .unwrap();
        let view = page.pass(due + 2 * MINUTE - page.now());
        assert!(view.schedules.iter().all(|s| s.state == "delivered"));

        let servers: Vec<_> = page.sent().map(|(_, server, _)| server).collect();
        assert!(servers.contains(&1), "{servers:?}");
        let outcomes = page.outcomes();
        let accepted = outcomes.iter().filter(|o| **o == Outcome::Status(200));
        let lost = outcomes.iter().filter(|o| **o == Outcome::NotReached);
        assert_eq!(accepted.count(), 30);
        let of_broken = servers
            .iter()
            .filter(|server| **server == 1 && !is_repaired);
        assert_eq!(lost.count(), of_broken.count());
    }
}

/// The attributes of the item with this key.
fn item<'a>(contents: &'a Contents, partition: &str, sort: &str) -> &'a Map<String, Value> {
    let mut items = contents.items.iter();
    let item = items.find(|item| item.partition == partition && item.sort == sort);
    &item.unwrap().attributes
}

/// The names of the indexes that list this schedule.
fn indexes_with<'a>(contents: &'a Contents, partition: &str) -> Vec<&'a str> {
    let indexes = contents.indexes.iter();
    let with = indexes.filter(|index| index.entries.iter().any(|e| e.item[0] == partition));
    with.map(|index| index.name.as_str()).collect()
}

#[test]
fn the_page_can_look_at_everything_that_is_stored() {
    let mut page = Page::open();
    let due = page.create("report");
    let view = page.run(json!({ "do": "look" }));
    let contents = view.contents.unwrap();
    let stored = item(&contents, "schedule~acme~report", "schedule");
    assert_eq!(stored["dueAt"], due);
    assert_eq!(stored["state"], "scheduled");
    assert_eq!(
        indexes_with(&contents, "schedule~acme~report"),
        ["due", "created", "unfinished"]
    );
    // The server that polls the shard is one that the page knows.
    let shard = stored["dueShard"].as_u64().unwrap() as usize;
    let lease = item(&contents, "servers", &format!("shard{shard:02}"));
    let owner = &view.servers[view.shards[shard].unwrap()];
    assert_eq!(lease["leaseOwner"], owner.id.as_str());

    // A look must not let the servers do anything, and other views stay small.
    let again = page.run(json!({ "do": "look" }));
    assert_eq!(again.now, view.now);
    assert!(again.happenings.is_empty());
    let view = page.pass(due + 1000 - again.now);
    assert!(view.contents.is_none());

    let contents = page.run(json!({ "do": "look" })).contents.unwrap();
    let stored = item(&contents, "schedule~acme~report", "schedule");
    assert_eq!(stored["state"], "delivered");
    assert!(stored.get("dueAt").is_none());
    assert_eq!(indexes_with(&contents, "schedule~acme~report"), ["created"]);
}

#[test]
fn the_page_explains_every_attribute() {
    let page = include_str!("../page/items.js");
    let explained = page.split_once("const MEANS = {").unwrap().1;
    let explained = explained.split_once("\n};").unwrap().0;
    let explained: BTreeSet<_> = explained
        .lines()
        .filter_map(|line| Some(line.trim().split_once(": ")?.0))
        .collect();
    let schema = table_schema("page");
    let stored: BTreeSet<_> = schema.attributes.keys().map(String::as_str).collect();
    assert_eq!(explained, stored);
}
