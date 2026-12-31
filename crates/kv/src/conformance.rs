//! Tests that define what a [`KvStore`] must do.
//!
//! The service relies on details in which stores could differ, such as what a
//! write returns when somebody else was faster. Every store runs [`check_all`]
//! from its own tests, so one can be used in place of another. The table for
//! this is created from [`schema`]. Each check uses its own partitions, so they
//! can share a table.

#![expect(clippy::unwrap_used, reason = "a failed check should panic")]

use std::collections::BTreeMap;
use std::time::Duration;

use crate::{
    Attributes, Changes, Condition, Cursor, IndexQuery, IndexSchema, Key, KvError, KvStore,
    PartitionQuery, TableSchema, Value, ValueType, Version,
};

/// How long an index may take to show a write before a check fails.
const INDEX_DEADLINE: Duration = Duration::from_secs(10);

pub fn schema(table_name: &str) -> TableSchema {
    TableSchema {
        name: table_name.to_owned(),
        attributes: BTreeMap::from([
            ("group".to_owned(), ValueType::String),
            ("rank".to_owned(), ValueType::Integer),
            ("note".to_owned(), ValueType::String),
            ("expiresAt".to_owned(), ValueType::Integer),
        ]),
        indexes: vec![IndexSchema {
            name: "by-rank".to_owned(),
            partition_attribute: "group".to_owned(),
            sort_attribute: "rank".to_owned(),
            included_attributes: vec!["note".to_owned()],
        }],
        expiry_attribute: Some("expiresAt".to_owned()),
    }
}

/// Runs every check. Panics at the first one that fails.
pub async fn check_all(store: &dyn KvStore) {
    reads_back_what_was_written(store).await;
    creates_only_when_absent(store).await;
    replaces_only_when_unchanged(store).await;
    replacing_an_item_drops_its_old_attributes(store).await;
    updates_only_what_it_names(store).await;
    updates_only_when_unchanged(store).await;
    deletes_only_when_unchanged(store).await;
    a_version_does_not_match_a_recreated_item(store).await;
    only_one_of_many_concurrent_writers_succeeds(store).await;
    pages_through_a_partition_in_byte_order(store).await;
    index_returns_matching_items_in_order(store).await;
    pages_through_an_index_whose_items_change(store).await;
    continues_an_index_query_from_any_position(store).await;
    index_holds_only_items_with_both_attributes(store).await;
    index_entries_carry_the_included_attributes(store).await;
    invalid_requests_are_rejected(store).await;
}

fn attributes<const N: usize>(pairs: [(&str, Value); N]) -> Attributes {
    pairs
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect()
}

fn note(text: &str) -> Attributes {
    attributes([("note", text.into())])
}

async fn reads_back_what_was_written(store: &dyn KvStore) {
    let key = Key::new("read-back", "a");
    assert_eq!(store.get(&key).await, Ok(None));

    let written = attributes([
        ("note", "héllo \"world\"".into()),
        ("rank", (-7).into()),
        ("group", "g".into()),
    ]);
    let version = store
        .put(&key, written.clone(), Condition::Absent)
        .await
        .unwrap();

    let item = store.get(&key).await.unwrap().unwrap();
    assert_eq!(item.key, key);
    assert_eq!(item.attributes, written);
    assert_eq!(item.version, version);
}

async fn creates_only_when_absent(store: &dyn KvStore) {
    let key = Key::new("create", "a");
    store
        .put(&key, note("first"), Condition::Absent)
        .await
        .unwrap();
    assert_eq!(
        store.put(&key, note("second"), Condition::Absent).await,
        Err(KvError::Conflict)
    );
    let item = store.get(&key).await.unwrap().unwrap();
    assert_eq!(item.attributes, note("first"));
}

async fn replaces_only_when_unchanged(store: &dyn KvStore) {
    let key = Key::new("replace", "a");
    let first = store.put(&key, note("1"), Condition::Absent).await.unwrap();
    let second = store
        .put(&key, note("2"), Condition::Unchanged(first.clone()))
        .await
        .unwrap();
    assert_ne!(first, second);
    assert_eq!(
        store
            .put(&key, note("3"), Condition::Unchanged(first))
            .await,
        Err(KvError::Conflict)
    );
    let item = store.get(&key).await.unwrap().unwrap();
    assert_eq!(item.attributes, note("2"));
}

async fn replacing_an_item_drops_its_old_attributes(store: &dyn KvStore) {
    let key = Key::new("replace-all", "a");
    let version = store
        .put(&key, attributes([("rank", 1.into())]), Condition::Absent)
        .await
        .unwrap();
    store
        .put(&key, note("only this"), Condition::Unchanged(version))
        .await
        .unwrap();
    let item = store.get(&key).await.unwrap().unwrap();
    assert_eq!(item.attributes, note("only this"));
}

fn changes<const N: usize>(pairs: [(&str, Option<Value>); N]) -> Changes {
    pairs
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect()
}

async fn updates_only_what_it_names(store: &dyn KvStore) {
    let key = Key::new("update", "a");
    let ranked = [
        ("note", "kept".into()),
        ("group", "update".into()),
        ("rank", 1.into()),
    ];
    let first = store
        .put(&key, attributes(ranked), Condition::Absent)
        .await
        .unwrap();
    let query = index_query("update", 100, 10);
    wait_for_index(store, &query, std::slice::from_ref(&key)).await;

    // Removing an attribute that is not there is no error.
    let change = changes([
        ("rank", None),
        ("expiresAt", None),
        ("group", Some("other".into())),
    ]);
    let second = store.update(&key, change, &first).await.unwrap();
    let item = store.get(&key).await.unwrap().unwrap();
    assert_eq!(
        item.attributes,
        attributes([("note", "kept".into()), ("group", "other".into())])
    );
    assert_eq!(item.version, second);
    assert_ne!(first, second);
    wait_for_index(store, &query, &[]).await;

    let change = changes([("rank", Some(5.into())), ("group", Some("update".into()))]);
    store.update(&key, change, &second).await.unwrap();
    wait_for_index(store, &query, std::slice::from_ref(&key)).await;
}

async fn updates_only_when_unchanged(store: &dyn KvStore) {
    let key = Key::new("update-if", "a");
    let change = |text: &str| changes([("note", Some(text.into()))]);
    let first = store.put(&key, note("1"), Condition::Absent).await.unwrap();
    let second = store.update(&key, change("2"), &first).await.unwrap();
    assert_eq!(
        store.update(&key, change("3"), &first).await,
        Err(KvError::Conflict)
    );
    let item = store.get(&key).await.unwrap().unwrap();
    assert_eq!(item.attributes, note("2"));

    // An update never brings back an item.
    store.delete(&key, &second).await.unwrap();
    assert_eq!(
        store.update(&key, change("4"), &second).await,
        Err(KvError::Conflict)
    );
    assert_eq!(store.get(&key).await, Ok(None));
}

async fn deletes_only_when_unchanged(store: &dyn KvStore) {
    let key = Key::new("delete", "a");
    let first = store.put(&key, note("1"), Condition::Absent).await.unwrap();
    let second = store
        .put(&key, note("2"), Condition::Unchanged(first.clone()))
        .await
        .unwrap();
    assert_eq!(store.delete(&key, &first).await, Err(KvError::Conflict));
    assert_eq!(store.delete(&key, &second).await, Ok(()));
    assert_eq!(store.get(&key).await, Ok(None));
    assert_eq!(store.delete(&key, &second).await, Err(KvError::Conflict));
}

async fn a_version_does_not_match_a_recreated_item(store: &dyn KvStore) {
    let key = Key::new("recreate", "a");
    let old = store.put(&key, note("1"), Condition::Absent).await.unwrap();
    store.delete(&key, &old).await.unwrap();
    assert_eq!(
        store
            .put(&key, note("2"), Condition::Unchanged(old.clone()))
            .await,
        Err(KvError::Conflict)
    );
    store.put(&key, note("1"), Condition::Absent).await.unwrap();
    assert_eq!(store.delete(&key, &old).await, Err(KvError::Conflict));
}

async fn only_one_of_many_concurrent_writers_succeeds(store: &dyn KvStore) {
    let key = Key::new("race", "a");
    let version = store.put(&key, note("0"), Condition::Absent).await.unwrap();
    let write =
        |text: &'static str| store.put(&key, note(text), Condition::Unchanged(version.clone()));
    let (a, b, c, d) = tokio::join!(write("a"), write("b"), write("c"), write("d"));
    let results = [a, b, c, d];
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert!(
        results
            .iter()
            .all(|result| matches!(result, Ok(_) | Err(KvError::Conflict)))
    );
}

async fn pages_through_a_partition_in_byte_order(store: &dyn KvStore) {
    // "Z" sorts before "a" by bytes, and after it in most languages.
    let sorted = ["10", "9", "Z", "a", "b"];
    for sort in ["b", "9", "a", "10", "Z"] {
        let key = Key::new("pages", sort);
        store
            .put(&key, note(sort), Condition::Absent)
            .await
            .unwrap();
    }
    // A neighbouring partition, which must not leak into the results.
    store
        .put(&Key::new("pages2", "a"), note("x"), Condition::Absent)
        .await
        .unwrap();

    let mut query = PartitionQuery {
        partition: "pages".to_owned(),
        limit: 2,
        cursor: None,
    };
    let mut found = Vec::new();
    loop {
        let page = store.query(&query).await.unwrap();
        assert!(page.items.len() <= 2);
        found.extend(page.items.into_iter().map(|item| item.key.sort));
        match page.cursor {
            Some(cursor) => query.cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(found, sorted);
}

/// Queries an index until it returns `expected`, since an index may lag.
async fn wait_for_index(store: &dyn KvStore, query: &IndexQuery, expected: &[Key]) {
    let deadline = tokio::time::Instant::now() + INDEX_DEADLINE;
    loop {
        let entries = store.query_index(query).await.unwrap().entries;
        assert!(
            entries.is_sorted_by_key(|entry| &entry.sort)
                && entries.iter().all(|entry| entry.sort <= query.up_to),
            "wrong sort values: {entries:?}"
        );
        let found: Vec<_> = entries.into_iter().map(|entry| entry.key).collect();
        if found == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the index returned {found:?} instead of {expected:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn index_query(group: &str, up_to: i64, limit: usize) -> IndexQuery {
    IndexQuery {
        index: "by-rank".to_owned(),
        partition: group.into(),
        up_to: up_to.into(),
        limit,
        cursor: None,
    }
}

async fn index_returns_matching_items_in_order(store: &dyn KvStore) {
    let key = |name: &str| Key::new(format!("index-order-{name}"), "a");
    for (name, group, rank) in [
        ("ten", "order", 10),
        ("two", "order", 2),
        ("three", "order", 3),
        ("other", "order2", 1),
    ] {
        store
            .put(
                &key(name),
                attributes([("group", group.into()), ("rank", rank.into())]),
                Condition::Absent,
            )
            .await
            .unwrap();
    }
    let all = [key("two"), key("three"), key("ten")];
    wait_for_index(store, &index_query("order", 100, 10), &all).await;
    wait_for_index(store, &index_query("order", 100, 2), &all[..2]).await;
    // The bound is inclusive.
    wait_for_index(store, &index_query("order", 3, 10), &all[..2]).await;
    wait_for_index(store, &index_query("order", 1, 10), &[]).await;
}

/// Many items share a rank, so a position has to tell them apart. The item at
/// the position is deleted before the next page is read.
async fn pages_through_an_index_whose_items_change(store: &dyn KvStore) {
    let mut versions = BTreeMap::new();
    for number in 0..7 {
        let key = Key::new(format!("index-pages-{number}"), "a");
        let ranked = attributes([("group", "pages".into()), ("rank", (number / 4).into())]);
        let version = store.put(&key, ranked, Condition::Absent).await.unwrap();
        versions.insert(key, version);
    }
    let mut query = index_query("pages", 100, 10);
    let deadline = tokio::time::Instant::now() + INDEX_DEADLINE;
    while store.query_index(&query).await.unwrap().entries.len() < versions.len() {
        assert!(tokio::time::Instant::now() < deadline, "the index lags");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    query.limit = 2;
    let mut found = Vec::new();
    loop {
        let page = store.query_index(&query).await.unwrap();
        assert!(page.entries.len() <= 2);
        let last = page.entries.last().map(|entry| entry.key.clone());
        found.extend(page.entries.into_iter().map(|entry| entry.key));
        let Some(cursor) = page.cursor else { break };
        // The page after the end can be empty.
        if let Some(last) = last {
            let version = versions.get(&last).unwrap();
            store.delete(&last, version).await.unwrap();
        }
        query.cursor = Some(cursor);
    }
    found.sort();
    assert_eq!(found, versions.into_keys().collect::<Vec<_>>());
}

/// Negative values sort like any others, and a position needs no entry.
async fn continues_an_index_query_from_any_position(store: &dyn KvStore) {
    let key = |name: &str| Key::new(format!("index-position-{name}"), "a");
    let ranks = [("a", -30), ("b", -9), ("c", 0), ("d", 4)];
    for (name, rank) in ranks {
        let ranked = attributes([("group", "position".into()), ("rank", rank.into())]);
        let created = store.put(&key(name), ranked, Condition::Absent).await;
        created.unwrap();
    }
    let all = ranks.map(|(name, _)| key(name));
    let mut query = index_query("position", 4, 10);
    wait_for_index(store, &query, &all).await;
    for (rank, name, rest) in [
        ("-100", "z", &all[..]),
        ("-30", "a", &all[1..]),
        ("-20", "a", &all[1..]),
        ("-9", "b", &all[2..]),
        ("0", "c", &all[3..]),
        ("4", "d", &[]),
    ] {
        query.cursor = Some(Cursor::in_index(rank, &key(name)));
        wait_for_index(store, &query, rest).await;
    }
    query.up_to = 0.into();
    query.cursor = Some(Cursor::in_index("-30", &key("a")));
    wait_for_index(store, &query, &all[1..3]).await;
}

async fn index_holds_only_items_with_both_attributes(store: &dyn KvStore) {
    let member = attributes([("group", "sparse".into()), ("rank", 1.into())]);
    let key = Key::new("sparse", "a");
    let query = index_query("sparse", 100, 10);

    let version = store
        .put(&key, member.clone(), Condition::Absent)
        .await
        .unwrap();
    wait_for_index(store, &query, std::slice::from_ref(&key)).await;

    // Removing one of the two attributes takes the item out of the index.
    let without_rank = attributes([("group", "sparse".into())]);
    let version = store
        .put(&key, without_rank, Condition::Unchanged(version))
        .await
        .unwrap();
    wait_for_index(store, &query, &[]).await;

    let version = store
        .put(&key, member, Condition::Unchanged(version))
        .await
        .unwrap();
    wait_for_index(store, &query, std::slice::from_ref(&key)).await;

    store.delete(&key, &version).await.unwrap();
    wait_for_index(store, &query, &[]).await;
}

async fn index_entries_carry_the_included_attributes(store: &dyn KvStore) {
    let key = Key::new("included", "a");
    let query = index_query("included", 100, 10);
    let member = [("group", "included".into()), ("rank", 1.into())];
    let mut version = None;
    // Any item can lack an attribute that is included. A change to one shows in
    // the index although the item keeps its place there.
    for note in [Some("first"), Some("second"), None] {
        let mut item = attributes(member.clone());
        item.insert("expiresAt".to_owned(), (1 << 40).into());
        item.extend(note.map(|note| ("note".to_owned(), note.into())));
        let condition = version.map_or(Condition::Absent, Condition::Unchanged);
        version = Some(store.put(&key, item, condition).await.unwrap());

        let expected = note.map(|note| ("note".to_owned(), note.into()));
        let expected: Attributes = expected.into_iter().collect();
        let deadline = tokio::time::Instant::now() + INDEX_DEADLINE;
        loop {
            let entries = store.query_index(&query).await.unwrap().entries;
            if let [entry] = entries.as_slice()
                && entry.included == expected
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the index returned {entries:?} instead of {expected:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

async fn invalid_requests_are_rejected(store: &dyn KvStore) {
    fn assert_invalid<T: std::fmt::Debug>(result: Result<T, KvError>) {
        assert!(matches!(result, Err(KvError::Invalid(_))), "{result:?}");
    }
    let key = Key::new("invalid", "a");
    for bad_key in [Key::new("invalid", "a#b"), Key::new("in#valid", "a")] {
        assert_invalid(store.get(&bad_key).await);
        assert_invalid(store.put(&bad_key, note("x"), Condition::Absent).await);
    }
    let undeclared = attributes([("color", "red".into())]);
    assert_invalid(store.put(&key, undeclared, Condition::Absent).await);
    let version = Version::new("none");
    for value in [Some("red".into()), None] {
        let undeclared = changes([("color", value)]);
        assert_invalid(store.update(&key, undeclared, &version).await);
    }
    assert_invalid(store.query_index(&index_query("g", 1, 0)).await);
    assert_invalid(
        store
            .query(&PartitionQuery {
                partition: "invalid".to_owned(),
                limit: 0,
                cursor: None,
            })
            .await,
    );
    assert_eq!(store.get(&key).await, Ok(None));
}
