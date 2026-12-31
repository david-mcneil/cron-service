//! Checks the store for DynamoDB: first what every store must do, and then what
//! is special about DynamoDB.
//!
//! These tests need DynamoDB Local, a version of DynamoDB for one machine.
//! `scripts/test-dynamodb.sh` starts it and runs them. They are ignored
//! otherwise.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "a test fails by panicking"
)]

use std::time::Duration;

use kv::{IndexQuery, KvError, KvStore, TableSchema, conformance};
use kv_dynamodb::DynamoDbStore;
use uuid::Uuid;

async fn connect(table: &str) -> DynamoDbStore {
    connect_with(conformance::schema(table)).await
}

async fn connect_with(schema: TableSchema) -> DynamoDbStore {
    DynamoDbStore::connect(schema, Some(&endpoint()), Duration::from_secs(5)).await
}

/// Where DynamoDB Local is. These tests create tables and write to them, so they
/// refuse to run against anything that is not on this machine.
fn endpoint() -> String {
    let endpoint = std::env::var("DYNAMODB_ENDPOINT")
        .expect("DYNAMODB_ENDPOINT must be set to the address of DynamoDB Local");
    let is_here = ["http://127.0.0.1:", "http://localhost:"]
        .iter()
        .any(|start| endpoint.starts_with(start));
    assert!(is_here, "DYNAMODB_ENDPOINT must be on this machine");
    endpoint
}

async fn new_store() -> DynamoDbStore {
    let store = connect(&format!("conformance-{}", Uuid::new_v4())).await;
    store.create_table_if_missing().await.unwrap();
    store
}

#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn conforms() {
    conformance::check_all(&new_store().await).await;
}

#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn servers_that_start_together_can_all_create_the_table() {
    let table = format!("together-{}", Uuid::new_v4());
    let (first, second) = (connect(&table).await, connect(&table).await);
    let (a, b) = tokio::join!(
        first.create_table_if_missing(),
        second.create_table_if_missing()
    );
    assert_eq!((a, b), (Ok(()), Ok(())));
    assert_eq!(first.expires_items().await, Ok(true));
    assert_eq!(first.refuses_deletion().await, Ok(true));
}

/// As if the process that created the table had stopped right afterwards.
#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn expiry_is_turned_on_for_a_table_that_already_exists() {
    let store = new_store().await;
    store.set_expiry(false).await.unwrap();
    assert_eq!(store.expires_items().await, Ok(false));
    store.create_table_if_missing().await.unwrap();
    assert_eq!(store.expires_items().await, Ok(true));
}

/// Without an error, such a table would seem to work.
#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn an_index_that_lacks_an_included_attribute_is_an_error() {
    let table = format!("older-{}", Uuid::new_v4());
    let mut older = conformance::schema(&table);
    older.indexes[0].included_attributes.clear();
    let query = IndexQuery {
        index: older.indexes[0].name.clone(),
        partition: "a".into(),
        up_to: 1.into(),
        limit: 1,
        cursor: None,
    };
    let store = connect_with(older).await;
    store.create_table_if_missing().await.unwrap();
    assert!(store.query_index(&query).await.is_ok());

    let result = connect(&table).await.query_index(&query).await;
    assert!(matches!(result, Err(KvError::Invalid(_))), "{result:?}");
}
