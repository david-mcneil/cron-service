//! Runs against DynamoDB Local. `scripts/test-dynamodb.sh` starts it and runs
//! these tests, which are ignored otherwise.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use kv::conformance;
use kv_dynamodb::DynamoDbStore;
use uuid::Uuid;

async fn connect(table: &str) -> DynamoDbStore {
    let endpoint = std::env::var("DYNAMODB_ENDPOINT")
        .expect("DYNAMODB_ENDPOINT must be set to the address of DynamoDB Local");
    let schema = conformance::schema(table);
    DynamoDbStore::connect(schema, Some(&endpoint), Duration::from_secs(5)).await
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
