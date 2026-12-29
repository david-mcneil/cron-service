//! Runs against DynamoDB Local. `scripts/test-dynamodb.sh` starts it and runs
//! these tests, which are ignored otherwise.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use kv::conformance;
use kv_dynamodb::DynamoDbStore;
use uuid::Uuid;

async fn new_store() -> DynamoDbStore {
    let endpoint = std::env::var("DYNAMODB_ENDPOINT")
        .expect("DYNAMODB_ENDPOINT must be set to the address of DynamoDB Local");
    let schema = conformance::schema(&format!("conformance-{}", Uuid::new_v4()));
    let store = DynamoDbStore::connect(schema, Some(&endpoint), Duration::from_secs(5)).await;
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
async fn creating_an_existing_table_does_nothing() {
    let store = new_store().await;
    store.create_table_if_missing().await.unwrap();
}
