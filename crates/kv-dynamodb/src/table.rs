use std::time::Duration;

use aws_sdk_dynamodb::error::{BuildError, SdkError};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, GlobalSecondaryIndex, KeySchemaElement, KeyType, Projection,
    ProjectionType, ScalarAttributeType, TableStatus, TimeToLiveSpecification,
};
use kv::{KvError, ValueType};

use crate::{DynamoDbStore, PARTITION, SORT, to_kv_error};

const ACTIVE_POLL: Duration = Duration::from_secs(1);
const ACTIVE_ATTEMPTS: u32 = 120;

impl DynamoDbStore {
    /// Creates the table and its indexes unless the table already exists, and
    /// waits until it can be used. An existing table is not altered.
    pub async fn create_table_if_missing(&self) -> Result<(), KvError> {
        let created = self
            .table_request()
            .map_err(|error| KvError::Invalid(error.to_string()))?
            .send()
            .await;
        match created {
            Ok(_) => {}
            // Another process may be creating it right now, so still wait.
            Err(SdkError::ServiceError(error)) if error.err().is_resource_in_use_exception() => {
                return self.wait_until_active().await;
            }
            Err(error) => return Err(to_kv_error(error)),
        }
        self.wait_until_active().await?;
        self.enable_expiry().await
    }

    fn table_request(
        &self,
    ) -> Result<
        aws_sdk_dynamodb::operation::create_table::builders::CreateTableFluentBuilder,
        BuildError,
    > {
        let mut request = self
            .client
            .create_table()
            .table_name(&self.schema.name)
            // Capacity follows the traffic, with nothing to configure.
            .billing_mode(BillingMode::PayPerRequest)
            .key_schema(key_element(PARTITION, KeyType::Hash)?)
            .key_schema(key_element(SORT, KeyType::Range)?)
            .attribute_definitions(definition(PARTITION, ValueType::String)?)
            .attribute_definitions(definition(SORT, ValueType::String)?);

        let mut indexed: Vec<&String> = Vec::new();
        for index in &self.schema.indexes {
            indexed.extend([&index.partition_attribute, &index.sort_attribute]);
            request = request.global_secondary_indexes(
                GlobalSecondaryIndex::builder()
                    .index_name(&index.name)
                    .key_schema(key_element(&index.partition_attribute, KeyType::Hash)?)
                    .key_schema(key_element(&index.sort_attribute, KeyType::Range)?)
                    .projection(
                        Projection::builder()
                            .projection_type(ProjectionType::KeysOnly)
                            .build(),
                    )
                    .build()?,
            );
        }
        // DynamoDB rejects a definition that is repeated.
        indexed.sort();
        indexed.dedup();
        for name in indexed {
            if let Some(value_type) = self.schema.attributes.get(name) {
                request = request.attribute_definitions(definition(name, *value_type)?);
            }
        }
        Ok(request)
    }

    async fn wait_until_active(&self) -> Result<(), KvError> {
        for _ in 0..ACTIVE_ATTEMPTS {
            let output = self
                .client
                .describe_table()
                .table_name(&self.schema.name)
                .send()
                .await
                .map_err(to_kv_error)?;
            let status = output.table.and_then(|table| table.table_status);
            if status == Some(TableStatus::Active) {
                return Ok(());
            }
            tokio::time::sleep(ACTIVE_POLL).await;
        }
        Err(KvError::Unavailable(format!(
            "table {:?} did not become active",
            self.schema.name
        )))
    }

    async fn enable_expiry(&self) -> Result<(), KvError> {
        let Some(attribute) = &self.schema.expiry_attribute else {
            return Ok(());
        };
        let specification = TimeToLiveSpecification::builder()
            .attribute_name(attribute)
            .enabled(true)
            .build()
            .map_err(|error| KvError::Invalid(error.to_string()))?;
        self.client
            .update_time_to_live()
            .table_name(&self.schema.name)
            .time_to_live_specification(specification)
            .send()
            .await
            .map_err(to_kv_error)?;
        Ok(())
    }
}

fn key_element(name: &str, key_type: KeyType) -> Result<KeySchemaElement, BuildError> {
    KeySchemaElement::builder()
        .attribute_name(name)
        .key_type(key_type)
        .build()
}

fn definition(name: &str, value_type: ValueType) -> Result<AttributeDefinition, BuildError> {
    AttributeDefinition::builder()
        .attribute_name(name)
        .attribute_type(match value_type {
            ValueType::String => ScalarAttributeType::S,
            ValueType::Integer => ScalarAttributeType::N,
        })
        .build()
}
