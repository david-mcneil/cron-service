//! Creates the table in DynamoDB and prepares it for use.
//!
//! A server does this when it starts, if its configuration says so. It works
//! however many servers start at the same moment, and also if an earlier one
//! stopped halfway.

use std::time::Duration;

use aws_sdk_dynamodb::error::{BuildError, ProvideErrorMetadata, SdkError};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, GlobalSecondaryIndex, KeySchemaElement, KeyType,
    PointInTimeRecoverySpecification, PointInTimeRecoveryStatus, Projection, ProjectionType,
    ScalarAttributeType, TableStatus, TimeToLiveSpecification, TimeToLiveStatus,
};
use kv::{IndexSchema, KvError, ValueType};

use crate::{DynamoDbStore, PARTITION, SORT, to_kv_error};

const USABLE_POLL: Duration = Duration::from_secs(1);
const USABLE_ATTEMPTS: u32 = 120;

impl DynamoDbStore {
    /// Creates the table and its indexes unless the table already exists,
    /// waits until it can be used, and turns on the deletion of expired items and
    /// the backups. A new table is protected from being deleted. The keys and
    /// indexes of an existing table are not altered, and neither is that
    /// protection.
    pub async fn create_table_if_missing(&self) -> Result<(), KvError> {
        let created = self
            .table_request()
            .map_err(|error| KvError::Invalid(error.to_string()))?
            .send()
            .await;
        match created {
            Ok(_) => {}
            Err(SdkError::ServiceError(error)) if error.err().is_resource_in_use_exception() => {}
            Err(error) => return Err(to_kv_error(error)),
        }
        // Also for a table that exists. Another process may be creating it
        // right now, or may have stopped before it had turned on expiry.
        self.wait_until_usable().await?;
        // Before expiry, so that nothing is ever deleted without a backup.
        self.turn_on_backups().await?;
        if self.expires_items().await? {
            return Ok(());
        }
        match self.set_expiry(true).await {
            Ok(()) => Ok(()),
            // Another process may have done it at the same moment, which makes
            // this request an error.
            Err(_) if self.expires_items().await? => Ok(()),
            Err(error) => Err(error),
        }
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
            .deletion_protection_enabled(true)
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
                    .projection(projection(index))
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

    /// DynamoDB creates a table in the background, which takes some seconds.
    async fn wait_until_usable(&self) -> Result<(), KvError> {
        for _ in 0..USABLE_ATTEMPTS {
            let described = self
                .client
                .describe_table()
                .table_name(&self.schema.name)
                .send()
                .await;
            match described {
                Ok(output) => {
                    let status = output.table.and_then(|table| table.table_status);
                    if status.as_ref().is_some_and(is_usable) {
                        return Ok(());
                    }
                }
                // For a moment after its creation, DynamoDB may answer that
                // the table does not exist.
                Err(SdkError::ServiceError(error))
                    if error.err().is_resource_not_found_exception() => {}
                Err(error) => return Err(to_kv_error(error)),
            }
            tokio::time::sleep(USABLE_POLL).await;
        }
        Err(KvError::Unavailable(format!(
            "table {:?} is still not ready after {USABLE_ATTEMPTS} checks",
            self.schema.name
        )))
    }

    /// Whether DynamoDB refuses to delete the table, whoever asks for it.
    pub async fn refuses_deletion(&self) -> Result<bool, KvError> {
        let output = self
            .client
            .describe_table()
            .table_name(&self.schema.name)
            .send()
            .await
            .map_err(to_kv_error)?;
        let refuses = output
            .table
            .and_then(|table| table.deletion_protection_enabled);
        Ok(refuses == Some(true))
    }

    /// Whether DynamoDB keeps backups from which the table can be restored to how
    /// it was at any moment of the last days. DynamoDB Local cannot do that, and
    /// answers with an error.
    pub async fn can_be_restored(&self) -> Result<bool, KvError> {
        let output = self
            .client
            .describe_continuous_backups()
            .table_name(&self.schema.name)
            .send()
            .await
            .map_err(to_kv_error)?;
        let status = output
            .continuous_backups_description
            .and_then(|backups| backups.point_in_time_recovery_description)
            .and_then(|recovery| recovery.point_in_time_recovery_status);
        Ok(status == Some(PointInTimeRecoveryStatus::Enabled))
    }

    /// Turns the backups on, unless they are on already.
    async fn turn_on_backups(&self) -> Result<(), KvError> {
        if self.can_be_restored().await == Ok(true) {
            return Ok(());
        }
        let specification = PointInTimeRecoverySpecification::builder()
            .point_in_time_recovery_enabled(true)
            .build()
            .map_err(|error| KvError::Invalid(error.to_string()))?;
        for _ in 0..USABLE_ATTEMPTS {
            let updated = self
                .client
                .update_continuous_backups()
                .table_name(&self.schema.name)
                .point_in_time_recovery_specification(specification.clone())
                .send()
                .await;
            match updated {
                Ok(_) => return Ok(()),
                // DynamoDB is still preparing the backups of a new table.
                Err(SdkError::ServiceError(error))
                    if error.err().is_continuous_backups_unavailable_exception() => {}
                // DynamoDB Local has no backups, and holds nothing that needs them.
                Err(SdkError::ServiceError(error))
                    if error.err().code() == Some("UnknownOperationException") =>
                {
                    return Ok(());
                }
                Err(error) => return Err(to_kv_error(error)),
            }
            tokio::time::sleep(USABLE_POLL).await;
        }
        Err(KvError::Unavailable(format!(
            "the backups of table {:?} are still not on after {USABLE_ATTEMPTS} attempts",
            self.schema.name
        )))
    }

    /// Whether DynamoDB deletes expired items. If it does not, they pile up.
    pub async fn expires_items(&self) -> Result<bool, KvError> {
        let output = self
            .client
            .describe_time_to_live()
            .table_name(&self.schema.name)
            .send()
            .await
            .map_err(to_kv_error)?;
        let Some(expiry) = output.time_to_live_description else {
            return Ok(false);
        };
        let is_on = matches!(
            expiry.time_to_live_status,
            Some(TimeToLiveStatus::Enabled | TimeToLiveStatus::Enabling)
        );
        Ok(is_on && expiry.attribute_name == self.schema.expiry_attribute)
    }

    /// Turns the deletion of expired items on or off.
    pub async fn set_expiry(&self, enabled: bool) -> Result<(), KvError> {
        let Some(attribute) = &self.schema.expiry_attribute else {
            return Ok(());
        };
        let specification = TimeToLiveSpecification::builder()
            .attribute_name(attribute)
            .enabled(enabled)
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

/// A table that is being updated, for example to add an index, can be read and
/// written all the while. The update can take hours.
fn is_usable(status: &TableStatus) -> bool {
    matches!(status, TableStatus::Active | TableStatus::Updating)
}

fn projection(index: &IndexSchema) -> Projection {
    let included = &index.included_attributes;
    if included.is_empty() {
        // DynamoDB rejects an empty list.
        return Projection::builder()
            .projection_type(ProjectionType::KeysOnly)
            .build();
    }
    Projection::builder()
        .projection_type(ProjectionType::Include)
        .set_non_key_attributes(Some(included.clone()))
        .build()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_can_be_used_while_it_is_updated() {
        assert!(is_usable(&TableStatus::Active));
        assert!(is_usable(&TableStatus::Updating));
        assert!(!is_usable(&TableStatus::Creating));
        assert!(!is_usable(&TableStatus::Deleting));
    }
}
