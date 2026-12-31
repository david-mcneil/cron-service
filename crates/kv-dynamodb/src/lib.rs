//! The [`kv`] interface on Amazon DynamoDB.
//!
//! Each item is stored with its attributes as DynamoDB attributes of the same
//! name, so that indexes can use them. The adapter's own attributes start with
//! an underscore to keep them apart.

mod convert;
mod table;

use std::time::Duration;

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_config::retry::RetryConfig;
use aws_config::timeout::TimeoutConfig;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_dynamodb::types::AttributeValue;
use kv::{
    Attributes, Changes, Condition, Cursor, IndexPage, IndexQuery, Key, KvError, KvStore, Page,
    PartitionQuery, StoredItem, TableSchema, ValueType, Version,
};
use uuid::Uuid;

const PARTITION: &str = "_pk";
const SORT: &str = "_sk";
/// DynamoDB has no item version of its own, so the adapter writes one.
const VERSION: &str = "_version";

pub struct DynamoDbStore {
    client: Client,
    schema: TableSchema,
}

impl DynamoDbStore {
    /// Connects with the credentials and region found in the environment.
    /// `endpoint` replaces the AWS endpoint, for DynamoDB Local.
    pub async fn connect(
        schema: TableSchema,
        endpoint: Option<&str>,
        call_timeout: Duration,
    ) -> Self {
        let mut loader = aws_config::defaults(BehaviorVersion::latest())
            // Callers decide whether to retry. Retrying here as well would
            // multiply the load on a store that is already struggling.
            .retry_config(RetryConfig::disabled())
            .timeout_config(
                TimeoutConfig::builder()
                    .operation_timeout(call_timeout)
                    .build(),
            );
        if let Some(endpoint) = endpoint {
            loader = loader.endpoint_url(endpoint);
        }
        Self {
            client: Client::new(&loader.load().await),
            schema,
        }
    }
}

#[async_trait]
impl KvStore for DynamoDbStore {
    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        self.schema.check_key(key)?;
        let output = self
            .client
            .get_item()
            .table_name(&self.schema.name)
            .key(PARTITION, string(&key.partition))
            .key(SORT, string(&key.sort))
            .consistent_read(true)
            .send()
            .await
            .map_err(to_kv_error)?;
        output.item.map(convert::from_dynamodb).transpose()
    }

    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        query.check()?;
        let start = query.cursor.as_ref().map(|cursor| {
            // The start key is the last key read, so the sort key is enough to
            // rebuild it.
            [
                (PARTITION.to_owned(), string(&query.partition)),
                (SORT.to_owned(), string(cursor.as_str())),
            ]
            .into()
        });
        let output = self
            .client
            .query()
            .table_name(&self.schema.name)
            .key_condition_expression("#partition = :partition")
            .expression_attribute_names("#partition", PARTITION)
            .expression_attribute_values(":partition", string(&query.partition))
            .set_exclusive_start_key(start)
            .limit(to_limit(query.limit)?)
            .consistent_read(true)
            .send()
            .await
            .map_err(to_kv_error)?;
        let cursor = output
            .last_evaluated_key
            .map(|mut key| convert::take_string(&mut key, SORT).map(Cursor::new))
            .transpose()?;
        let items = output
            .items
            .unwrap_or_default()
            .into_iter()
            .map(convert::from_dynamodb)
            .collect::<Result<_, _>>()?;
        Ok(Page { items, cursor })
    }

    async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError> {
        let index = self.schema.check_index_query(query)?;
        let sort_type = self.schema.attributes.get(&index.sort_attribute);
        let start = query
            .cursor
            .as_ref()
            .map(|cursor| {
                let (sort, key) = cursor.index_position()?;
                let sort = match sort_type {
                    Some(ValueType::Integer) => AttributeValue::N(sort.to_owned()),
                    _ => string(sort),
                };
                let partition = convert::to_attribute(&query.partition);
                Ok([
                    (PARTITION.to_owned(), string(&key.partition)),
                    (SORT.to_owned(), string(&key.sort)),
                    (index.partition_attribute.clone(), partition),
                    (index.sort_attribute.clone(), sort),
                ]
                .into())
            })
            .transpose()?;
        // DynamoDB refuses a query that names an attribute which the index does
        // not hold. An index that was created without it is therefore an error,
        // and does not look like an index whose items all lack it.
        let mut wanted = "#key, #item_sort, #sort".to_owned();
        let mut request = self.client.query();
        for (number, name) in index.included_attributes.iter().enumerate() {
            wanted += &format!(", #included{number}");
            request = request.expression_attribute_names(format!("#included{number}"), name);
        }
        let output = request
            .table_name(&self.schema.name)
            .index_name(&index.name)
            .projection_expression(wanted)
            .expression_attribute_names("#key", PARTITION)
            .expression_attribute_names("#item_sort", SORT)
            .key_condition_expression("#partition = :partition AND #sort <= :up_to")
            .expression_attribute_names("#partition", &index.partition_attribute)
            .expression_attribute_names("#sort", &index.sort_attribute)
            .expression_attribute_values(":partition", convert::to_attribute(&query.partition))
            .expression_attribute_values(":up_to", convert::to_attribute(&query.up_to))
            .set_exclusive_start_key(start)
            .limit(to_limit(query.limit)?)
            .send()
            .await
            .map_err(to_kv_error)?;
        let cursor = output
            .last_evaluated_key
            .map(|key| convert::take_index_cursor(key, &index.sort_attribute))
            .transpose()?;
        // Something else may have written an entry that cannot be read. It is
        // left out, so that it does not hide the others.
        let entries = output
            .items
            .unwrap_or_default()
            .into_iter()
            .filter_map(|item| {
                convert::take_entry(item, index)
                    .inspect_err(|error| tracing::warn!(%error, "skipped an index entry"))
                    .ok()
            })
            .collect();
        Ok(IndexPage { entries, cursor })
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        self.schema.check_put(key, &attributes)?;
        // A random version is never reused, even after a delete, so a version
        // read before an item was deleted cannot match its replacement.
        let version = Version::new(Uuid::new_v4().to_string());
        let mut request = self
            .client
            .put_item()
            .table_name(&self.schema.name)
            .set_item(Some(convert::to_dynamodb(key, &attributes, &version)));
        request = match condition {
            Condition::Absent => request
                .condition_expression("attribute_not_exists(#partition)")
                .expression_attribute_names("#partition", PARTITION),
            Condition::Unchanged(expected) => request
                .condition_expression("#version = :expected")
                .expression_attribute_names("#version", VERSION)
                .expression_attribute_values(":expected", string(expected.as_str())),
        };
        request.send().await.map_err(to_kv_error)?;
        Ok(version)
    }

    async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError> {
        self.schema.check_update(key, &changes)?;
        let next = Version::new(Uuid::new_v4().to_string());
        let mut request = self
            .client
            .update_item()
            .table_name(&self.schema.name)
            .key(PARTITION, string(&key.partition))
            .key(SORT, string(&key.sort))
            .condition_expression("#version = :expected")
            .expression_attribute_names("#version", VERSION)
            .expression_attribute_values(":expected", string(version.as_str()))
            .expression_attribute_values(":next", string(next.as_str()));
        // Names go in by reference, since some are reserved words.
        let mut set = vec!["#version = :next".to_owned()];
        let mut remove = Vec::new();
        for (index, (name, value)) in changes.into_iter().enumerate() {
            request = request.expression_attribute_names(format!("#a{index}"), name);
            match value {
                Some(value) => {
                    set.push(format!("#a{index} = :a{index}"));
                    request = request.expression_attribute_values(
                        format!(":a{index}"),
                        convert::to_attribute(&value),
                    );
                }
                None => remove.push(format!("#a{index}")),
            }
        }
        let mut expression = format!("SET {}", set.join(", "));
        if !remove.is_empty() {
            expression += &format!(" REMOVE {}", remove.join(", "));
        }
        request
            .update_expression(expression)
            .send()
            .await
            .map_err(to_kv_error)?;
        Ok(next)
    }

    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        self.schema.check_key(key)?;
        self.client
            .delete_item()
            .table_name(&self.schema.name)
            .key(PARTITION, string(&key.partition))
            .key(SORT, string(&key.sort))
            .condition_expression("#version = :expected")
            .expression_attribute_names("#version", VERSION)
            .expression_attribute_values(":expected", string(version.as_str()))
            .send()
            .await
            .map_err(to_kv_error)?;
        Ok(())
    }
}

fn string(text: &str) -> AttributeValue {
    AttributeValue::S(text.to_owned())
}

fn to_limit(limit: usize) -> Result<i32, KvError> {
    i32::try_from(limit).map_err(|_| KvError::Invalid("the limit is too large".to_owned()))
}

/// Decides which kind of error the caller sees, and so whether it reads the
/// item again, corrects the call or tries later.
fn to_kv_error<E>(error: SdkError<E>) -> KvError
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    let service_error = error.as_service_error();
    let code = service_error.and_then(ProvideErrorMetadata::code);
    let message = service_error.and_then(ProvideErrorMetadata::message);
    let description = match (code, message) {
        (Some(code), Some(message)) => format!("{code}: {message}"),
        (Some(code), None) => code.to_owned(),
        // Not an answer from DynamoDB, for example a timeout. The error's own
        // text leaves out the cause.
        _ => DisplayErrorContext(&error).to_string(),
    };
    match code {
        Some("ConditionalCheckFailedException") => KvError::Conflict,
        Some("ValidationException") => KvError::Invalid(description),
        // Everything else might work later, including throttling, timeouts
        // and a table or permission that an operator still has to fix.
        _ => KvError::Unavailable(description),
    }
}
