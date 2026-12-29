//! Conversions between `kv` items and DynamoDB items.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use kv::{Attributes, Key, KvError, StoredItem, Value, Version};

use crate::{PARTITION, SORT, VERSION, string};

type Item = HashMap<String, AttributeValue>;

pub fn to_attribute(value: &Value) -> AttributeValue {
    match value {
        Value::String(text) => string(text),
        Value::Integer(number) => AttributeValue::N(number.to_string()),
    }
}

pub fn to_dynamodb(key: &Key, attributes: &Attributes, version: &Version) -> Item {
    let mut item: Item = attributes
        .iter()
        .map(|(name, value)| (name.clone(), to_attribute(value)))
        .collect();
    item.insert(PARTITION.to_owned(), string(&key.partition));
    item.insert(SORT.to_owned(), string(&key.sort));
    item.insert(VERSION.to_owned(), string(version.as_str()));
    item
}

pub fn from_dynamodb(mut item: Item) -> Result<StoredItem, KvError> {
    let key = take_key(&mut item)?;
    let version = Version::new(take_string(&mut item, VERSION)?);
    let attributes = item
        .into_iter()
        .map(|(name, value)| {
            let value = from_attribute(&name, value)?;
            Ok((name, value))
        })
        .collect::<Result<_, KvError>>()?;
    Ok(StoredItem {
        key,
        attributes,
        version,
    })
}

pub fn take_key(item: &mut Item) -> Result<Key, KvError> {
    Ok(Key {
        partition: take_string(item, PARTITION)?,
        sort: take_string(item, SORT)?,
    })
}

pub fn take_string(item: &mut Item, name: &str) -> Result<String, KvError> {
    match item.remove(name) {
        Some(AttributeValue::S(text)) => Ok(text),
        _ => Err(unreadable(name)),
    }
}

fn from_attribute(name: &str, value: AttributeValue) -> Result<Value, KvError> {
    match value {
        AttributeValue::S(text) => Ok(Value::String(text)),
        AttributeValue::N(digits) => digits
            .parse()
            .map(Value::Integer)
            .map_err(|_| unreadable(name)),
        _ => Err(unreadable(name)),
    }
}

/// The table holds something this adapter did not write.
fn unreadable(name: &str) -> KvError {
    KvError::Invalid(format!("the stored attribute {name:?} cannot be read"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn items_survive_a_round_trip() {
        let key = Key::new("p", "s");
        let attributes = Attributes::from([
            ("name".to_owned(), "x".into()),
            ("count".to_owned(), (-5).into()),
        ]);
        let version = Version::new("v1");
        let item = from_dynamodb(to_dynamodb(&key, &attributes, &version)).unwrap();
        assert_eq!(
            item,
            StoredItem {
                key,
                attributes,
                version
            }
        );
    }

    #[test]
    fn unexpected_attributes_are_errors() {
        let base = to_dynamodb(&Key::new("p", "s"), &Attributes::new(), &Version::new("v"));

        let mut fraction = base.clone();
        fraction.insert("n".to_owned(), AttributeValue::N("1.5".to_owned()));
        assert!(from_dynamodb(fraction).is_err());

        let mut boolean = base.clone();
        boolean.insert("b".to_owned(), AttributeValue::Bool(true));
        assert!(from_dynamodb(boolean).is_err());

        let mut unversioned = base;
        unversioned.remove(VERSION);
        assert!(from_dynamodb(unversioned).is_err());
    }
}
