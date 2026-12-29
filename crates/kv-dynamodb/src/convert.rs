//! Conversions between `kv` items and DynamoDB items.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use kv::{Attributes, Cursor, IndexEntry, Key, KvError, StoredItem, Value, Version};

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

/// Something other than this adapter may have written to the table. What it
/// cannot represent is left out, so that one such item does not make every
/// query that includes it fail. `is_complete` tells the caller about it.
pub fn from_dynamodb(mut item: Item) -> Result<StoredItem, KvError> {
    let key = take_key(&mut item)?;
    // No write uses an empty version, so an item without one can be read but
    // not replaced.
    let version = Version::new(take_string(&mut item, VERSION).unwrap_or_default());
    let count = item.len();
    let attributes: Attributes = item
        .into_iter()
        .filter_map(|(name, value)| Some((name, from_attribute(value)?)))
        .collect();
    Ok(StoredItem {
        key,
        is_complete: attributes.len() == count,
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

pub fn take_entry(mut item: Item, sort_attribute: &str) -> Result<IndexEntry, KvError> {
    let sort = item.remove(sort_attribute).and_then(from_attribute);
    let key = take_key(&mut item)?;
    match sort {
        Some(sort) => Ok(IndexEntry { key, sort }),
        None => Err(KvError::Invalid(format!(
            "the attribute {sort_attribute:?} of {key:?} cannot be read"
        ))),
    }
}

/// Keeps the sort value as text, so that a page can end at an entry whose
/// value is not one that [`Value`] can hold.
pub fn take_index_cursor(mut item: Item, sort_attribute: &str) -> Result<Cursor, KvError> {
    let sort = match item.remove(sort_attribute) {
        Some(AttributeValue::S(text) | AttributeValue::N(text)) => text,
        _ => return Err(unreadable(sort_attribute)),
    };
    Ok(Cursor::in_index(&sort, &take_key(&mut item)?))
}

pub fn take_string(item: &mut Item, name: &str) -> Result<String, KvError> {
    match item.remove(name) {
        Some(AttributeValue::S(text)) => Ok(text),
        _ => Err(unreadable(name)),
    }
}

fn from_attribute(value: AttributeValue) -> Option<Value> {
    match value {
        AttributeValue::S(text) => Some(Value::String(text)),
        AttributeValue::N(digits) => digits.parse().map(Value::Integer).ok(),
        _ => None,
    }
}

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
                version,
                is_complete: true,
            }
        );
    }

    #[test]
    fn what_cannot_be_represented_is_left_out() {
        let attributes = Attributes::from([("name".to_owned(), "x".into())]);
        let mut item = to_dynamodb(&Key::new("p", "s"), &attributes, &Version::new("v"));
        item.insert("fraction".to_owned(), AttributeValue::N("1.5".to_owned()));
        item.insert("boolean".to_owned(), AttributeValue::Bool(true));
        item.remove(VERSION);

        let read = from_dynamodb(item).unwrap();
        assert_eq!(read.attributes, attributes);
        assert!(!read.is_complete);
        assert_eq!(read.version, Version::new(""));
    }

    #[test]
    fn index_entries_carry_their_sort_value() {
        let attributes = Attributes::from([("rank".to_owned(), 7.into())]);
        let key = Key::new("p", "s");
        let item = to_dynamodb(&key, &attributes, &Version::new("v"));
        let sort = 7.into();
        assert_eq!(
            take_entry(item.clone(), "rank"),
            Ok(IndexEntry { key, sort })
        );
        assert!(take_entry(item, "other").is_err());
    }

    #[test]
    fn a_page_can_end_at_an_entry_that_cannot_be_read() {
        let key = Key::new("p", "s");
        let mut item = to_dynamodb(&key, &Attributes::new(), &Version::new("v"));
        item.insert("rank".to_owned(), AttributeValue::N("1.5".to_owned()));
        assert!(take_entry(item.clone(), "rank").is_err());
        let cursor = take_index_cursor(item, "rank").unwrap();
        assert_eq!(cursor.index_position(), Ok(("1.5", key)));
    }
}
