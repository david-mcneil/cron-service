//! Converts items between the form that the [`kv`] interface uses and that of
//! DynamoDB.
//!
//! Something else may have written to the table, for example a person who
//! repaired an item by hand. This file therefore copes with values that this
//! program never writes.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use kv::{Attributes, Cursor, IndexEntry, IndexSchema, Key, KvError, StoredItem, Value, Version};

use crate::{PARTITION, SORT, VERSION, string};

type Item = HashMap<String, AttributeValue>;

/// A value in the form of DynamoDB, which takes numbers as text.
pub fn to_attribute(value: &Value) -> AttributeValue {
    match value {
        Value::String(text) => string(text),
        Value::Integer(number) => AttributeValue::N(number.to_string()),
    }
}

/// A whole item in the form of DynamoDB, where the key and the version are
/// attributes like the others.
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
/// query that includes it fail. The caller finds the attribute missing, and an
/// update of the item leaves it alone.
pub fn from_dynamodb(mut item: Item) -> Result<StoredItem, KvError> {
    let key = take_key(&mut item)?;
    // No write uses an empty version, so an item without one can be read but
    // not replaced.
    let version = Version::new(take_string(&mut item, VERSION).unwrap_or_default());
    let attributes = item
        .into_iter()
        .filter_map(|(name, value)| Some((name, from_attribute(value)?)))
        .collect();
    Ok(StoredItem {
        key,
        attributes,
        version,
    })
}

/// Takes the key out of an item, so that only the attributes of the caller stay
/// in it.
pub fn take_key(item: &mut Item) -> Result<Key, KvError> {
    Ok(Key {
        partition: take_string(item, PARTITION)?,
        sort: take_string(item, SORT)?,
    })
}

/// Reads what an index says about an item. Without the value that it is sorted
/// by, an entry is of no use, so that is an error.
pub fn take_entry(mut item: Item, index: &IndexSchema) -> Result<IndexEntry, KvError> {
    let sort_attribute = &index.sort_attribute;
    let sort = item.remove(sort_attribute).and_then(from_attribute);
    let key = take_key(&mut item)?;
    let included = index
        .included_attributes
        .iter()
        .filter_map(|name| Some((name.clone(), from_attribute(item.remove(name)?)?)))
        .collect();
    match sort {
        Some(sort) => Ok(IndexEntry {
            key,
            sort,
            included,
        }),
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

/// Takes a text out of an item that every item must have, such as a part of its
/// key.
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

    fn by(sort_attribute: &str) -> IndexSchema {
        IndexSchema {
            name: "index".to_owned(),
            partition_attribute: "group".to_owned(),
            sort_attribute: sort_attribute.to_owned(),
            included_attributes: vec!["note".to_owned(), "missing".to_owned()],
        }
    }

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
    fn what_cannot_be_represented_is_left_out() {
        let attributes = Attributes::from([("name".to_owned(), "x".into())]);
        let mut item = to_dynamodb(&Key::new("p", "s"), &attributes, &Version::new("v"));
        item.insert("fraction".to_owned(), AttributeValue::N("1.5".to_owned()));
        item.insert("boolean".to_owned(), AttributeValue::Bool(true));
        item.remove(VERSION);

        let read = from_dynamodb(item).unwrap();
        assert_eq!(read.attributes, attributes);
        assert_eq!(read.version, Version::new(""));
    }

    #[test]
    fn index_entries_carry_their_sort_value_and_what_is_included() {
        let attributes = Attributes::from([
            ("rank".to_owned(), 7.into()),
            ("note".to_owned(), "x".into()),
        ]);
        let key = Key::new("p", "s");
        let item = to_dynamodb(&key, &attributes, &Version::new("v"));
        assert_eq!(
            take_entry(item.clone(), &by("rank")),
            Ok(IndexEntry {
                key,
                sort: 7.into(),
                included: Attributes::from([("note".to_owned(), "x".into())]),
            })
        );
        assert!(take_entry(item, &by("other")).is_err());
    }

    #[test]
    fn a_page_can_end_at_an_entry_that_cannot_be_read() {
        let key = Key::new("p", "s");
        let mut item = to_dynamodb(&key, &Attributes::new(), &Version::new("v"));
        item.insert("rank".to_owned(), AttributeValue::N("1.5".to_owned()));
        assert!(take_entry(item.clone(), &by("rank")).is_err());
        let cursor = take_index_cursor(item, "rank").unwrap();
        assert_eq!(cursor.index_position(), Ok(("1.5", key)));
    }
}
