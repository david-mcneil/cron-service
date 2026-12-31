//! What the store holds: every item, and every entry of the indexes.
//!
//! The page shows it as it is, for people who want to see what the service writes.

use kv::{IndexQuery, IndexSchema, Key, KvStore, MAX_INTEGER, MemoryStore, StoredItem, Value};
use serde::Serialize;
use serde_json::{Map, Value as Json};

use crate::world::Error;

/// How many entries of an index are read at once.
const PAGE_SIZE: usize = 1000;

#[derive(Debug, Serialize)]
pub struct Contents {
    /// In the order of their keys.
    pub items: Vec<Item>,
    pub indexes: Vec<Index>,
}

#[derive(Debug, Serialize)]
pub struct Item {
    pub partition: String,
    pub sort: String,
    pub version: String,
    pub attributes: Map<String, Json>,
}

#[derive(Debug, Serialize)]
pub struct Index {
    pub name: String,
    /// The attribute that says in which part of the index an item is.
    pub partition_attribute: String,
    /// The attribute that puts the items of a part in order.
    pub sort_attribute: String,
    pub entries: Vec<Entry>,
}

/// An item as an index lists it.
#[derive(Debug, Serialize)]
pub struct Entry {
    pub partition: Json,
    pub sort: Json,
    /// The key of the item.
    pub item: [String; 2],
    /// The other attributes that the index has.
    pub included: Map<String, Json>,
}

impl Contents {
    /// The entries come from the indexes themselves, so the page shows what a query
    /// would find.
    pub async fn read(store: &MemoryStore) -> Result<Self, Error> {
        let items = store.items();
        let mut indexes = Vec::new();
        for schema in &store.schema().indexes {
            indexes.push(Index {
                name: schema.name.clone(),
                partition_attribute: schema.partition_attribute.clone(),
                sort_attribute: schema.sort_attribute.clone(),
                entries: entries(store, schema, &items).await?,
            });
        }
        Ok(Self {
            items: items.into_iter().map(Item::from).collect(),
            indexes,
        })
    }
}

async fn entries(
    store: &MemoryStore,
    index: &IndexSchema,
    items: &[StoredItem],
) -> Result<Vec<Entry>, Error> {
    let parts = items
        .iter()
        .filter_map(|item| item.attributes.get(&index.partition_attribute));
    let mut parts: Vec<_> = parts.collect();
    parts.sort();
    parts.dedup();
    let mut entries = Vec::new();
    for part in parts {
        let mut query = IndexQuery {
            index: index.name.clone(),
            partition: part.clone(),
            up_to: MAX_INTEGER.into(),
            limit: PAGE_SIZE,
            cursor: None,
        };
        loop {
            let page = store.query_index(&query).await?;
            entries.extend(page.entries.into_iter().map(|entry| Entry {
                partition: json(part.clone()),
                sort: json(entry.sort),
                item: key_parts(entry.key),
                included: json_object(entry.included),
            }));
            query.cursor = page.cursor;
            if query.cursor.is_none() {
                break;
            }
        }
    }
    Ok(entries)
}

impl From<StoredItem> for Item {
    fn from(item: StoredItem) -> Self {
        let [partition, sort] = key_parts(item.key);
        Self {
            partition,
            sort,
            version: item.version.as_str().to_owned(),
            attributes: json_object(item.attributes),
        }
    }
}

fn key_parts(key: Key) -> [String; 2] {
    [key.partition, key.sort]
}

fn json_object(attributes: kv::Attributes) -> Map<String, Json> {
    let attributes = attributes.into_iter();
    attributes
        .map(|(name, value)| (name, json(value)))
        .collect()
}

fn json(value: Value) -> Json {
    match value {
        Value::String(text) => text.into(),
        Value::Integer(number) => number.into(),
    }
}
