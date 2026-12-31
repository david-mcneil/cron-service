//! A store that keeps everything in memory, for development and tests.
//!
//! It checks every call against the same rules as the other stores, and its
//! indexes can be made to lag behind. Mistakes in the use of a store therefore
//! show up in quick tests that need no other program.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

use crate::{
    Attributes, Changes, Condition, Cursor, IndexEntry, IndexPage, IndexQuery, Key, KvError,
    KvStore, Page, PartitionQuery, StoredItem, TableSchema, Value, ValueType, Version,
};

type Now = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// A store that keeps everything in this process's memory. Its contents are
/// lost when the process stops, so it is for development and tests.
///
/// It enforces the same rules as the other stores, and its indexes can be
/// made to lag behind writes the way DynamoDB's do.
pub struct MemoryStore {
    schema: TableSchema,
    now: Now,
    index_lag: Duration,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    items: BTreeMap<Key, (Attributes, Version)>,
    last_version: u64,
    /// One entry per index in the schema, by name.
    indexes: HashMap<String, Index>,
    /// Index changes that queries cannot see yet, oldest first.
    pending: VecDeque<IndexChange>,
    /// Items with an expiry time, soonest first.
    expiries: BTreeSet<(i64, Key)>,
}

/// What an index holds about one item.
struct Entry {
    partition: Value,
    sort: Value,
    included: Attributes,
}

#[derive(Default)]
struct Index {
    /// For each partition value, its items in sort order.
    partitions: BTreeMap<Value, BTreeSet<(Value, Key)>>,
    /// Also needed to find an item's old place when it moves.
    entries: HashMap<Key, Entry>,
}

struct IndexChange {
    visible_at: SystemTime,
    index: String,
    key: Key,
    /// `None` removes the item from the index.
    entry: Option<Entry>,
}

impl MemoryStore {
    pub fn new(schema: TableSchema) -> Self {
        Self {
            schema,
            now: Arc::new(SystemTime::now),
            index_lag: Duration::ZERO,
            state: Mutex::default(),
        }
    }

    /// Replaces the system clock, so tests can control index lag and expiry.
    pub fn with_clock(mut self, now: impl Fn() -> SystemTime + Send + Sync + 'static) -> Self {
        self.now = Arc::new(now);
        self
    }

    /// Hides each write from index queries until `lag` has passed.
    pub fn with_index_lag(mut self, lag: Duration) -> Self {
        self.index_lag = lag;
        self
    }

    /// Everything that is stored, in the order of the keys. The other stores have
    /// no such call, so only a program that shows a store like this one can use it.
    pub fn items(&self) -> Vec<StoredItem> {
        let state = self.lock();
        let items = state.items.iter();
        items.map(|(key, entry)| stored_item(key, entry)).collect()
    }

    pub fn schema(&self) -> &TableSchema {
        &self.schema
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Every method validates before it modifies, so a panic elsewhere
        // cannot leave the state half changed.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues the index changes for a write that left `attributes` at `key`.
    fn update_indexes(&self, state: &mut State, key: &Key, attributes: Option<&Attributes>) {
        let visible_at = (self.now)() + self.index_lag;
        for index in &self.schema.indexes {
            let entry = attributes.and_then(|attributes| {
                let partition = attributes.get(&index.partition_attribute)?;
                let sort = attributes.get(&index.sort_attribute)?;
                let included = index.included_attributes.iter().filter_map(|name| {
                    let value = attributes.get(name)?;
                    Some((name.clone(), value.clone()))
                });
                Some(Entry {
                    partition: partition.clone(),
                    sort: sort.clone(),
                    included: included.collect(),
                })
            });
            state.pending.push_back(IndexChange {
                visible_at,
                index: index.name.clone(),
                key: key.clone(),
                entry,
            });
        }
        state.apply_visible_index_changes((self.now)());
    }

    fn parse_sort(&self, attribute: &str, text: &str) -> Result<Value, KvError> {
        if self.schema.attributes.get(attribute) == Some(&ValueType::String) {
            return Ok(text.into());
        }
        text.parse()
            .map(Value::Integer)
            .map_err(|_| KvError::Invalid("the cursor is not from this index".to_owned()))
    }

    fn expiry(&self, attributes: &Attributes) -> Option<i64> {
        let name = self.schema.expiry_attribute.as_ref()?;
        attributes.get(name)?.as_integer()
    }

    fn remove(&self, state: &mut State, key: &Key) {
        if let Some((attributes, _)) = state.items.remove(key) {
            if let Some(expiry) = self.expiry(&attributes) {
                state.expiries.remove(&(expiry, key.clone()));
            }
            self.update_indexes(state, key, None);
        }
    }

    /// Replaces the item at `key`, whose condition has been checked.
    fn write(&self, state: &mut State, key: &Key, attributes: Attributes) -> Version {
        self.remove(state, key);
        self.update_indexes(state, key, Some(&attributes));
        if let Some(expiry) = self.expiry(&attributes) {
            state.expiries.insert((expiry, key.clone()));
        }
        // Versions are never reused, even after a delete, so a version read
        // before an item was deleted cannot match its replacement.
        state.last_version += 1;
        let version = Version::new(state.last_version.to_string());
        state
            .items
            .insert(key.clone(), (attributes, version.clone()));
        self.purge_expired(state);
        version
    }

    /// Deletes a few expired items. Doing this on every write bounds the
    /// memory used without a background task: each write adds at most one
    /// item and removes up to two.
    fn purge_expired(&self, state: &mut State) {
        let now = (self.now)()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs() as i64);
        for _ in 0..2 {
            match state.expiries.first() {
                Some((expiry, key)) if *expiry <= now => {
                    let key = key.clone();
                    self.remove(state, &key);
                }
                _ => break,
            }
        }
    }
}

impl State {
    /// Fails if somebody else has changed the item since the caller read it.
    fn check(&self, key: &Key, condition: &Condition) -> Result<(), KvError> {
        let current = self.items.get(key).map(|(_, version)| version);
        let holds = match condition {
            Condition::Absent => current.is_none(),
            Condition::Unchanged(version) => current == Some(version),
        };
        if holds {
            Ok(())
        } else {
            Err(KvError::Conflict)
        }
    }

    /// Lets queries of the indexes see the writes whose lag has passed.
    fn apply_visible_index_changes(&mut self, now: SystemTime) {
        while let Some(change) = self.pending.pop_front_if(|change| change.visible_at <= now) {
            let index = self.indexes.entry(change.index).or_default();
            if let Some(old) = index.entries.remove(&change.key)
                && let Some(entries) = index.partitions.get_mut(&old.partition)
            {
                entries.remove(&(old.sort, change.key.clone()));
                if entries.is_empty() {
                    index.partitions.remove(&old.partition);
                }
            }
            if let Some(new) = change.entry {
                index
                    .partitions
                    .entry(new.partition.clone())
                    .or_default()
                    .insert((new.sort.clone(), change.key.clone()));
                index.entries.insert(change.key, new);
            }
        }
    }
}

#[async_trait]
impl KvStore for MemoryStore {
    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        self.schema.check_key(key)?;
        let state = self.lock();
        Ok(state.items.get(key).map(|entry| stored_item(key, entry)))
    }

    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        query.check()?;
        let state = self.lock();
        let after = query.cursor.as_ref().map_or("", Cursor::as_str);
        let items: Vec<_> = state
            .items
            .range(Key::new(&query.partition, after)..)
            .take_while(|(key, _)| key.partition == query.partition)
            .filter(|(key, _)| key.sort.as_str() > after)
            .take(query.limit)
            .map(|(key, entry)| stored_item(key, entry))
            .collect();
        // Like DynamoDB, this does not look whether anything follows a full
        // page, so that callers meet the empty page after it in tests too.
        let cursor = items
            .last()
            .filter(|_| items.len() == query.limit)
            .map(|last| Cursor::new(&last.key.sort));
        Ok(Page { items, cursor })
    }

    async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError> {
        let index = self.schema.check_index_query(query)?;
        let after = match &query.cursor {
            Some(cursor) => {
                let (sort, key) = cursor.index_position()?;
                Bound::Excluded((self.parse_sort(&index.sort_attribute, sort)?, key))
            }
            None => Bound::Unbounded,
        };
        let mut state = self.lock();
        state.apply_visible_index_changes((self.now)());
        let Some(contents) = state.indexes.get(&query.index) else {
            return Ok(IndexPage {
                entries: Vec::new(),
                cursor: None,
            });
        };
        let entries: Vec<_> = contents
            .partitions
            .get(&query.partition)
            .into_iter()
            .flat_map(|places| places.range((after.clone(), Bound::Unbounded)))
            .take_while(|(sort, _)| *sort <= query.up_to)
            .take(query.limit)
            .map(|(sort, key)| IndexEntry {
                key: key.clone(),
                sort: sort.clone(),
                included: contents
                    .entries
                    .get(key)
                    .map(|entry| entry.included.clone())
                    .unwrap_or_default(),
            })
            .collect();
        let cursor =
            entries
                .last()
                .filter(|_| entries.len() == query.limit)
                .map(|last| match &last.sort {
                    Value::String(text) => Cursor::in_index(text, &last.key),
                    Value::Integer(number) => Cursor::in_index(&number.to_string(), &last.key),
                });
        Ok(IndexPage { entries, cursor })
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        self.schema.check_put(key, &attributes)?;
        let mut state = self.lock();
        state.check(key, &condition)?;
        Ok(self.write(&mut state, key, attributes))
    }

    async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError> {
        self.schema.check_update(key, &changes)?;
        let mut state = self.lock();
        state.check(key, &Condition::Unchanged(version.clone()))?;
        let mut attributes = state
            .items
            .get(key)
            .map(|(attributes, _)| attributes.clone())
            .unwrap_or_default();
        for (name, value) in changes {
            match value {
                Some(value) => attributes.insert(name, value),
                None => attributes.remove(&name),
            };
        }
        // For the size.
        self.schema.check_put(key, &attributes)?;
        Ok(self.write(&mut state, key, attributes))
    }

    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        self.schema.check_key(key)?;
        let mut state = self.lock();
        state.check(key, &Condition::Unchanged(version.clone()))?;
        self.remove(&mut state, key);
        Ok(())
    }
}

fn stored_item(key: &Key, (attributes, version): &(Attributes, Version)) -> StoredItem {
    StoredItem {
        key: key.clone(),
        attributes: attributes.clone(),
        version: version.clone(),
    }
}
