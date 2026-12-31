//! The operator's rules for hosts, which say where events may and may not go.
//!
//! Every server has all rules in memory, because each attempt needs them. The
//! original is in the store, which every server reads again about once a
//! minute.

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::clock::Clock;
use crate::domain::{Host, HostAccess, HostRule};
use crate::random::Random;
use crate::storage::{HostRuleStorage, StorageError};

/// A rule that was changed through another server takes effect here within about
/// this time.
const REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// The rules as this server knows them.
#[derive(Default)]
pub struct KnownHosts(RwLock<HashMap<Host, HostAccess>>);

pub struct HostRules {
    storage: HostRuleStorage,
    known: Arc<KnownHosts>,
    /// Is held from a read or write of the table until `known` shows it. Without
    /// this, a read that began before a rule was stored could undo it.
    changing: Mutex<()>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

impl KnownHosts {
    /// What the most specific rule says about the host of a URL, if there is one.
    pub fn access_to(&self, url: &Url) -> Option<HostAccess> {
        let host = Host::of(url)?;
        let rules = self.0.read().unwrap_or_else(PoisonError::into_inner);
        host.and_parents().find_map(|name| rules.get(name).copied())
    }

    fn change(&self, change: impl FnOnce(&mut HashMap<Host, HostAccess>)) {
        change(&mut self.0.write().unwrap_or_else(PoisonError::into_inner));
    }
}

impl HostRules {
    /// Fails if the rules cannot be read. A server without them would send
    /// events to blocked hosts.
    pub async fn load(
        storage: HostRuleStorage,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
    ) -> Result<Self, StorageError> {
        let rules = Self {
            storage,
            known: Arc::default(),
            changing: Mutex::default(),
            clock,
            random,
        };
        rules.list().await?;
        Ok(rules)
    }

    /// Keeps the rules up to date until `stop` is cancelled. If the table cannot
    /// be read, they stay as they are.
    pub async fn run(self: Arc<Self>, stop: CancellationToken) {
        let refreshes = async {
            loop {
                tokio::time::sleep(self.random.around(REFRESH_INTERVAL)).await;
                if let Err(error) = self.list().await {
                    tracing::warn!(%error, "could not read the rules for hosts");
                }
            }
        };
        stop.run_until_cancelled(refreshes).await;
    }

    /// The rules in memory, against which each URL is checked. They follow
    /// every change that this server makes or reads.
    pub fn known(&self) -> Arc<KnownHosts> {
        self.known.clone()
    }

    /// Reads all rules from the table, which also brings this server up to date.
    pub async fn list(&self) -> Result<Vec<HostRule>, StorageError> {
        let _changing = self.changing.lock().await;
        let rules = self.storage.list().await?;
        let read = rules.iter().map(|rule| (rule.host.clone(), rule.access));
        let read = read.collect();
        self.known.change(|known| *known = read);
        Ok(rules)
    }

    /// Adds the rule for a host or replaces it. This server follows it at once.
    pub async fn set(&self, host: Host, access: HostAccess) -> Result<HostRule, StorageError> {
        let _changing = self.changing.lock().await;
        let rule = HostRule {
            host,
            access,
            created_at: self.clock.now(),
        };
        self.storage.put(&rule).await?;
        self.known.change(|known| {
            known.insert(rule.host.clone(), access);
        });
        Ok(rule)
    }

    /// Removes the rule for a host. That there is none is no error.
    pub async fn remove(&self, host: &Host) -> Result<(), StorageError> {
        let _changing = self.changing.lock().await;
        self.storage.remove(host).await?;
        self.known.change(|known| {
            known.remove(host);
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use kv::{KvStore, MemoryStore};

    use super::*;
    use crate::clock::TokioClock;
    use crate::storage::table_schema;
    use crate::test_support::seconds;

    async fn load(store: &Arc<MemoryStore>) -> Arc<HostRules> {
        let store: Arc<dyn KvStore> = store.clone();
        let clock = Arc::new(TokioClock::starting_at(seconds(0)));
        let random = Arc::new(Random::from_seed(1));
        let rules = HostRules::load(HostRuleStorage::new(store), clock, random).await;
        Arc::new(rules.unwrap())
    }

    fn host(text: &str) -> Host {
        text.try_into().unwrap()
    }

    fn access(rules: &HostRules, url: &str) -> Option<HostAccess> {
        rules.known().access_to(&url.parse().unwrap())
    }

    #[tokio::test]
    async fn the_most_specific_rule_counts() {
        use HostAccess::{Allowed, Blocked};
        let rules = load(&Arc::new(MemoryStore::new(table_schema("test")))).await;
        for (name, access) in [
            ("example.com", Blocked),
            ("ok.example.com", Allowed),
            ("8.8.8.8", Blocked),
        ] {
            rules.set(host(name), access).await.unwrap();
        }
        for (url, expected) in [
            ("https://example.com/", Some(Blocked)),
            ("https://EXAMPLE.com.:8443/", Some(Blocked)),
            ("https://a.b.example.com/", Some(Blocked)),
            ("https://ok.example.com/", Some(Allowed)),
            ("https://a.ok.example.com/", Some(Allowed)),
            ("https://notexample.com/", None),
            ("https://com/", None),
            ("https://1.1.1.1/", None),
            ("https://8.8.8.8/", Some(Blocked)),
            ("https://[::ffff:8.8.8.8]/", Some(Blocked)),
        ] {
            assert_eq!(access(&rules, url), expected, "{url}");
        }
    }

    /// One server changes rules. It knows at once, a server that starts later
    /// knows from the start, and one that was running learns it in time.
    #[tokio::test(start_paused = true)]
    async fn changed_rules_reach_every_server() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let (first, second) = (load(&store).await, load(&store).await);
        let stop = CancellationToken::new();
        let running = tokio::spawn(second.clone().run(stop.clone()));
        let url = "https://example.com/";
        let one_round = REFRESH_INTERVAL.mul_f64(1.1);

        for expected in [HostAccess::Blocked, HostAccess::Allowed] {
            let rule = first.set(host("example.com"), expected).await.unwrap();
            assert_eq!(first.list().await.unwrap(), [rule]);
            assert_eq!(access(&first, url), Some(expected));
            assert_eq!(access(&*load(&store).await, url), Some(expected));
            assert_ne!(access(&second, url), Some(expected));
            tokio::time::sleep(one_round).await;
            assert_eq!(access(&second, url), Some(expected));
        }

        first.remove(&host("example.com")).await.unwrap();
        first.remove(&host("example.com")).await.unwrap();
        assert_eq!(access(&first, url), None);
        tokio::time::sleep(one_round).await;
        assert_eq!(access(&second, url), None);
        stop.cancel();
        running.await.unwrap();
    }
}
