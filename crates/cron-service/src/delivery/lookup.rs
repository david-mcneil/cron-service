//! Looks up the addresses of host names, and remembers them for a short time.
//!
//! Many schedules are for the same minute, such as that of a full hour, and many
//! have the same hosts as their targets. If each attempt asked the name server, it could
//! refuse to answer that many questions. AWS, for example, allows a network
//! interface 1,024 packets per second.

use std::collections::HashMap;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::HeldSlots;

/// How long the addresses of a host are used again. The system does not say how
/// long they are valid, so this is less than the usual minute.
const MAX_AGE: Duration = Duration::from_secs(30);

/// How long others join a lookup in progress. One that takes longer may have
/// lost its question or its answer on the way, and a new one can be faster.
const MAX_JOIN_AGE: Duration = Duration::from_secs(1);

/// How long an answer is used if it is a bad one: the lookup failed, or the
/// addresses could not be reached. Otherwise every attempt to a host that is down
/// would ask the name server, which may then have no time for other hosts.
///
/// This is not longer than the shortest wait before a retry. A retry therefore
/// never gets the answer with which its last attempt has failed.
const MAX_BAD_AGE: Duration = Duration::from_millis(500);

/// Beyond this many hosts, those that are too old are removed.
const MAX_HOSTS: usize = 100_000;

/// How long to wait before looking for old ones again. That takes some
/// milliseconds, in which all other lookups wait.
const MIN_CLEANUP_PAUSE: Duration = Duration::from_secs(1);

/// The lookups in progress, and the answers of recent ones.
pub struct Lookups {
    look_up: LookUp,
    max_hosts: usize,
    hosts: Mutex<Hosts>,
}

#[derive(Default)]
struct Hosts {
    by_name: HashMap<String, Lookup>,
    /// When the old ones were removed for the last time.
    cleaned_at: Option<Instant>,
}

pub type LookUp = fn(&str) -> io::Result<Vec<SocketAddr>>;

/// Asks the system. This blocks the thread.
pub fn look_up(name: &str) -> io::Result<Vec<SocketAddr>> {
    Ok((name, 0).to_socket_addrs()?.collect())
}

/// One that is in progress, or its result.
#[derive(Clone)]
struct Lookup {
    started: Instant,
    /// `None` until the lookup has ended.
    result: watch::Receiver<Option<Result<Arc<[SocketAddr]>, Failed>>>,
    /// Whether a connection to its addresses has failed.
    is_unreachable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the host name could not be looked up")]
pub struct Failed;

impl Lookups {
    pub fn new(look_up: LookUp) -> Self {
        Self {
            look_up,
            max_hosts: MAX_HOSTS,
            hosts: Mutex::default(),
        }
    }

    /// The addresses of `name`.
    ///
    /// The system's lookup occupies a thread until it returns, which can take
    /// much longer than anybody waits for it, and nothing can stop it. It keeps
    /// the `slots` of the delivery that started it until then. Otherwise names
    /// that never resolve could use up the threads that all tenants share.
    pub async fn addresses(
        &self,
        name: &str,
        slots: HeldSlots,
    ) -> Result<Arc<[SocketAddr]>, Failed> {
        let mut lookup = self.join_or_start(name, slots);
        // An error means that the lookup panicked.
        let result = lookup.result.wait_for(Option::is_some).await;
        result
            .ok()
            .and_then(|result| result.clone())
            .unwrap_or(Err(Failed))
    }

    /// Lets the attempts that go to one host at the same time share one lookup.
    fn join_or_start(&self, name: &str, slots: HeldSlots) -> Lookup {
        let now = Instant::now();
        let mut hosts = self.lock();
        let known = hosts.by_name.get(name);
        if let Some(lookup) = known.filter(|lookup| lookup.is_usable(now)) {
            return lookup.clone();
        }
        let (sender, result) = watch::channel(None);
        let lookup = Lookup {
            started: now,
            result,
            is_unreachable: false,
        };
        if hosts.by_name.len() >= self.max_hosts {
            hosts.remove_old(now);
        }
        // Without room, the next attempt to this host asks again.
        if hosts.by_name.len() < self.max_hosts {
            hosts.by_name.insert(name.to_owned(), lookup.clone());
        }
        drop(hosts);

        let (look_up, name) = (self.look_up, name.to_owned());
        tokio::task::spawn_blocking(move || {
            let result = look_up(&name).map(Arc::from).map_err(|error| {
                tracing::debug!(%error, name, "could not look up a host");
                Failed
            });
            sender.send_replace(Some(result));
            drop(slots);
        });
        lookup
    }

    /// Has the host looked up again soon, because its addresses may have
    /// changed.
    pub fn report_unreachable(&self, name: &str) {
        if let Some(lookup) = self.lock().by_name.get_mut(name) {
            lookup.is_unreachable = true;
        }
    }

    fn lock(&self) -> MutexGuard<'_, Hosts> {
        self.hosts.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Hosts {
    /// Does nothing if the last time was a moment ago.
    fn remove_old(&mut self, now: Instant) {
        let pause = self.cleaned_at.map(|at| now.duration_since(at));
        if pause.is_none_or(|pause| pause >= MIN_CLEANUP_PAUSE) {
            self.by_name.retain(|_, lookup| lookup.is_usable(now));
            self.cleaned_at = Some(now);
        }
    }
}

impl Lookup {
    fn is_usable(&self, now: Instant) -> bool {
        let max_age = match &*self.result.borrow() {
            // Also if it has panicked, which is a bug.
            None => MAX_JOIN_AGE,
            Some(Ok(_)) if !self.is_unreachable => MAX_AGE,
            Some(_) => MAX_BAD_AGE,
        };
        now.duration_since(self.started) < max_age
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    use super::*;
    use crate::domain::retry_delay;

    fn no_slots() -> HeldSlots {
        Arc::new(())
    }

    fn address(last: u8) -> SocketAddr {
        SocketAddr::from(([192, 0, 2, last], 0))
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_is_used_again_for_a_short_time() {
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        let lookups = Lookups::new(|_| {
            let call = CALLS.fetch_add(1, SeqCst);
            Ok(vec![address(call as u8)])
        });
        let first = async |name| lookups.addresses(name, no_slots()).await.unwrap()[0];
        assert_eq!(first("a.example").await, address(0));
        assert_eq!(first("a.example").await, address(0));
        assert_eq!(first("b.example").await, address(1));

        tokio::time::advance(MAX_AGE).await;
        assert_eq!(first("a.example").await, address(2));
    }

    #[tokio::test(start_paused = true)]
    async fn addresses_that_do_not_work_are_soon_looked_up_again() {
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        let lookups = Lookups::new(|_| Ok(vec![address(CALLS.fetch_add(1, SeqCst) as u8)]));
        let first = async || lookups.addresses("a.example", no_slots()).await.unwrap()[0];
        assert_eq!(first().await, address(0));
        lookups.report_unreachable("a.example");
        // However many attempts fail in this time.
        tokio::time::advance(MAX_BAD_AGE - Duration::from_millis(1)).await;
        assert_eq!(first().await, address(0));
        lookups.report_unreachable("a.example");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(first().await, address(1));
        // These have not failed.
        tokio::time::advance(MAX_AGE - Duration::from_millis(1)).await;
        assert_eq!(first().await, address(1));
    }

    #[test]
    fn a_retry_does_not_get_the_same_bad_answer() {
        assert!(MAX_BAD_AGE <= retry_delay(1, 0.0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_is_used_again_for_a_very_short_time() {
        static FAILS: AtomicBool = AtomicBool::new(true);
        let lookups = Lookups::new(|_| match FAILS.load(SeqCst) {
            true => Err(io::ErrorKind::NotFound.into()),
            false => Ok(vec![address(1)]),
        });
        let result = lookups.addresses("a.example", no_slots()).await;
        assert_eq!(result, Err(Failed));
        FAILS.store(false, SeqCst);
        let result = lookups.addresses("a.example", no_slots()).await;
        assert_eq!(result, Err(Failed));
        tokio::time::advance(MAX_BAD_AGE).await;
        assert!(lookups.addresses("a.example", no_slots()).await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_that_panics_is_a_failure() {
        let lookups = Lookups::new(|_| panic!("as this test wants"));
        for _ in 0..2 {
            let result = lookups.addresses("a.example", no_slots()).await;
            assert_eq!(result, Err(Failed));
        }
    }

    /// Uses real time, because the lookups block their threads.
    #[tokio::test]
    async fn events_at_the_same_moment_share_a_lookup_unless_it_is_slow() {
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        static MAY_END: AtomicBool = AtomicBool::new(false);
        // Only the first one hangs.
        let lookups = Lookups::new(|_| {
            if CALLS.fetch_add(1, SeqCst) == 0 {
                while !MAY_END.load(SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            Ok(vec![address(1)])
        });
        let lookups = Arc::new(lookups);
        let ask = || {
            let lookups = lookups.clone();
            tokio::spawn(async move { lookups.addresses("a.example", no_slots()).await })
        };
        let early: Vec<_> = (0..100).map(|_| ask()).collect();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let calls_of_early = CALLS.load(SeqCst);
        tokio::time::sleep(MAX_JOIN_AGE).await;
        let late = tokio::time::timeout(Duration::from_secs(5), ask()).await;
        // Before any check, because a test that fails waits for the thread.
        MAY_END.store(true, SeqCst);
        assert_eq!(calls_of_early, 1);
        assert!(late.unwrap().unwrap().is_ok());
        for asked in early {
            assert!(asked.await.unwrap().is_ok());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_number_of_hosts_is_limited() {
        let mut lookups = Lookups::new(|_| Ok(vec![address(1)]));
        lookups.max_hosts = 2;
        for name in ["a", "b", "c"] {
            assert!(lookups.addresses(name, no_slots()).await.is_ok());
        }
        assert_eq!(lookups.lock().by_name.len(), 2);
        tokio::time::advance(MAX_AGE).await;
        assert!(lookups.addresses("d", no_slots()).await.is_ok());
        assert_eq!(lookups.lock().by_name.len(), 1);
    }

    /// Otherwise each new host would cost as much time as all known ones, just
    /// when there are most of them.
    #[tokio::test(start_paused = true)]
    async fn old_hosts_are_looked_for_once_a_second_at_most() {
        let mut lookups = Lookups::new(|_| Ok(vec![address(1)]));
        lookups.max_hosts = 2;
        let known_after = async |name| {
            assert!(lookups.addresses(name, no_slots()).await.is_ok());
            lookups.lock().by_name.len()
        };
        assert_eq!([known_after("a").await, known_after("b").await], [1, 2]);
        tokio::time::advance(MAX_AGE - Duration::from_millis(1)).await;
        // Nothing is old yet, and this has been found out now.
        assert_eq!(known_after("c").await, 2);
        tokio::time::advance(MIN_CLEANUP_PAUSE - Duration::from_millis(1)).await;
        assert_eq!(known_after("d").await, 2);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(known_after("e").await, 1);
    }
}
