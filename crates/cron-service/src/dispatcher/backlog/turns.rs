//! Decides which tenant is next when several have events in the backlog.
//!
//! They take turns, so a tenant with many events does not keep the others
//! waiting. There is one complication. While a host that many tenants use is
//! down, thousands of tenants can be waiting for it, and going through all of
//! them each time an event starts would take too long. They are set aside until
//! that host has a free slot.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use crate::domain::Name;

/// Whose turn it is among the tenants that have something due.
#[derive(Default)]
pub struct Turns {
    /// The tenants to look at for the next schedule to start. Those that are
    /// missing here can start nothing before a host has a free slot, and are in
    /// `blocked`. There can be many thousands while a popular host is down, and
    /// going past them for every start would take too long.
    candidates: BTreeSet<Name>,
    /// By host, the tenants that wait for a slot of it.
    blocked: BTreeMap<String, Blocked>,
    /// The turn goes to the next name after this one. Unlike a position in a
    /// list, that stays right whatever polls add in the meantime.
    last_served: Option<Name>,
}

/// The tenants that wait for one host.
struct Blocked {
    tenants: BTreeSet<Name>,
    /// The next one to get a chance is the one after this.
    last: Option<Name>,
}

impl Turns {
    /// Makes a tenant a candidate.
    pub fn add(&mut self, tenant: Name) {
        self.candidates.insert(tenant);
    }

    /// Removes a tenant that has nothing waiting.
    pub fn remove(&mut self, tenant: &Name) {
        self.candidates.remove(tenant);
    }

    /// Ends the turn of a tenant, whose schedule has just started. The next
    /// turn goes to the tenant after it.
    pub fn served(&mut self, tenant: &Name) {
        self.last_served = Some(tenant.clone());
    }

    /// All candidates, beginning with the one whose turn it is.
    pub fn in_order(&self) -> impl Iterator<Item = &Name> {
        next_after(&self.candidates, self.last_served.as_ref())
    }

    /// Leaves a tenant out until one of `hosts` has a free slot. It can start
    /// nothing before that.
    pub fn block<'a>(&mut self, tenant: &Name, hosts: impl Iterator<Item = &'a String>) {
        self.candidates.remove(tenant);
        for host in hosts {
            let blocked = self.blocked.entry(host.clone());
            // Whoever has just been served comes last here too.
            let blocked = blocked.or_insert_with(|| Blocked {
                tenants: BTreeSet::new(),
                last: self.last_served.clone(),
            });
            blocked.tenants.insert(tenant.clone());
        }
    }

    /// Makes one tenant for each host that has a free slot a candidate. Returns
    /// whether there was any. It may be unable to use the slot, for example
    /// because it is at its own limit, so the caller has to come back for the
    /// next one.
    pub fn unblock(&mut self, has_free: impl Fn(&String) -> bool) -> bool {
        let mut any = false;
        self.blocked.retain(|host, blocked| {
            if has_free(host)
                && let Some(tenant) = blocked.take_next()
            {
                self.candidates.insert(tenant);
                any = true;
            }
            !blocked.tenants.is_empty()
        });
        any
    }

    #[cfg(test)]
    pub fn has_blocked(&self) -> bool {
        !self.blocked.is_empty()
    }
}

impl Blocked {
    fn take_next(&mut self) -> Option<Name> {
        let next = next_after(&self.tenants, self.last.as_ref())
            .next()?
            .clone();
        self.tenants.remove(&next);
        self.last = Some(next.clone());
        Some(next)
    }
}

/// All `names` once, beginning after `last`.
fn next_after<'a>(
    names: &'a BTreeSet<Name>,
    last: Option<&Name>,
) -> impl Iterator<Item = &'a Name> {
    let after = last.map_or(Bound::Unbounded, Bound::Excluded);
    let later = names.range::<Name, _>((after, Bound::Unbounded));
    later.chain(names).take(names.len())
}
