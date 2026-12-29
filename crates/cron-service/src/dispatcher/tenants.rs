use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::domain::Name;

/// Limits how many deliveries each tenant has in flight.
#[derive(Clone)]
pub struct TenantSlots {
    limit: usize,
    /// Tenants with no delivery in flight have no entry, so the map cannot
    /// outgrow the number of deliveries.
    in_use: Arc<Mutex<HashMap<Name, usize>>>,
}

/// One tenant's slot, which is free again when this is dropped.
pub struct TenantSlot {
    tenant: Name,
    slots: TenantSlots,
}

impl TenantSlots {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            in_use: Arc::default(),
        }
    }

    pub fn try_take(&self, tenant: &Name) -> Option<TenantSlot> {
        let mut in_use = self.lock();
        let count = in_use.get(tenant).copied().unwrap_or(0);
        if count >= self.limit {
            return None;
        }
        in_use.insert(tenant.clone(), count + 1);
        Some(TenantSlot {
            tenant: tenant.clone(),
            slots: self.clone(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<Name, usize>> {
        self.in_use.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for TenantSlot {
    fn drop(&mut self) {
        let mut in_use = self.slots.lock();
        if let Some(count) = in_use.get_mut(&self.tenant) {
            *count -= 1;
            if *count == 0 {
                in_use.remove(&self.tenant);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::name;

    #[test]
    fn each_tenant_has_its_own_limit() {
        let slots = TenantSlots::new(2);
        let first = slots.try_take(&name("a"));
        let second = slots.try_take(&name("a"));
        assert!(first.is_some() && second.is_some());
        assert!(slots.try_take(&name("a")).is_none());
        assert!(slots.try_take(&name("b")).is_some());

        drop(first);
        assert!(slots.try_take(&name("a")).is_some());
    }

    #[test]
    fn idle_tenants_take_no_memory() {
        let slots = TenantSlots::new(2);
        drop(slots.try_take(&name("a")));
        assert!(slots.lock().is_empty());
    }
}
