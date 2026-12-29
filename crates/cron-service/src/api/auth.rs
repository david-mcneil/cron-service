use std::collections::HashMap;

use axum::http::HeaderMap;
use axum::http::header::AUTHORIZATION;
use sha2::{Digest, Sha256};

use crate::domain::Name;

/// Gives its holder access to one tenant's schedules.
#[derive(Debug, Clone)]
pub struct ApiKey {
    pub tenant: Name,
    pub hash: [u8; 32],
}

/// Finds the tenant that a request belongs to.
///
/// Keys are looked up by their hash. How long a lookup takes can reveal
/// something about the hash of a guess, but nothing about the keys.
pub struct ApiKeys(HashMap<[u8; 32], Name>);

impl ApiKeys {
    pub fn new(keys: Vec<ApiKey>) -> Self {
        Self(keys.into_iter().map(|key| (key.hash, key.tenant)).collect())
    }

    pub fn tenant_of(&self, headers: &HeaderMap) -> Option<&Name> {
        let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
        let (scheme, key) = value.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        self.0.get(&hash_key(key.trim()))
    }
}

pub fn hash_key(key: &str) -> [u8; 32] {
    Sha256::digest(key).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::name;

    #[test]
    fn finds_the_tenant_of_a_key() {
        let keys = ApiKeys::new(vec![ApiKey {
            tenant: name("acme"),
            hash: hash_key("secret"),
        }]);
        let tenant_of = |value: &str| {
            let headers = HeaderMap::from_iter([(AUTHORIZATION, value.parse().unwrap())]);
            keys.tenant_of(&headers).cloned()
        };
        assert_eq!(tenant_of("Bearer secret"), Some(name("acme")));
        assert_eq!(tenant_of("bearer secret"), Some(name("acme")));
        assert_eq!(tenant_of("Bearer other"), None);
        assert_eq!(tenant_of("Basic secret"), None);
        assert_eq!(tenant_of("secret"), None);
        assert_eq!(keys.tenant_of(&HeaderMap::new()), None);
    }
}
