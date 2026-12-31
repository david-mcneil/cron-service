//! Gets the API key out of a request to the API.
//!
//! Only the hash of the key is passed on. The rest of the service never has the
//! key itself, so it cannot end up in the store or in a log.

use axum::http::HeaderMap;
use axum::http::header::AUTHORIZATION;

use crate::domain::KeyHash;

/// The hash of the key that a request carries. A request with two of them has none,
/// because something in front of this server may have checked the other one.
///
/// Keys are looked up by their hash. How long a lookup takes can reveal
/// something about the hash of a guess, but nothing about the keys.
pub fn key_of(headers: &HeaderMap) -> Option<KeyHash> {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return None;
    };
    let value = value.to_str().ok()?;
    let (scheme, key) = value.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then(|| KeyHash::of(key.trim()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_key_of_a_request() {
        let key_in = |value: &str| {
            key_of(&HeaderMap::from_iter([(
                AUTHORIZATION,
                value.parse().unwrap(),
            )]))
        };
        let expected = Some(KeyHash::of("secret"));
        assert_eq!(key_in("Bearer secret"), expected);
        assert_eq!(key_in("bearer  secret "), expected);
        assert_eq!(key_in("Basic secret"), None);
        assert_eq!(key_in("secret"), None);
        assert_eq!(key_of(&HeaderMap::new()), None);
        let mut two = HeaderMap::new();
        for value in ["Bearer secret", "Bearer other"] {
            two.append(AUTHORIZATION, value.parse().unwrap());
        }
        assert_eq!(key_of(&two), None);
    }
}
