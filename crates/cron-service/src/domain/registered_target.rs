//! A URL that a tenant has registered as a target, and which other URLs it
//! covers.
//!
//! A tenant can send events only to URLs where it has shown that it can read
//! what arrives. A tenant with many URLs on one host should not have to do that
//! for each, so a confirmed URL also covers the paths below it. How a tenant
//! confirms one is in the module `targets`, outside `domain`.

use url::Url;

use super::{Host, Timestamp};

/// A URL that a tenant wants to send events to. The tenant has to show that it
/// can read what arrives there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredTarget {
    pub url: Url,
    pub created_at: Timestamp,
    pub state: Registration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Registration {
    /// A code was sent to the URL, and the tenant has not returned it yet.
    Pending {
        code_hash: String,
        expires_at: Timestamp,
    },
    Confirmed,
}

/// What a path can contain that some servers take for a step up or for a slash.
/// A URL with one of these could lead out of the part that was confirmed.
const AMBIGUOUS: [&str; 5] = ["..", "%2e", "%2f", "%5c", "%25"];

impl RegisteredTarget {
    /// Whether the tenant has returned the code, so that events can go here.
    pub fn is_confirmed(&self) -> bool {
        self.state == Registration::Confirmed
    }

    /// Whether `url` is this one or lies below it.
    ///
    /// Whoever can read what arrives at `/hooks` is taken to be in charge of
    /// `/hooks/a` as well. A URL with a query covers only itself, because the
    /// query may say whose URL it is.
    pub fn covers(&self, url: &Url) -> bool {
        let is_same_origin = self.url.scheme() == url.scheme()
            && self.url.port_or_known_default() == url.port_or_known_default()
            && Host::of(url).is_some_and(|host| Host::of(&self.url) == Some(host));
        if !is_same_origin {
            return false;
        }
        if self.url.path() == url.path() && self.url.query() == url.query() {
            return true;
        }
        if self.url.query().is_some() {
            return false;
        }
        let base = self.url.path().trim_end_matches('/');
        let Some(rest) = url.path().strip_prefix(base) else {
            return false;
        };
        let below = rest.to_ascii_lowercase();
        (rest.is_empty() || rest.starts_with('/'))
            && !AMBIGUOUS.iter().any(|text| below.contains(text))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::seconds;

    fn covers(registered: &str, url: &str) -> bool {
        let target = RegisteredTarget {
            url: registered.parse().unwrap(),
            created_at: seconds(0),
            state: Registration::Confirmed,
        };
        target.covers(&url.parse().unwrap())
    }

    #[test]
    fn a_url_covers_what_lies_below_it() {
        for registered in ["https://a.com/hooks", "https://a.com/hooks/"] {
            for url in [
                "https://a.com/hooks",
                "https://a.com/hooks/",
                "https://A.com:443/hooks/b/c?d=%2F",
                "https://a.com/hooks?a=1",
                "https://a.com/x/../hooks/b",
            ] {
                assert!(covers(registered, url), "{registered} {url}");
            }
            for url in [
                "https://a.com/",
                "https://a.com/hooks2",
                "https://a.com/other",
                "https://a.com:8443/hooks",
                "http://a.com/hooks",
                "https://b.a.com/hooks",
                "https://b.com/hooks",
                "https://a.com/hooks/../other",
                "https://a.com/hooks/%2e%2e/other",
                "https://a.com/hooks/..%2fother",
                "https://a.com/hooks/..;/other",
                "https://a.com/hooks/%252e%252e/other",
                "https://a.com/hooks/b%5C..",
            ] {
                assert!(!covers(registered, url), "{registered} {url}");
            }
        }
        assert!(covers("https://a.com/", "https://a.com/any/path"));
        // Neither has a host that can be compared.
        assert!(!covers("https://*.a.com/", "https://*.b.com/"));
    }

    #[test]
    fn a_url_with_a_query_covers_only_itself() {
        let registered = "https://a.com/hook?user=1";
        assert!(covers(registered, "https://a.com/hook?user=1"));
        assert!(!covers(registered, "https://a.com/hook"));
        assert!(!covers(registered, "https://a.com/hook?user=2"));
        assert!(!covers(registered, "https://a.com/hook/b?user=1"));
    }
}
