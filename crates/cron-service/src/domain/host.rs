//! Hosts that events go to, and the rules that an operator has made for them.
//!
//! One host can be written in many ways, for example in capitals or with a
//! period at the end. An operator who blocks a host means all of them. [`Host`]
//! therefore brings every way of writing a host into one form, and the rules
//! for hosts are compared in that form.

use std::borrow::Borrow;
use std::fmt;

use thiserror::Error;
use url::Url;

use super::Timestamp;

/// The longest name that can be looked up, and the longest part of it between two
/// periods (RFC 1035). A longer one could never be reached. It would still take up
/// memory, and time to find the rules for every name above it.
const MAX_HOST_LENGTH: usize = 253;
const MAX_LABEL_LENGTH: usize = 63;

/// What an operator has decided about a host and all names below it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostRule {
    pub host: Host,
    pub access: HostAccess,
    pub created_at: Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostAccess {
    Allowed,
    Blocked,
}

/// A host name or an address, without a port, in the one form that all ways of
/// writing it lead to.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Host(String);

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error(
    "must be a host name such as example.com, without a port or \"*\"; names below it are included"
)]
pub struct InvalidHost;

impl Host {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The host that events for `url` go to. `None` if it has no valid name,
    /// and then no rule could be made for it.
    pub fn of(url: &Url) -> Option<Self> {
        url.host_str()?.try_into().ok()
    }

    /// The host itself and then the names above it: `a.example.com`,
    /// `example.com`, `com`. An address has none.
    pub fn and_parents(&self) -> impl Iterator<Item = &str> {
        let is_address = !matches!(url::Host::parse(&self.0), Ok(url::Host::Domain(_)));
        std::iter::successors(Some(self.as_str()), move |name| {
            name.split_once('.')
                .filter(|_| !is_address)
                .map(|(_, parent)| parent)
        })
    }
}

impl TryFrom<&str> for Host {
    type Error = InvalidHost;

    fn try_from(text: &str) -> Result<Self, InvalidHost> {
        // The dot at the end of a complete name changes nothing about where it
        // leads.
        let host = url::Host::parse(text.trim_end_matches('.')).map_err(|_| InvalidHost)?;
        let host = match host {
            // An IPv6 address that stands for an IPv4 address leads to the same
            // place.
            url::Host::Ipv6(address) => match address.to_ipv4_mapped() {
                Some(address) => address.to_string(),
                None => host.to_string(),
            },
            url::Host::Domain(_) | url::Host::Ipv4(_) => host.to_string(),
        };
        let can_be_a_name = |label: &str| (1..=MAX_LABEL_LENGTH).contains(&label.len());
        if host.len() > MAX_HOST_LENGTH || !host.split('.').all(can_be_a_name) || host.contains('*')
        {
            return Err(InvalidHost);
        }
        Ok(Self(host))
    }
}

/// Lets a map with hosts as its keys be asked for a name above one.
impl Borrow<str> for Host {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_host_has_one_form() {
        let of = |url: &str| Host::of(&url.parse().unwrap()).unwrap().to_string();
        for url in [
            "https://example.com/",
            "https://EXAMPLE.com:8443/a",
            "https://example.com./",
            "https://ex%61mple.com/",
        ] {
            assert_eq!(of(url), "example.com", "{url}");
        }
        assert_eq!(of("https://0x01010101/"), "1.1.1.1");
        assert_eq!(of("https://[::ffff:1.1.1.1]/"), "1.1.1.1");
        assert_eq!(of("https://[2606:4700:0::1]/"), "[2606:4700::1]");
        assert_eq!(of("https://bücher.example/"), "xn--bcher-kva.example");
        assert_eq!(
            Host::try_from("Example.COM.").unwrap().as_str(),
            "example.com"
        );
        for text in [
            "",
            ".",
            "a b",
            "example.com:443",
            "example.com/a",
            "*.example.com",
        ] {
            assert_eq!(Host::try_from(text), Err(InvalidHost), "{text}");
        }
    }

    #[test]
    fn a_name_that_cannot_be_looked_up_is_refused() {
        let label = "a".repeat(63);
        let longest = format!("{label}.{label}.{label}.{}", "a".repeat(61));
        assert_eq!(longest.len(), 253);
        for text in [&label, &longest] {
            assert_eq!(Host::try_from(text.as_str()).unwrap().as_str(), text);
        }
        for text in [
            format!("{label}a.com"),
            format!("{longest}a"),
            "a.".repeat(1000) + "com",
            "a..com".to_owned(),
            ".com".to_owned(),
        ] {
            assert_eq!(Host::try_from(text.as_str()), Err(InvalidHost), "{text}");
        }
    }

    #[test]
    fn only_names_have_parents() {
        let parents = |text: &str| -> Vec<String> {
            let host = Host::try_from(text).unwrap();
            host.and_parents().map(str::to_owned).collect()
        };
        assert_eq!(parents("a.b.com"), ["a.b.com", "b.com", "com"]);
        assert_eq!(parents("1.1.1.1"), ["1.1.1.1"]);
        assert_eq!(parents("[2606:4700::1]"), ["[2606:4700::1]"]);
    }
}
