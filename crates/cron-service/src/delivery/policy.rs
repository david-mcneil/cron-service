//! Decides which URLs and addresses events can be sent to.
//!
//! This protects the network that the service runs in. Tenants choose the URLs,
//! and the service calls them from inside that network. Without a check, a
//! tenant could reach internal systems, or a cloud provider's metadata service,
//! which hands out credentials.
//!
//! A URL is checked when a schedule is accepted and again before every attempt.
//! The addresses that its host name leads to are checked each time a connection
//! is made, because they can change at any time.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use ipnet::IpNet;
use thiserror::Error;
use url::Url;

use crate::domain::{Host, HostAccess, MAX_URL_LENGTH};
use crate::host_rules::KnownHosts;

/// The rules that this server applies.
pub struct TargetPolicy {
    pub addresses: AllowedAddresses,
    /// Public addresses that are refused as well.
    pub blocked_addresses: Vec<IpNet>,
    /// The operator's rules. They cannot allow what the addresses rule out.
    pub hosts: Arc<KnownHosts>,
    /// Whether a host needs a rule that allows it.
    pub only_allowed_hosts: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllowedAddresses {
    /// HTTPS to public addresses.
    Public,
    /// Any address, and plain HTTP. For development only.
    Any,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TargetNotAllowed {
    #[error("the target URL is longer than {MAX_URL_LENGTH} characters")]
    TooLong,
    #[error("the target URL must start with https://")]
    Scheme,
    #[error("the target URL must not contain a user name or password")]
    Credentials,
    #[error("the host of the target URL is not a valid name")]
    InvalidHost,
    #[error("the target URL must have a public address")]
    Address,
    #[error("the operator of this service does not allow the host of the target URL")]
    Host,
}

impl TargetPolicy {
    /// Checks everything that can be known without looking up the host name.
    pub fn check_url(&self, url: &Url) -> Result<(), TargetNotAllowed> {
        if url.as_str().len() > MAX_URL_LENGTH {
            return Err(TargetNotAllowed::TooLong);
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(TargetNotAllowed::Credentials);
        }
        match (self.addresses, url.scheme()) {
            (_, "https") | (AllowedAddresses::Any, "http") => {}
            _ => return Err(TargetNotAllowed::Scheme),
        }
        // Such as `*.example.com`, for which there can be no rule.
        if Host::of(url).is_none() {
            return Err(TargetNotAllowed::InvalidHost);
        }
        let has_allowed_address = match url.host() {
            Some(url::Host::Domain(_)) => true,
            Some(url::Host::Ipv4(address)) => self.allows(address.into()),
            Some(url::Host::Ipv6(address)) => self.allows(address.into()),
            None => false,
        };
        if !has_allowed_address {
            return Err(TargetNotAllowed::Address);
        }
        match self.hosts.access_to(url) {
            Some(HostAccess::Allowed) => Ok(()),
            None if !self.only_allowed_hosts => Ok(()),
            Some(HostAccess::Blocked) | None => Err(TargetNotAllowed::Host),
        }
    }

    /// Whether events can go to an address. Every new connection asks this about
    /// the addresses of its host, because a name can lead somewhere else than it
    /// did when the schedule was created.
    pub fn allows(&self, address: IpAddr) -> bool {
        let address = address.to_canonical();
        let is_in_range = match (self.addresses, address) {
            (AllowedAddresses::Any, _) => true,
            (AllowedAddresses::Public, IpAddr::V4(address)) => is_public_v4(address),
            (AllowedAddresses::Public, IpAddr::V6(address)) => is_public_v6(address),
        };
        is_in_range && !self.blocked_addresses.iter().any(|b| b.contains(&address))
    }
}

/// Leaves out the special-purpose ranges in the IANA IPv4 registry.
fn is_public_v4(address: Ipv4Addr) -> bool {
    let [a, b, c, _] = address.octets();
    !(a == 0
        || address.is_private()
        || address.is_loopback()
        || address.is_link_local()
        || address.is_documentation()
        || (a == 100 && (64..128).contains(&b)) // Shared by carriers.
        || (a == 192 && b == 0 && c == 0) // Protocol assignments.
        || (a == 192 && b == 88 && c == 99) // IPv6 relays.
        || (a == 198 && (b == 18 || b == 19)) // Benchmarks.
        || a >= 224) // Multicast, reserved and broadcast.
}

/// Public IPv6 addresses are all in 2000::/3. Within it, some ranges are
/// reserved, and others embed an IPv4 address that could be a private one.
fn is_public_v6(address: Ipv6Addr) -> bool {
    let [a, b, ..] = address.segments();
    let assigned = a & 0xe000 == 0x2000;
    let special = (a == 0x2001 && b < 0x0200) // Protocol assignments, Teredo.
        || (a == 0x2001 && b == 0x0db8) // Documentation.
        || a == 0x2002 // 6to4.
        || (a == 0x3fff && b < 0x1000); // Documentation.
    assigned && !special
}

#[cfg(test)]
impl TargetPolicy {
    /// Without any rules of an operator.
    pub fn with(addresses: AllowedAddresses) -> Arc<Self> {
        Arc::new(Self {
            addresses,
            blocked_addresses: Vec::new(),
            hosts: Arc::default(),
            only_allowed_hosts: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use AllowedAddresses::{Any, Public};

    fn check(addresses: AllowedAddresses, url: &str) -> Result<(), TargetNotAllowed> {
        TargetPolicy::with(addresses).check_url(&url.parse().unwrap())
    }

    #[test]
    fn public_https_urls_are_allowed() {
        for url in [
            "https://example.com/hook?a=1",
            "https://example.com:8443/",
            "https://1.1.1.1/",
            "https://[2606:4700:4700::1111]/",
        ] {
            assert_eq!(check(Public, url), Ok(()), "{url}");
        }
    }

    #[test]
    fn other_schemes_and_credentials_are_refused() {
        let public = |url| check(Public, url);
        assert_eq!(public("http://example.com/"), Err(TargetNotAllowed::Scheme));
        assert_eq!(public("ftp://example.com/"), Err(TargetNotAllowed::Scheme));
        assert_eq!(
            public("https://user:pass@example.com/"),
            Err(TargetNotAllowed::Credentials)
        );
        let long = format!("https://example.com/{}", "a".repeat(MAX_URL_LENGTH));
        assert_eq!(public(&long), Err(TargetNotAllowed::TooLong));
    }

    #[test]
    fn hosts_that_no_rule_can_name_are_refused() {
        for addresses in [Public, Any] {
            let result = check(addresses, "https://*.example.com/");
            assert_eq!(result, Err(TargetNotAllowed::InvalidHost));
        }
    }

    #[test]
    fn addresses_that_are_not_public_are_refused() {
        for host in [
            "127.0.0.1",
            "127.1",
            "0x7f000001",
            "2130706433",
            "0.0.0.0",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.100.100.200",
            "192.0.0.1",
            "198.18.0.1",
            "224.0.0.1",
            "255.255.255.255",
            "[::]",
            "[::1]",
            "[::ffff:169.254.169.254]",
            "[64:ff9b::a9fe:a9fe]",
            "[fd00:ec2::254]",
            "[fe80::1]",
            "[ff02::1]",
            "[2002:7f00:1::]",
            "[2001:db8::1]",
        ] {
            let url = format!("https://{host}/");
            assert_eq!(
                check(Public, &url),
                Err(TargetNotAllowed::Address),
                "{host}"
            );
        }
    }

    #[test]
    fn the_development_policy_allows_local_http() {
        assert_eq!(check(Any, "http://127.0.0.1:8080/"), Ok(()));
        assert_eq!(
            check(Any, "file:///etc/passwd"),
            Err(TargetNotAllowed::Scheme)
        );
    }

    #[test]
    fn blocked_ranges_are_refused() {
        let policy = TargetPolicy {
            blocked_addresses: vec![
                "1.1.1.0/24".parse().unwrap(),
                "2606:4700::/32".parse().unwrap(),
            ],
            ..Arc::into_inner(TargetPolicy::with(Any)).unwrap()
        };
        let allows = |address: &str| policy.allows(address.parse().unwrap());
        assert!(!allows("1.1.1.1"));
        assert!(!allows("::ffff:1.1.1.1"));
        assert!(!allows("2606:4700::1"));
        assert!(allows("1.1.2.1"));
        assert!(allows("2606:4701::1"));
        let url = "https://1.1.1.1/".parse().unwrap();
        assert_eq!(policy.check_url(&url), Err(TargetNotAllowed::Address));
    }

    #[test]
    fn hosts_can_need_a_rule() {
        let policy = TargetPolicy {
            only_allowed_hosts: true,
            ..Arc::into_inner(TargetPolicy::with(Public)).unwrap()
        };
        let url = "https://example.com/".parse().unwrap();
        assert_eq!(policy.check_url(&url), Err(TargetNotAllowed::Host));
    }
}
