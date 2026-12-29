use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use thiserror::Error;
use url::{Host, Url};

const MAX_URL_LENGTH: usize = 2048;

/// Decides which addresses events may be sent to.
///
/// Callers choose the URLs, and this service calls them from inside its own
/// network. Without a check, a caller could reach internal services or a
/// cloud provider's metadata service, which hands out credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetPolicy {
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
    #[error("the target URL must have a public address")]
    Address,
}

impl TargetPolicy {
    /// Checks everything that can be known without looking up the host name.
    pub fn check_url(self, url: &Url) -> Result<(), TargetNotAllowed> {
        if url.as_str().len() > MAX_URL_LENGTH {
            return Err(TargetNotAllowed::TooLong);
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(TargetNotAllowed::Credentials);
        }
        match (self, url.scheme()) {
            (_, "https") | (Self::Any, "http") => {}
            _ => return Err(TargetNotAllowed::Scheme),
        }
        let allowed = match url.host() {
            Some(Host::Domain(_)) => true,
            Some(Host::Ipv4(address)) => self.allows(address.into()),
            Some(Host::Ipv6(address)) => self.allows(address.into()),
            None => false,
        };
        if allowed {
            Ok(())
        } else {
            Err(TargetNotAllowed::Address)
        }
    }

    pub fn allows(self, address: IpAddr) -> bool {
        match (self, address) {
            (Self::Any, _) => true,
            (Self::Public, IpAddr::V4(address)) => is_public_v4(address),
            (Self::Public, IpAddr::V6(address)) => is_public_v6(address),
        }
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
mod tests {
    use super::*;

    fn check(policy: TargetPolicy, url: &str) -> Result<(), TargetNotAllowed> {
        policy.check_url(&url.parse().unwrap())
    }

    #[test]
    fn public_https_urls_are_allowed() {
        for url in [
            "https://example.com/hook?a=1",
            "https://example.com:8443/",
            "https://1.1.1.1/",
            "https://[2606:4700:4700::1111]/",
        ] {
            assert_eq!(check(TargetPolicy::Public, url), Ok(()), "{url}");
        }
    }

    #[test]
    fn other_schemes_and_credentials_are_refused() {
        let public = |url| check(TargetPolicy::Public, url);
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
                check(TargetPolicy::Public, &url),
                Err(TargetNotAllowed::Address),
                "{host}"
            );
        }
    }

    #[test]
    fn the_development_policy_allows_local_http() {
        assert_eq!(check(TargetPolicy::Any, "http://127.0.0.1:8080/"), Ok(()));
        assert_eq!(
            check(TargetPolicy::Any, "file:///etc/passwd"),
            Err(TargetNotAllowed::Scheme)
        );
    }
}
