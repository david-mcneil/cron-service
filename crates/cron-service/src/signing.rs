//! Signs what is sent to targets, so that they can tell it from forged events.
//!
//! The signatures follow the Standard Webhooks specification, for which many
//! languages have a library: <https://www.standardwebhooks.com>.
//!
//! Each tenant has its own secret for every origin that its events go to. An
//! origin is the scheme, host and port of a URL. Whoever runs one target can
//! therefore not forge events for another, not even of the same tenant. The
//! secrets are calculated from the key of the service and stored nowhere.

use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use thiserror::Error;
use url::Url;

use crate::domain::{Name, Timestamp};

/// Makes the secrets different from everything else that the same key might be
/// used for one day.
const PURPOSE: &str = "cron-service signing secret 1";

/// The key of the service. Whoever has it can calculate every secret.
#[derive(Clone)]
pub struct SigningKey([u8; 32]);

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("must be 64 hexadecimal digits")]
pub struct InvalidSigningKey;

/// What a target needs to check signatures.
pub struct SigningSecret([u8; 32]);

/// Signs with all keys of the service, so that a key can be replaced while
/// targets still use the secret that came from the old one.
pub struct Signer {
    keys: Vec<SigningKey>,
}

/// What a signature is about.
pub struct Message<'a> {
    pub tenant: &'a Name,
    pub url: &'a Url,
    /// Must not contain a period, and must not be chosen by a caller. Otherwise
    /// the same signature could fit another message.
    pub id: &'a str,
    pub sent_at: Timestamp,
    pub body: &'a str,
}

impl Signer {
    pub fn new(keys: Vec<SigningKey>) -> Self {
        Self { keys }
    }

    /// The secrets for the origin of `url`, one for each key of the service.
    pub fn secrets(&self, tenant: &Name, url: &Url) -> Vec<SigningSecret> {
        let origin = url.origin().ascii_serialization();
        let text = format!("{PURPOSE}\n{tenant}\n{origin}");
        let secret = |key: &SigningKey| SigningSecret(hmac(&key.0, &[&text]));
        self.keys.iter().map(secret).collect()
    }

    /// The value of the `webhook-signature` header.
    pub fn sign(&self, message: &Message<'_>) -> String {
        let secrets = self.secrets(message.tenant, message.url);
        let signatures = secrets.iter().map(|secret| {
            let sent_at = message.sent_at.as_seconds().to_string();
            signature(&secret.0, message.id, &sent_at, message.body)
        });
        signatures.collect::<Vec<_>>().join(" ")
    }
}

fn signature(secret: &[u8], id: &str, sent_at: &str, body: &str) -> String {
    let code = hmac(secret, &[id, ".", sent_at, ".", body]);
    format!("v1,{}", STANDARD.encode(code))
}

fn hmac(key: &[u8], parts: &[&str]) -> [u8; 32] {
    #[expect(clippy::expect_used, reason = "HMAC takes keys of any length")]
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("a key of any length");
    for part in parts {
        mac.update(part.as_bytes());
    }
    mac.finalize().into_bytes().into()
}

impl TryFrom<&str> for SigningKey {
    type Error = InvalidSigningKey;

    fn try_from(text: &str) -> Result<Self, InvalidSigningKey> {
        let digits = text.as_bytes();
        let mut key = [0; 32];
        if digits.len() != 2 * key.len() {
            return Err(InvalidSigningKey);
        }
        for (byte, pair) in key.iter_mut().zip(digits.as_chunks::<2>().0) {
            for &digit in pair {
                let digit = char::from(digit).to_digit(16).ok_or(InvalidSigningKey)?;
                *byte = *byte << 4 | digit as u8;
            }
        }
        Ok(Self(key))
    }
}

/// Keeps the key out of logs.
impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SigningKey(..)")
    }
}

impl fmt::Display for SigningSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "whsec_{}", STANDARD.encode(self.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{name, seconds};

    fn signer(keys: &[&str]) -> Signer {
        let key = |pair: &&str| SigningKey::try_from(pair.repeat(32).as_str()).unwrap();
        Signer::new(keys.iter().map(key).collect())
    }

    fn secret(signer: &Signer, tenant: &str, url: &str) -> String {
        signer.secrets(&name(tenant), &url.parse().unwrap())[0].to_string()
    }

    /// The example that the libraries for Standard Webhooks are tested with.
    #[test]
    fn signatures_follow_the_specification() {
        let secret = STANDARD.decode("MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw").unwrap();
        let id = "msg_p5jXN8AQM9LWM0D4loKWxJek";
        assert_eq!(
            signature(&secret, id, "1614265330", r#"{"test": 2432232314}"#),
            "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
        );
    }

    /// Targets have copies of the secrets, so these must never change.
    #[test]
    fn each_tenant_has_a_secret_for_each_origin() {
        let signer = signer(&["01"]);
        let own = secret(&signer, "acme", "https://example.com:8443/hook?a=1");
        // Without its prefix here, since scanners would report it as a leak.
        let encoded = "wdcM1A1i1To2hbr1qyz5FOSmuOIKBS8kD4pMKOidU2M=";
        assert_eq!(own.strip_prefix("whsec_"), Some(encoded));
        assert_eq!(own, secret(&signer, "acme", "https://EXAMPLE.com:8443/"));
        for (tenant, url) in [
            ("globex", "https://example.com:8443/"),
            ("acme", "https://example.com/"),
            ("acme", "https://example.org:8443/"),
        ] {
            assert_ne!(own, secret(&signer, tenant, url), "{tenant} {url}");
        }
    }

    #[test]
    fn every_key_gives_a_signature() {
        let (tenant, url) = (name("acme"), "https://example.com/".parse().unwrap());
        let sign = |keys: &[&str]| {
            signer(keys).sign(&Message {
                tenant: &tenant,
                url: &url,
                id: "a",
                sent_at: seconds(5),
                body: "{}",
            })
        };
        let both = format!("{} {}", sign(&["01"]), sign(&["02"]));
        assert_eq!(sign(&["01", "02"]), both);
    }

    #[test]
    fn a_key_is_checked_and_never_shown() {
        let digits = "0123456789abcdefABCDEF0123456789".repeat(2);
        let key = SigningKey::try_from(digits.as_str()).unwrap();
        assert_eq!(key.0[..4], [0x01, 0x23, 0x45, 0x67]);
        assert_eq!(format!("{key:?}"), "SigningKey(..)");
        for text in ["", "ab", &"g".repeat(64), &"+a".repeat(32), &"é".repeat(32)] {
            assert!(SigningKey::try_from(text).is_err(), "{text}");
        }
    }
}
