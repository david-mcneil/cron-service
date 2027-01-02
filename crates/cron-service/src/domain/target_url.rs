//! Reads the URL of a target as a caller wrote it.

use url::{Position, Url};

use super::RequestError;

pub const MAX_URL_LENGTH: usize = 2048;

/// Whether events can go to the URL is checked in `targets`.
///
/// The parser follows the rules of browsers and repairs a lot. It leaves out
/// tabs and line ends, takes a backslash for a slash, and adds slashes that are
/// missing. The service would then use a URL that its caller has never written,
/// so a URL that needs any of this is an error.
pub fn parse_url(text: &str) -> Result<Url, RequestError> {
    // The time that parsing takes grows with the length.
    if text.len() > MAX_URL_LENGTH {
        return Err(RequestError::UrlTooLong);
    }
    if text.contains(|c: char| c.is_control() || c == ' ' || c == '\\') {
        return Err(RequestError::UrlNeedsRepair);
    }
    let has_two_slashes = text
        .split_once(':')
        .is_some_and(|(_, rest)| rest.starts_with("//") && !rest.starts_with("///"));
    has_two_slashes
        .then(|| text.parse().ok())
        .flatten()
        .ok_or(RequestError::UrlInvalid)
}

/// The host of a URL, with the port if it is not the usual one. The limits for a target
/// and for a host go by this.
pub fn host_and_port(url: &Url) -> &str {
    &url[Position::BeforeHost..Position::AfterPort]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_url_is_not_repaired() {
        for url in [
            "https://example.com",
            "https://example.com:8443/a%20b?c=d:e",
            "https://b\u{fc}cher.example/\u{e4}",
        ] {
            assert!(parse_url(url).is_ok(), "{url:?}");
        }
        for url in [
            " https://example.com/",
            "https://example.com/\n",
            "https://exam\tple.com/",
            "https://example.com/a b",
            "https://example.com/\0",
            "https://example.com/\u{85}",
            r"https:\\example.com\a",
            r"https://example.com\a",
            "https:example.com",
            "https:/example.com",
            "https:///example.com",
            "//example.com",
            "https://",
        ] {
            assert!(parse_url(url).is_err(), "{url:?}");
        }
        // The parser would leave most of this out.
        let long = format!("https://example.com/{}", "a/../".repeat(1000));
        assert_eq!(parse_url(&long), Err(RequestError::UrlTooLong));
    }
}
