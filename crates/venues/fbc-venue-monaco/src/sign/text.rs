//! The two texts a session key signs, as Monaco rebuilds them from what it receives.

use fbc_core::{HttpMethod, WallNs};
use sha2::{Digest, Sha256};

use super::hex;

/// `at` as Monaco takes a time: whole milliseconds since the Unix epoch, rounded down.
pub const fn timestamp_ms(at: WallNs) -> i64 {
    at.0.div_euclid(1_000_000)
}

/// What a request's `X-Monaco-Signature` signs: the method, the path with its query exactly as
/// sent, the timestamp, and the SHA-256 of the body's bytes in lowercase hex, one to a line with
/// no newline after the last. With no query `path` has no `?`, and with no body the hash is that
/// of no bytes (<https://docs.0xmonaco.com/reference/http-message-signatures.md>).
pub fn request_text(method: HttpMethod, path: &str, timestamp_ms: i64, body: &[u8]) -> String {
    let method = match method {
        HttpMethod::Get => "GET",
        HttpMethod::Post => "POST",
        HttpMethod::Put => "PUT",
        HttpMethod::Delete => "DELETE",
    };
    let body = hex(&Sha256::digest(body));
    format!("{method}\n{path}\n{timestamp_ms}\n{body}")
}

/// What the WebSocket's `Authenticate` signs for the session `public_key`
/// (<https://docs.0xmonaco.com/reference/websockets.md>, Authenticate).
pub fn ws_auth_text(public_key: &str, timestamp_ms: i64) -> String {
    format!("WS-AUTH\n{public_key}\n{timestamp_ms}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_method_is_written_as_sent() {
        for (method, text) in [
            (HttpMethod::Get, "GET"),
            (HttpMethod::Post, "POST"),
            (HttpMethod::Put, "PUT"),
            (HttpMethod::Delete, "DELETE"),
        ] {
            let signed = request_text(method, "/p", 1, b"");
            assert_eq!(signed.split('\n').next(), Some(text));
            assert_eq!(signed.split('\n').count(), 4);
            assert!(!signed.ends_with('\n'));
        }
    }

    #[test]
    fn a_timestamp_rounds_down_to_the_millisecond() {
        assert_eq!(timestamp_ms(WallNs(1_999_999)), 1);
        assert_eq!(timestamp_ms(WallNs(2_000_000)), 2);
        assert_eq!(timestamp_ms(WallNs(-1)), -1);
    }
}
