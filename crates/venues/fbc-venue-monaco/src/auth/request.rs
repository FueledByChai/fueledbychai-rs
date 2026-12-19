//! The requests and the frame that carry a key or a signature, each naming what of it the journal
//! keeps only as a keyed hash (decisions 0028 and 0184 item 5).

use core::ops::Range;
use core::time::Duration;

use fbc_core::{EncodeCtx, Header, HttpMethod, HttpRequest, WireSlice, WireUrl};

use crate::discover::USER_AGENT;
use crate::sign::{SessionKey, request_text, timestamp_ms, ws_auth_text};

/// A JSON object written a field at a time, with the spans of the values the journal must not
/// keep. A value goes between its quotes as it is, so each is one JSON needs no escape for: hex
/// digits, a UUID, a client id checked when it was configured, or the text of a JSON string
/// Monaco sent.
pub(super) struct Fields {
    text: String,
    redact: Vec<Range<u32>>,
}

impl Fields {
    pub(super) fn new() -> Fields {
        Fields {
            text: String::from("{"),
            redact: Vec::new(),
        }
    }

    /// The name of the next field.
    fn name(&mut self, name: &str) {
        if self.text.len() > 1 {
            self.text.push(',');
        }
        self.text.push('"');
        self.text.push_str(name);
        self.text.push_str("\":");
    }

    /// A string the journal keeps.
    pub(super) fn shown(mut self, name: &str, value: &str) -> Fields {
        self.name(name);
        self.text.push('"');
        self.text.push_str(value);
        self.text.push('"');
        self
    }

    /// A string the journal keeps only as a keyed hash.
    pub(super) fn hidden(self, name: &str, value: &str) -> Fields {
        let mut fields = self.shown(name, value);
        // The value ends at the closing quote. A body this small is addressed by a u32.
        let end = fields.text.len() - 1;
        let start = end - value.len();
        fields.redact.push(start as u32..end as u32);
        fields
    }

    /// A whole number, which the journal keeps.
    fn number(mut self, name: &str, value: i64) -> Fields {
        self.name(name);
        self.text.push_str(&value.to_string());
        self
    }

    /// The object's bytes and spans.
    pub(super) fn finish(mut self) -> WireSlice {
        self.text.push('}');
        WireSlice::redacted(self.text.into_bytes(), self.redact)
            .expect("each hidden value is not empty, and follows the one before it")
    }
}

/// Where Monaco's REST API is, and how long a request to it waits.
#[derive(Clone, Debug)]
pub(super) struct Rest {
    /// The origin, without a trailing slash.
    pub(super) origin: String,
    pub(super) timeout: Duration,
}

impl Rest {
    /// `method path` carrying `body`, with the headers every request has. Monaco wants a content
    /// type on a request with a body only.
    pub(super) fn plain(&self, method: HttpMethod, path: &str, body: WireSlice) -> HttpRequest {
        let mut headers = vec![shown("User-Agent", USER_AGENT.to_owned())];
        if !body.bytes().is_empty() {
            headers.push(shown("Content-Type", "application/json".to_owned()));
        }
        HttpRequest {
            method,
            url: WireUrl::plain(format!("{}{path}", self.origin)),
            headers,
            body,
        }
    }

    /// The same, signed by `key` at `ctx.wall`: what is hashed and signed is what is sent. The
    /// public key and the signature are redacted, since Monaco takes a signed request again for
    /// 30 seconds; the timestamp is not.
    pub(super) fn signed(
        &self,
        key: &SessionKey,
        ctx: &EncodeCtx,
        method: HttpMethod,
        path: &str,
        body: WireSlice,
    ) -> HttpRequest {
        // An empty query has no `?` in what Monaco signs.
        let path = match path.split_once('?') {
            Some((bare, "")) => bare,
            _ => path,
        };
        let at = timestamp_ms(ctx.wall);
        let signature = key.sign(request_text(method, path, at, body.bytes()).as_bytes());
        let mut req = self.plain(method, path, body);
        req.headers.extend([
            hidden("X-Monaco-PublicKey", key.public_hex().to_owned()),
            shown("X-Monaco-Timestamp", at.to_string()),
            hidden("X-Monaco-Signature", signature.to_hex()),
        ]);
        req
    }
}

fn shown(name: &'static str, value: String) -> Header {
    Header {
        name,
        value,
        redact: false,
    }
}

fn hidden(name: &'static str, value: String) -> Header {
    Header {
        name,
        value,
        redact: true,
    }
}

/// The WebSocket's `Authenticate` for `key`, signed at `ctx.wall`
/// (<https://docs.0xmonaco.com/reference/websockets.md>, Authenticate). Its timestamp is a JSON
/// number; its public key and signature are redacted.
pub(super) fn authenticate(key: &SessionKey, ctx: &EncodeCtx) -> WireSlice {
    let at = timestamp_ms(ctx.wall);
    let signature = key.sign(ws_auth_text(key.public_hex(), at).as_bytes());
    Fields::new()
        .shown("type", "Authenticate")
        .hidden("public_key", key.public_hex())
        .number("timestamp", at)
        .hidden("signature", &signature.to_hex())
        .finish()
}
