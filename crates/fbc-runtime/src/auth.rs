//! The credential headers an order-entry connection's opening handshake carries (decision
//! 0116): the one place the runtime reads a credential's value (0009), on the
//! `crates/*/src/auth` review path.
//!
//! A venue names them in its [`ExecEndpoint`]s ([`HandshakeHeader`]: a header and the
//! [`Secrets`] key whose value it carries). As a session is built, before the credentials are
//! handed to the venue's codec, [`HandshakeHeaders::fixed`] refuses an endpoint whose
//! headers would cross the network in the clear (plain `ws://` off this machine, or through a
//! SOCKS5 proxy), checks each name and copies
//! each value into a [`Secret`] of the runtime's own, zeroed when the session drops; the codec
//! still gets the whole set. Every connection attempt to that endpoint, a reconnect's and one
//! through a SOCKS5 proxy included, then adds them to its upgrade request
//! ([`HandshakeHeaders::add_to`]), each value marked sensitive. A market-data socket has none.
//!
//! An endpoint may name a login instead, which gives the values before each opening (decision
//! 0195): [`login`]'s, under the same rules for names, values and cleartext.
//!
//! A consumer that holds a login of its own, for a connection that only reads, gives the values
//! itself ([`HandshakeHeaders::given`]), under the same rules.
//!
//! Nothing here shows a value: [`HandshakeHeaders`]' `Debug` names each header with
//! `<redacted>`, the request's header values `Debug` as `Sensitive`, an error names the header
//! or the key and never the value, and the journal records no handshake. The bytes hyper
//! writes the request into are not zeroed after the write (FBC-96h, deferred).

use core::fmt;
use core::net::IpAddr;

use fbc_core::{ConfigError, ExecEndpoint, HandshakeHeader, Secret, Secrets, StreamId, VenueError};
use hyper::header::{HeaderName, HeaderValue};
use hyper::http::request::Builder;

use crate::connector::ProxyConfig;
use crate::error::{NetError, Step};
use crate::exec_session::ExecSessionError;
use crate::target;

mod login;

pub(crate) use login::{LoginFailed, LoginWith, Opening, Planned};
pub use login::{LoginFailure, LoginStep};

/// The headers an opening handshake sets itself, or that would frame a body it does not have:
/// a venue may not name one (decision 0116).
const OWN: [&str; 5] = [
    "host",
    "connection",
    "upgrade",
    "content-length",
    "transfer-encoding",
];

/// One endpoint's credential headers, each value a copy the runtime keeps, zeroed on drop. Not
/// `Clone`: one set per endpoint, borrowed by each connection attempt, or, given by a login, one
/// per attempt.
#[derive(Default)]
pub(crate) struct HandshakeHeaders {
    headers: Vec<(HeaderName, Secret)>,
}

impl HandshakeHeaders {
    /// No headers: a market-data socket's, or an endpoint that names none.
    pub(crate) fn none() -> HandshakeHeaders {
        HandshakeHeaders::default()
    }

    /// The headers `named`, those `ep` states as fixed, their values read from `creds`. Refused
    /// when `ep` names any but its URL is plain `ws://` to a host not loopback, or through `proxy`
    /// ([`ExecSessionError::CleartextHandshake`]), when it names a header no handshake can
    /// carry, or names one twice ([`ExecSessionError::HandshakeHeader`]), when
    /// `creds` lack a key it names ([`ConfigError::Missing`]), or when a value is not one a
    /// header can carry, empty or holding a line break ([`ConfigError::Invalid`]); none of
    /// these carries a value.
    pub(crate) fn fixed(
        ep: &ExecEndpoint,
        named: &[HandshakeHeader],
        creds: &Secrets,
        proxy: &ProxyConfig,
    ) -> Result<HandshakeHeaders, ExecSessionError> {
        if !named.is_empty() && !private_wire(ep.url.as_str(), proxy, "ws", "wss") {
            return Err(ExecSessionError::CleartextHandshake { stream: ep.stream });
        }
        let mut headers: Vec<(HeaderName, Secret)> = Vec::with_capacity(named.len());
        for &HandshakeHeader { name, secret } in named {
            let parsed = checked_name(ep.stream, name, headers.iter().map(|(n, _)| n))?;
            let value = creds
                .get(secret)
                .ok_or(VenueError::Config(ConfigError::Missing(secret)))
                .map_err(ExecSessionError::Venue)?;
            if !sendable(value) {
                let reason = "empty, or not a value an HTTP header can carry";
                let invalid = ConfigError::Invalid {
                    key: secret,
                    reason,
                };
                return Err(ExecSessionError::Venue(VenueError::Config(invalid)));
            }
            headers.push((parsed, Secret::new(value.expose().to_owned())));
        }
        Ok(HandshakeHeaders { headers })
    }

    /// The headers `given`, for a connection of the caller's own to `url` through `proxy`
    /// ([`Connector::websocket_logged_in`](crate::Connector::websocket_logged_in)), under the
    /// rules [`fixed`](Self::fixed) keeps for a session's. An error names no header or value.
    pub(crate) fn given(
        url: &str,
        given: Vec<(&'static str, Secret)>,
        proxy: &ProxyConfig,
    ) -> Result<HandshakeHeaders, NetError> {
        let refused = |why| Err(NetError::protocol(Step::Url, why));
        if !given.is_empty() && !private_wire(url, proxy, "ws", "wss") {
            return refused("credential headers go only over TLS, or directly to this machine");
        }
        let mut headers: Vec<(HeaderName, Secret)> = Vec::with_capacity(given.len());
        for (name, value) in given {
            let Ok(name) = checked_name(StreamId(0), name, headers.iter().map(|(n, _)| n)) else {
                return refused("a header the handshake sets itself, named twice, or no header");
            };
            if !sendable(&value) {
                return refused("a header's value is empty, or not one a header can carry");
            }
            headers.push((name, value));
        }
        Ok(HandshakeHeaders { headers })
    }

    /// `request` with every header added, each value marked sensitive so the request's `Debug`
    /// shows none of it. A value [`sendable`] accepted always parses; were one not to, the builder
    /// is handed [`UNSENDABLE`] in its place, so it fails with `http`'s invalid-value error, which
    /// names nothing.
    pub(crate) fn add_to(&self, mut request: Builder) -> Builder {
        for (name, secret) in &self.headers {
            request = match HeaderValue::from_str(secret.expose()) {
                Ok(mut value) => {
                    value.set_sensitive(true);
                    request.header(name, value)
                }
                Err(_) => request.header(name, UNSENDABLE),
            };
        }
        request
    }
}

/// `name`, a header the endpoint of `stream` names, checked: one an opening handshake can carry and
/// does not set itself, and none of `before`, those named before it.
fn checked_name<'a>(
    stream: StreamId,
    name: &'static str,
    mut before: impl Iterator<Item = &'a HeaderName>,
) -> Result<HeaderName, ExecSessionError> {
    let refused = ExecSessionError::HandshakeHeader { stream, name };
    let parsed = HeaderName::from_bytes(name.as_bytes()).map_err(|_| refused.clone())?;
    let own = OWN.contains(&parsed.as_str()) || parsed.as_str().starts_with("sec-websocket-");
    if own || before.any(|n| *n == parsed) {
        return Err(refused);
    }
    Ok(parsed)
}

/// Whether `value` is one a header can carry. An empty one would send the header bare, as if the
/// venue took no key.
fn sendable(value: &Secret) -> bool {
    !value.expose().is_empty() && HeaderValue::from_str(value.expose()).is_ok()
}

/// Whether what is sent to `url` under `proxy` keeps its credentials off the network in the clear:
/// under the `tls` scheme (`wss`, or `https` for a login's request), or under the `plain` one only
/// directly to this machine's loopback (`127.0.0.0/8`, `::1`, `localhost`), a test stub's, as
/// Paradex's factory has it for its order socket (decisions 0116, 0195 item 4). Through a SOCKS5
/// proxy a loopback name is the proxy host's, reached over the tunnel, so the plain scheme is
/// refused there. A URL that does not parse, or of another scheme, is no such URL.
fn private_wire(url: &str, proxy: &ProxyConfig, plain: &'static str, tls: &'static str) -> bool {
    let Ok(to) = target::parse(url).and_then(|uri| target::target(&uri, plain, tls)) else {
        return false;
    };
    let loopback = to.host.eq_ignore_ascii_case("localhost")
        || to.host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
    to.tls || (loopback && matches!(proxy, ProxyConfig::Direct))
}

/// No header can carry a line feed.
const UNSENDABLE: &[u8] = b"\n";

impl fmt::Debug for HandshakeHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut list = f.debug_list();
        for (name, _) in &self.headers {
            list.entry(&format_args!("{name}: <redacted>"));
        }
        list.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fbc_core::{Handshake, WireUrl};
    use hyper::Request;

    const KEY: &str = "toy.key";
    const DIRECT: ProxyConfig = ProxyConfig::Direct;

    fn value() -> String {
        format!("SYNTH{}-auth-unit", "apikey")
    }

    fn endpoint(names: &[&'static str]) -> ExecEndpoint {
        at("wss://toy.invalid/", names)
    }

    fn at(url: &str, names: &[&'static str]) -> ExecEndpoint {
        ExecEndpoint {
            stream: StreamId(3),
            url: WireUrl::plain(url),
            handshake: Handshake::Fixed(
                names
                    .iter()
                    .map(|&name| HandshakeHeader { name, secret: KEY })
                    .collect(),
            ),
        }
    }

    /// What a session reads for an endpoint of fixed headers.
    fn fixed(
        ep: &ExecEndpoint,
        creds: &Secrets,
        proxy: &ProxyConfig,
    ) -> Result<HandshakeHeaders, ExecSessionError> {
        let Handshake::Fixed(named) = &ep.handshake else {
            panic!("{ep:?} names a login");
        };
        HandshakeHeaders::fixed(ep, named, creds, proxy)
    }

    fn creds(value: String) -> Secrets {
        let mut creds = Secrets::new();
        creds.insert(KEY, Secret::new(value));
        creds
    }

    #[test]
    fn the_headers_go_on_the_request_as_they_are_and_marked_sensitive() {
        let headers = fixed(&endpoint(&["Authorization"]), &creds(value()), &DIRECT).unwrap();
        let request = headers.add_to(Request::get("/")).body(()).unwrap();
        let sent = request.headers().get_all("authorization");
        let sent: Vec<&HeaderValue> = sent.iter().collect();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].as_bytes(), value().as_bytes());
        assert!(sent[0].is_sensitive());
        for shown in [format!("{request:?}"), format!("{headers:?}")] {
            assert!(!shown.contains(&value()), "{shown}");
        }
        assert_eq!(format!("{headers:?}"), "[authorization: <redacted>]");
        assert_eq!(format!("{:?}", HandshakeHeaders::none()), "[]");
    }

    #[test]
    fn an_endpoint_naming_none_adds_nothing() {
        let headers = fixed(&endpoint(&[]), &Secrets::new(), &DIRECT).unwrap();
        let request = headers.add_to(Request::get("/")).body(()).unwrap();
        assert!(request.headers().is_empty());
    }

    #[test]
    fn a_name_that_is_no_header_s_or_the_handshake_s_own_is_refused() {
        for name in [
            "Bad Name",
            "",
            "Host",
            "Connection",
            "upgrade",
            "Sec-WebSocket-Protocol",
            "Content-Length",
            "Transfer-Encoding",
        ] {
            let err = fixed(&endpoint(&[name]), &creds(value()), &DIRECT);
            let want = ExecSessionError::HandshakeHeader {
                stream: StreamId(3),
                name,
            };
            assert_eq!(err.err(), Some(want), "{name}");
        }
    }

    #[test]
    fn an_empty_value_or_one_with_a_line_break_is_refused_by_its_key() {
        for bad in [
            format!("{}\r\nX: 1", value()),
            format!("{}\0", value()),
            String::new(),
        ] {
            let err = fixed(&endpoint(&["X-Key"]), &creds(bad), &DIRECT);
            let err = err.err().unwrap();
            assert!(
                matches!(
                    err,
                    ExecSessionError::Venue(VenueError::Config(ConfigError::Invalid {
                        key: KEY,
                        ..
                    }))
                ),
                "{err:?}"
            );
            assert!(!format!("{err} {err:?}").contains(&value()));
        }
    }

    #[test]
    fn a_credential_header_goes_only_over_tls_or_to_a_loopback_stub() {
        for url in [
            "ws://api.hibachi.xyz/ws/trade",
            "ws://toy.invalid:9/",
            "ws://10.0.0.1/",
            "ws://[::ffff:127.0.0.1]/",
            "ws://localhost.example/",
            "ws://127.0.0.1@toy.invalid/",
        ] {
            let err = fixed(&at(url, &["Authorization"]), &creds(value()), &DIRECT);
            let err = err.err();
            let want = ExecSessionError::CleartextHandshake {
                stream: StreamId(3),
            };
            assert_eq!(err, Some(want), "{url}");
            let shown = format!("{} {:?}", err.as_ref().unwrap(), err.as_ref().unwrap());
            assert!(
                !shown.contains(&value()) && !shown.contains("toy.invalid"),
                "{shown}"
            );
        }
        for url in [
            "wss://api.hibachi.xyz/ws/trade",
            "ws://127.0.0.1:9/",
            "ws://127.8.0.1/",
            "ws://[::1]:9/",
            "ws://localhost:9/",
            "ws://LOCALHOST/",
        ] {
            let headers = fixed(&at(url, &["Authorization"]), &creds(value()), &DIRECT);
            assert!(headers.is_ok(), "{url}");
        }
        // Through a proxy, a loopback name is the proxy host's: only wss:// keeps it private.
        let socks = ProxyConfig::Socks5 {
            host: "127.0.0.1".into(),
            port: 1080,
        };
        for (url, ok) in [
            ("ws://127.0.0.1:9/", false),
            ("ws://localhost:9/", false),
            ("wss://toy.invalid/", true),
        ] {
            let got = fixed(&at(url, &["Authorization"]), &creds(value()), &socks);
            assert_eq!(got.is_ok(), ok, "{url}");
        }
        // An endpoint naming no header sends no credential, whatever its scheme.
        let none = fixed(&at("ws://toy.invalid/", &[]), &Secrets::new(), &DIRECT);
        assert!(none.is_ok());
    }

    #[test]
    fn headers_a_caller_gives_keep_the_rules_of_a_session_s() {
        let socks = ProxyConfig::Socks5 {
            host: "127.0.0.1".into(),
            port: 1080,
        };
        let one = |name, value: &str| vec![(name, Secret::new(value.to_owned()))];
        let twice = || {
            let mut both = one("Cookie", &value());
            both.extend(one("cookie", &value()));
            both
        };
        let (tls, stub) = ("wss://toy.invalid/", "ws://127.0.0.1:9/");
        for (url, headers, proxy) in [
            ("ws://toy.invalid/", one("Cookie", &value()), &DIRECT),
            (stub, one("Cookie", &value()), &socks),
            (tls, one("Host", &value()), &DIRECT),
            (tls, one("Sec-WebSocket-Key", &value()), &DIRECT),
            (tls, one("Bad Name", &value()), &DIRECT),
            (tls, twice(), &DIRECT),
            (tls, one("Cookie", ""), &DIRECT),
            (tls, one("Cookie", &format!("{}\r\n", value())), &DIRECT),
        ] {
            let err = HandshakeHeaders::given(url, headers, proxy).unwrap_err();
            assert_eq!(err.step(), Step::Url);
            let shown = format!("{err} {err:?}");
            assert!(!shown.contains(&value()), "{shown}");
        }
        for (url, proxy) in [(tls, &DIRECT), (tls, &socks), (stub, &DIRECT)] {
            let headers = HandshakeHeaders::given(url, one("Cookie", &value()), proxy).unwrap();
            assert_eq!(format!("{headers:?}"), "[cookie: <redacted>]");
        }
        assert!(HandshakeHeaders::given("ws://toy.invalid/", Vec::new(), &DIRECT).is_ok());
    }

    #[test]
    fn an_unsendable_value_fails_the_request_without_naming_it() {
        // Not reachable through `fixed`, which refuses such a value first.
        let headers = HandshakeHeaders {
            headers: vec![(
                HeaderName::from_static("x-key"),
                Secret::new(format!("{}\n", value())),
            )],
        };
        let err = headers.add_to(Request::get("/")).body(()).unwrap_err();
        assert!(!format!("{err} {err:?}").contains(&value()));
    }
}
