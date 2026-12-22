//! `signing_golden` (design §6, decision 0009): a venue's encoding of each golden command,
//! signature included, is exactly the bytes committed for it.
//!
//! Each [`Golden`](super::Golden) the [`Setup`](super::Setup) lists is encoded as its request
//! id under its own [`EncodeCtx`](fbc_core::EncodeCtx) (the time and nonces signed) by a codec
//! built fresh from the factory, against the setup's spec table. It must be sent as exactly one
//! frame ([`Effect::Send`]) or exactly one HTTP request ([`Effect::Http`]), and nothing else
//! that writes to the venue: two frames, two requests or one of each are a breach. What it
//! writes must equal `<fixtures>/signing_golden/<name>.golden`.
//!
//! For a frame, the file holds the frame's exact bytes. For a request (decision 0189), it holds
//! the request as the journal reads it back
//! ([`HttpRequestRec::blanked`](fbc_journal::HttpRequestRec::blanked), decisions 0024 and
//! 0142), each line ended by one line feed:
//!
//! ```text
//! POST https://venue.example/v1/222222/order
//! [redacted url 25..31]
//! [redacted body 10..16]
//! Content-Type: application/json
//! [redacted] X-Api-Key: 2222222222
//!
//! {"token":"222222","sig":"0a1b"}
//! ```
//!
//! - the method and the whole URL;
//! - one line for each redaction span of the URL, then of the body, by its first byte and the
//!   byte after its last;
//! - each header in the order sent, marked `[redacted]` when it is secret, by the codec's mark
//!   or by its name;
//! - an empty line, then the body's exact bytes, with nothing after them.
//!
//! Every byte of a span and of a secret header's value is written as the journal's blank, `2`.
//! So a credential is compared by its place and length alone, and everything outside one,
//! signatures included, byte for byte; a signature the codec itself marks secret is compared by
//! its length only. A request whose URL or headers could not be told apart in that form (a line
//! break in one, or a header name that is no HTTP token) is a breach.
//!
//! The fixture directory `signing_golden/` must hold a `SYNTHETIC` file, as decision 0009
//! requires of golden signing vectors, and no `.golden` file that no command names, so a
//! golden that is never checked cannot sit there looking checked. A breach reports where the
//! bytes first differ and their lengths, never the bytes: a frame can carry a credential. For a
//! request, both count bytes of the form its golden file holds.
//!
//! Skipped for a venue whose caps declare no order entry: it signs nothing. A venue that
//! declares order entry and lists no golden command fails.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use fbc_core::{Effect, Effects, HttpMethod, HttpRequest, PathStamps};
use fbc_journal::HttpRequestRec;

use super::harness::Harness;
use super::{Breach, Failure, Golden, Subject, Verdict};

const CHECK: &str = "signing_golden";

/// The fixture subdirectory the golden files are read from.
const DIR: &str = "signing_golden";
/// The golden files' extension.
const EXT: &str = "golden";

/// Runs `signing_golden` against `subject`.
pub fn signing_golden(subject: &Subject<'_>) -> Result<Verdict, Failure> {
    let h = Harness::new(CHECK, subject)?;
    if h.caps.exec.is_none() {
        return Ok(Verdict::Skipped {
            check: CHECK,
            why: "the caps declare no order entry (VenueCaps.exec is None): nothing is signed",
        });
    }
    let setup = subject.setup();
    if setup.goldens.is_empty() {
        return Err(h.fail(
            "Setup.goldens",
            "lists no command, though the caps declare order entry",
        ));
    }
    let dir = subject.fixtures().join(DIR);
    let on_disk = golden_files(&dir).map_err(|what| h.fail(DIR, what))?;
    let mut breaches = Vec::new();
    if !dir.join("SYNTHETIC").is_file() {
        breaches.push(Breach {
            capability: format!("{DIR}/SYNTHETIC"),
            what: "missing: golden signing vectors live in a directory marked synthetic \
                   (decision 0009)"
                .to_owned(),
        });
    }
    let mut named = BTreeSet::new();
    let mut probed = Vec::new();
    for golden in &setup.goldens {
        let label = format!("golden {}", golden.name);
        let what = if !valid_name(golden.name) {
            Some("its name is not a file name of letters, digits, '-' and '_'".to_owned())
        } else if !named.insert(golden.name) {
            Some("named twice in Setup.goldens".to_owned())
        } else {
            match fs::read(dir.join(format!("{}.{EXT}", golden.name))) {
                Err(e) => Some(format!("cannot read {DIR}/{}.{EXT}: {e}", golden.name)),
                Ok(want) => compare(&h, &setup.specs, golden, &want)?,
            }
        };
        match what {
            Some(what) => breaches.push(Breach {
                capability: label,
                what,
            }),
            None => probed.push(label),
        }
    }
    for stem in on_disk.iter().filter(|stem| !named.contains(stem.as_str())) {
        breaches.push(Breach {
            capability: format!("{DIR}/{stem}.{EXT}"),
            what: "no command in Setup.goldens names it, so it is never checked".to_owned(),
        });
    }
    if breaches.is_empty() {
        Ok(Verdict::Passed {
            check: CHECK,
            probed,
        })
    } else {
        Err(Failure {
            check: CHECK,
            breaches,
        })
    }
}

/// How `golden`, encoded by a fresh codec, departs from `want`; `None` when it is `want`.
fn compare(
    h: &Harness<'_>,
    specs: &fbc_core::SpecTable,
    golden: &Golden,
    want: &[u8],
) -> Result<Option<String>, Failure> {
    let mut codec = h.exec_codec()?;
    let mut fx = Effects::new();
    let stamps = &mut PathStamps::off();
    let sent = codec.encode(&golden.cmd, golden.rpc, specs, &golden.ctx, stamps, &mut fx);
    if let Err(why) = sent {
        return Ok(Some(format!(
            "refused as NotSent({why:?}) by a freshly built codec"
        )));
    }
    Ok(match one_write(&fx) {
        Some(Write::Frame(frame)) => differs(frame, want),
        Some(Write::Request(req)) => match held(req) {
            Ok(got) => differs(&got, want).map(|what| format!("as one HTTP request, {what}")),
            Err(why) => Some(why.to_owned()),
        },
        None => Some(
            "not sent as exactly one frame or exactly one HTTP request, and nothing else written"
                .to_owned(),
        ),
    })
}

/// What a command writes to the venue.
enum Write<'a> {
    Frame(&'a [u8]),
    Request(&'a HttpRequest),
}

/// The one frame or HTTP request `fx` writes, when it writes exactly one of either.
fn one_write(fx: &Effects) -> Option<Write<'_>> {
    let mut writes = fx.as_slice().iter().filter_map(|effect| match effect {
        Effect::Send { frame, .. } => Some(Write::Frame(frame.bytes())),
        Effect::Http { req, .. } => Some(Write::Request(req)),
        Effect::Timer { .. } | Effect::Reconnect { .. } | Effect::RateLimited { .. } => None,
    });
    let first = writes.next()?;
    writes.next().is_none().then_some(first)
}

/// `req` as a golden file holds it (the module's documentation gives the form), or why that
/// form cannot hold it.
fn held(req: &HttpRequest) -> Result<Vec<u8>, &'static str> {
    // Before anything is blanked: a line break inside a credential is refused too.
    let broken = |text: &str| text.contains(['\r', '\n']);
    if broken(req.url.as_str()) || req.headers.iter().any(|h| broken(&h.value)) {
        return Err("sent as an HTTP request whose URL or a header's value holds a line break");
    }
    if !req.headers.iter().all(|h| token(h.name)) {
        return Err("sent as an HTTP request with a header whose name is no HTTP token");
    }
    let req = HttpRequestRec::from(req).blanked();
    let url = req.url.as_str();
    let method = match req.method {
        HttpMethod::Get => "GET",
        HttpMethod::Post => "POST",
        HttpMethod::Put => "PUT",
        HttpMethod::Delete => "DELETE",
    };
    let mut head = format!("{method} {url}\n");
    for (part, spans) in [
        ("url", req.url.redactions()),
        ("body", req.body.redactions()),
    ] {
        for span in spans {
            head += &format!("[redacted {part} {}..{}]\n", span.start, span.end);
        }
    }
    for h in &req.headers {
        let mark = if h.redact { "[redacted] " } else { "" };
        head += &format!("{mark}{}: {}\n", h.name, h.value);
    }
    head.push('\n');
    let mut bytes = head.into_bytes();
    bytes.extend_from_slice(req.body.bytes());
    Ok(bytes)
}

/// Whether `name` is an HTTP token (RFC 9110 section 5.6.2), as a header's name must be.
fn token(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

/// Where `got` first departs from `want`, by offset and lengths only; `None` when equal.
fn differs(got: &[u8], want: &[u8]) -> Option<String> {
    if got == want {
        return None;
    }
    let at = got
        .iter()
        .zip(want)
        .position(|(a, b)| a != b)
        .unwrap_or(got.len().min(want.len()));
    Some(format!(
        "encoded {} bytes that differ from the golden's {} at byte {at}",
        got.len(),
        want.len()
    ))
}

/// Whether `name` is a plain file stem: non-empty, of ASCII letters, digits, `-` and `_`.
fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// The stems of the `.golden` files in `dir`.
fn golden_files(dir: &Path) -> Result<BTreeSet<String>, String> {
    let entries = fs::read_dir(dir).map_err(|e| format!("cannot read {}: {e}", dir.display()))?;
    let mut stems = BTreeSet::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_some_and(|ext| ext == EXT) {
            let stem = path.file_stem().unwrap_or_default();
            stems.insert(stem.to_string_lossy().into_owned());
        }
    }
    Ok(stems)
}

#[cfg(test)]
mod tests {
    use fbc_core::{Header, WireSlice, WireUrl};

    use super::*;

    fn header(name: &'static str, value: &str, redact: bool) -> Header {
        Header {
            name,
            value: value.to_owned(),
            redact,
        }
    }

    /// One redaction span, `from..to`.
    fn spans(from: u32, to: u32) -> Vec<std::ops::Range<u32>> {
        std::iter::once(from..to).collect()
    }

    fn request(
        method: HttpMethod,
        url: WireUrl,
        headers: Vec<Header>,
        body: WireSlice,
    ) -> HttpRequest {
        HttpRequest {
            method,
            url,
            headers,
            body,
        }
    }

    /// The form the module's documentation shows, from a request whose credentials differ from
    /// the blank: only their places and lengths are held.
    #[test]
    fn a_request_is_held_with_its_credentials_blanked_at_their_place_and_length() {
        let url = "https://venue.example/v1/abcdef/order".to_owned();
        let body = br#"{"token":"secret","sig":"0a1b"}"#.to_vec();
        let req = request(
            HttpMethod::Post,
            WireUrl::redacted(url, spans(25, 31)).unwrap(),
            vec![
                header("Content-Type", "application/json", false),
                header("X-Api-Key", "0123456789", true),
                // Secret by its name, whatever the codec marked.
                header("authorization", "abc", false),
            ],
            WireSlice::redacted(body, spans(10, 16)).unwrap(),
        );
        let want = "POST https://venue.example/v1/222222/order\n\
                    [redacted url 25..31]\n\
                    [redacted body 10..16]\n\
                    Content-Type: application/json\n\
                    [redacted] X-Api-Key: 2222222222\n\
                    [redacted] authorization: 222\n\
                    \n\
                    {\"token\":\"222222\",\"sig\":\"0a1b\"}";
        assert_eq!(String::from_utf8(held(&req).unwrap()).unwrap(), want);
    }

    #[test]
    fn each_method_is_held_by_its_name_and_an_empty_body_as_nothing() {
        for (method, name) in [
            (HttpMethod::Get, "GET"),
            (HttpMethod::Post, "POST"),
            (HttpMethod::Put, "PUT"),
            (HttpMethod::Delete, "DELETE"),
        ] {
            let url = WireUrl::plain("https://venue.example/");
            let req = request(method, url, Vec::new(), WireSlice::plain(Vec::new()));
            let want = format!("{name} https://venue.example/\n\n");
            assert_eq!(held(&req).unwrap(), want.into_bytes());
        }
    }

    #[test]
    fn a_request_whose_lines_could_not_be_told_apart_is_refused() {
        let send = |url: &str, name: &'static str, value: &str, secret: bool| {
            let headers = vec![header(name, value, secret)];
            let body = WireSlice::plain(Vec::new());
            held(&request(
                HttpMethod::Post,
                WireUrl::plain(url),
                headers,
                body,
            ))
        };
        let held = |url: &str, name, value: &str| send(url, name, value, false);
        let url = "https://venue.example/";
        // Nor is a line break in a credential hidden by its blank.
        assert!(send(url, "X-Sig", "ab", true).is_ok());
        let hidden = send(url, "X-Sig", "ab\r\nX: 1", true);
        assert!(hidden.unwrap_err().contains("line break"));
        assert!(held(url, "X-Ts", "1").is_ok());
        for (url, value) in [
            ("https://venue.example/\nA: b", "1"),
            (url, "1\r2"),
            (url, "1\n"),
        ] {
            assert!(held(url, "X-Ts", value).unwrap_err().contains("line break"));
        }
        for name in ["", "[redacted] X", "X: y", "X\nY"] {
            assert!(
                held(url, name, "1").unwrap_err().contains("HTTP token"),
                "{name}"
            );
        }
    }

    #[test]
    fn a_difference_is_reported_by_offset_and_lengths_only() {
        assert_eq!(differs(b"abc", b"abc"), None);
        let at_one = differs(b"abc", b"axc").unwrap();
        assert_eq!(
            at_one,
            "encoded 3 bytes that differ from the golden's 3 at byte 1"
        );
        let shorter = differs(b"ab", b"abc").unwrap();
        assert_eq!(
            shorter,
            "encoded 2 bytes that differ from the golden's 3 at byte 2"
        );
    }

    #[test]
    fn a_golden_name_is_a_plain_file_stem() {
        for ok in ["place", "batch-cancel_2", "A1"] {
            assert!(valid_name(ok), "{ok}");
        }
        for bad in ["", "../place", "a.b", "a/b", "sp ace"] {
            assert!(!valid_name(bad), "{bad}");
        }
    }
}
