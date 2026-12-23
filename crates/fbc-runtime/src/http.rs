//! The HTTP/1.1 call (`http://`, and `https://` over TLS), on the one connector, and a codec's
//! [`Effect::Http`](fbc_core::Effect::Http) made with it under its deadline (decision 0027),
//! behind an order-entry request's last check before its first byte (decision 0181 item 2).
//!
//! [`Connector::http`] opens a connection of its own, makes one request on it and closes it. A
//! codec's request takes one its session kept, if one is idle, and leaves it kept for the next
//! ([`Keeper`], decision 0191). No redirect is followed and nothing is made twice: a request goes to
//! a second connection only when the kept one it was given closed before a byte of it was written
//! (decision 0181 item 6).

use fbc_core::{HttpFailure, HttpMethod, HttpRequest};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::client::conn::http1;
use hyper::header::{CONTENT_LENGTH, HOST, HeaderName, HeaderValue};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::error::Elapsed;
use tokio::time::{Instant, timeout_at};

pub use hyper::body::Bytes;
pub use hyper::{Method, Request, Response, StatusCode, Uri, header};

use crate::connector::Connector;
use crate::error::{Cause, NetError, Step};
use crate::http_keep::{Back, Conn};
use crate::last_check::{Ask, Checked, Fate, FirstByte};
use crate::target;
use crate::transport::Transport;

impl Connector {
    /// Sends `request`, whose URI is an absolute `http://` or `https://` URL, on a new
    /// connection through this connector, and reads the whole response, failing once its body passes `max_body`
    /// bytes (the caller's limit, so a large or unending body cannot exhaust memory). The
    /// request goes in origin form (path and query) with a Host header from the URL unless the
    /// caller set one; user information in the URL is never sent. An empty POST or PUT is sent
    /// with `Content-Length: 0`.
    pub async fn http(
        &self,
        request: Request<Bytes>,
        max_body: usize,
    ) -> Result<Response<Bytes>, NetError> {
        let (to, request) = prepare(request)?;
        let stream = self.open(&to).await?;
        exchange(stream, request, max_body, &mut ignore_status).await
    }

    /// Makes a codec's request, made ready by [`ready`], by `deadline`, reading at most
    /// `max_body` response bytes. A failure before the connection is open (the connect, the
    /// proxy, TLS, or the deadline passing meanwhile) wrote no byte of the request and is
    /// [`HttpFailure::NotSent`]; after that, the deadline passing is [`HttpFailure::TimedOut`]
    /// and any other failure, a body over `max_body` included, [`HttpFailure::Lost`], since the
    /// request may have been written. `on_status` hears the response's status as it arrives,
    /// before its body is read, so a body that fails does not hide it.
    ///
    /// `last`, an order-entry request's last check, is asked by the stream beneath any TLS right
    /// before the request's first byte, in the poll that writes it
    /// ([`Checked`](crate::last_check::Checked)): refused, no byte of the request was or will be
    /// written, and its failure is the result whatever the connection or the deadline says after it
    /// (decision 0181 items 2 and 5).
    ///
    /// On `over`'s kept connection, if it has one, no handshake is made. One that closed, or whose
    /// idle time ran out, before a byte of the request was written is left for a new connection, by the same deadline and
    /// asking `last` again there, once `over` admits the connection it opens; refused, the request
    /// is [`HttpFailure::NotSent`] (decision 0191). A connection whose response was read whole goes
    /// back to `over`; every other is closed.
    pub(crate) async fn http_by(
        &self,
        Ready(to, request): Ready,
        deadline: Instant,
        max_body: usize,
        on_status: &mut dyn FnMut(StatusCode),
        mut last: Option<Ask>,
        over: Over<'_>,
    ) -> Result<Response<Bytes>, HttpFailure> {
        let Over { kept, back, admit } = over;
        let mut exchange = async |conn: Conn, ask, request, back| {
            let first = conn.first.clone();
            first.arm(ask);
            let done = respond(conn, request, max_body, &mut *on_status, back);
            let done = timeout_at(deadline, done).await;
            (first.fate(), done)
        };
        if let Some(conn) = kept {
            // It may have waited behind a batch's frames until its time was over.
            if back.as_ref().is_some_and(|back| back.fresh(&conn)) {
                match exchange(conn, last, request.clone(), back.clone()).await {
                    (Fate::Unwritten(ask), Ok(_)) => last = ask,
                    (fate, done) => return result(fate, done),
                }
            }
            if !admit() {
                return Err(HttpFailure::NotSent);
            }
        }
        let first = FirstByte::new();
        let checked = |stream| Checked::new(stream, first.clone());
        let stream = match timeout_at(deadline, self.open_over(&to, checked)).await {
            Ok(Ok(stream)) => stream,
            _ => return Err(HttpFailure::NotSent),
        };
        // hyper's own handshake writes nothing.
        let Ok(conn) = Conn::open(to, stream, first).await else {
            return Err(HttpFailure::NotSent);
        };
        let (fate, done) = exchange(conn, last, request, back).await;
        result(fate, done)
    }
}

/// What a codec's request goes over ([`Connector::http_by`]).
pub(crate) struct Over<'a> {
    /// The idle connection it was given, if one was kept.
    pub(crate) kept: Option<Conn>,
    /// Where its connection goes back to, if any is kept.
    pub(crate) back: Option<Back>,
    /// Whether a connection to replace `kept` may be opened: charged as it is asked.
    pub(crate) admit: &'a dyn Fn() -> bool,
}

/// A codec's request's result: its last check's refusal over anything its connection said, and a
/// failure once its connection was open never as not sent (decision 0027). Nothing answers a request
/// that was not written.
fn result(
    fate: Fate,
    done: Result<Result<Response<Bytes>, NetError>, Elapsed>,
) -> Result<Response<Bytes>, HttpFailure> {
    match (fate, done) {
        (Fate::Refused(failure), _) => Err(failure),
        (Fate::Written, Ok(Ok(response))) => Ok(response),
        (_, Ok(_)) => Err(HttpFailure::Lost),
        (_, Err(_)) => Err(HttpFailure::TimedOut),
    }
}

/// Sends `request` on `conn` and reads its response ([`read`]). The connection goes to `back` once
/// the response was read whole, and is closed otherwise, before this returns.
async fn respond(
    mut conn: Conn,
    request: Request<Full<Bytes>>,
    max_body: usize,
    on_status: &mut dyn FnMut(StatusCode),
    back: Option<Back>,
) -> Result<Response<Bytes>, NetError> {
    let done = conn
        .drive(|sender| read(sender.send_request(request), max_body, on_status))
        .await;
    let back = back.filter(|_| done.is_ok());
    let over = match back {
        Some(back) => back.put(conn),
        None => Some(conn),
    };
    if let Some(conn) = over {
        conn.close().await;
    }
    done
}

/// A codec's request the runtime can make: where it goes, and the request in origin form.
pub(crate) struct Ready(target::Target, Request<Full<Bytes>>);

/// `req` made ready to send, or `None` for one the runtime cannot make (a URL, header name or
/// value it refuses), which is [`HttpFailure::NotSent`] before anything is charged or opened.
pub(crate) fn ready(req: &HttpRequest) -> Option<Ready> {
    let (to, request) = prepare(to_hyper(req)?).ok()?;
    Some(Ready(to, request))
}

/// Where a codec's request goes, or `None` for a URL the runtime refuses.
pub(crate) fn target_of(req: &HttpRequest) -> Option<target::Target> {
    let uri = target::parse(req.url.as_str()).ok()?;
    target::target(&uri, "http", "https").ok()
}

/// A codec's request as hyper's, or `None` for a URL, header name or value hyper refuses.
fn to_hyper(req: &HttpRequest) -> Option<Request<Bytes>> {
    let method = match req.method {
        HttpMethod::Get => Method::GET,
        HttpMethod::Post => Method::POST,
        HttpMethod::Put => Method::PUT,
        HttpMethod::Delete => Method::DELETE,
    };
    let mut builder = Request::builder().method(method).uri(req.url.as_str());
    for header in &req.headers {
        let name = HeaderName::from_bytes(header.name.as_bytes()).ok()?;
        let value = HeaderValue::from_str(&header.value).ok()?;
        builder = builder.header(name, value);
    }
    builder.body(Bytes::copy_from_slice(req.body.bytes())).ok()
}

/// Where `request` goes, and the request in origin form with its Host header. A POST or PUT with no
/// body says so with `Content-Length: 0`, unless the caller set a length: hyper sends none, and some
/// servers refuse such a request without one (RFC 9110 section 8.6).
fn prepare(request: Request<Bytes>) -> Result<(target::Target, Request<Full<Bytes>>), NetError> {
    let (mut parts, body) = request.into_parts();
    let to = target::target(&parts.uri, "http", "https")?;
    if !parts.headers.contains_key(HOST) {
        parts.headers.insert(HOST, host_header(&parts.uri)?);
    }
    let sends_content = parts.method == Method::POST || parts.method == Method::PUT;
    if sends_content && body.is_empty() && !parts.headers.contains_key(CONTENT_LENGTH) {
        let none = HeaderValue::from_static("0");
        parts.headers.insert(CONTENT_LENGTH, none);
    }
    let path = parts.uri.path_and_query().map_or("/", |p| p.as_str());
    parts.uri = target::parse(path)?;
    Ok((to, Request::from_parts(parts, Full::new(body))))
}

/// Sends `request` on the open `stream` and reads the whole response, at most `max_body`
/// bytes of body, telling `on_status` the status before the body is read.
async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(
    stream: Transport<S>,
    request: Request<Full<Bytes>>,
    max_body: usize,
    on_status: &mut dyn FnMut(StatusCode),
) -> Result<Response<Bytes>, NetError> {
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(http_error)?;
    let exchange = async move { read(sender.send_request(request), max_body, on_status).await };
    // The connection runs beside the exchange and ends once the exchange drops its sender.
    let (result, _) = tokio::join!(exchange, connection);
    result
}

/// Reads the whole of `response`, at most `max_body` bytes of body, telling `on_status` the status
/// before the body is read.
async fn read(
    response: impl Future<Output = hyper::Result<Response<Incoming>>>,
    max_body: usize,
    on_status: &mut dyn FnMut(StatusCode),
) -> Result<Response<Bytes>, NetError> {
    let (parts, body) = response.await.map_err(http_error)?.into_parts();
    on_status(parts.status);
    let body = Limited::new(body, max_body);
    let body = body.collect().await.map_err(body_error)?.to_bytes();
    Ok(Response::from_parts(parts, body))
}

/// A caller that does not need the status before the body.
fn ignore_status(_: StatusCode) {}

const BAD_HOST: &str = "the host is not a valid Host header";

/// `host[:port]` as the URL wrote it, without user information.
pub(crate) fn host_header(uri: &Uri) -> Result<HeaderValue, NetError> {
    let host = uri.host().unwrap_or_default();
    let value = match uri.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    HeaderValue::try_from(value).map_err(|_| NetError::protocol(Step::Url, BAD_HOST))
}

/// A body read failure: over the caller's limit, or hyper's own error.
fn body_error(e: Box<dyn std::error::Error + Send + Sync>) -> NetError {
    if e.is::<LengthLimitError>() {
        NetError::protocol(Step::Http, OVER_LIMIT)
    } else {
        NetError::new(Step::Http, Cause::Detail(e.to_string()))
    }
}

const OVER_LIMIT: &str = "the response body is over the caller's limit";

fn http_error(e: hyper::Error) -> NetError {
    NetError::new(Step::Http, Cause::Detail(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_host_header_keeps_the_port_and_brackets_but_not_user_information() {
        let header = |url: &str| host_header(&url.parse().unwrap()).unwrap();
        assert_eq!(header("http://u:p@api.test:8080/x"), "api.test:8080");
        assert_eq!(header("http://api.test/x"), "api.test");
        assert_eq!(header("http://[::1]:9/"), "[::1]:9");
    }

    fn request(method: HttpMethod, url: &str, name: &'static str, value: &str) -> HttpRequest {
        HttpRequest {
            method,
            url: fbc_core::WireUrl::plain(url),
            headers: vec![fbc_core::Header {
                name,
                value: value.into(),
                redact: false,
            }],
            body: fbc_core::WireSlice::plain(b"x".to_vec()),
        }
    }

    #[test]
    fn a_codecs_request_keeps_its_method_headers_and_body_and_a_bad_one_is_refused() {
        let methods = [
            (HttpMethod::Get, Method::GET),
            (HttpMethod::Post, Method::POST),
            (HttpMethod::Put, Method::PUT),
            (HttpMethod::Delete, Method::DELETE),
        ];
        for (ours, theirs) in methods {
            let req = to_hyper(&request(ours, "http://a.test/p?q=1", "x-k", "v")).unwrap();
            assert_eq!(req.method(), theirs);
            assert_eq!(req.uri(), "http://a.test/p?q=1");
            assert_eq!(req.headers()["x-k"], "v");
            assert_eq!(req.body().as_ref(), b"x");
        }
        assert!(to_hyper(&request(HttpMethod::Get, "http://a.test/", "bad name", "v")).is_none());
        assert!(to_hyper(&request(HttpMethod::Get, "http://a.test/", "x-k", "a\nb")).is_none());
        assert!(to_hyper(&request(HttpMethod::Get, "http://a test/", "x-k", "v")).is_none());
    }

    #[test]
    fn a_request_the_runtime_cannot_make_is_never_ready() {
        let bad = request(HttpMethod::Get, "http://a.test/", "bad name", "v");
        let relative = request(HttpMethod::Get, "/only/a/path", "x-k", "v");
        for req in [bad, relative] {
            assert!(ready(&req).is_none());
        }
        assert!(ready(&request(HttpMethod::Get, "http://a.test/", "x-k", "v")).is_some());
    }
}
