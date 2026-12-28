//! What the stub's HTTP endpoint answers (decision 0047, augmenting 0025): rules tried in the
//! order they were added, each a method and a [`PathPattern`] with a fixed [`HttpReply`] or one
//! a function computes from the [`HttpRequest`]. 0025's fixed replies by path are rules too:
//! an [`HttpRoutes`] map becomes one exact-path rule per entry, answering any method. A login's
//! rule ([`HttpRouter::login`], decision 0195) answers with headers too, or never, and is counted
//! apart from the rest.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fbc_runtime::http::Method;
use tokio::sync::oneshot;

use crate::server::lock;

/// A fixed HTTP response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpReply {
    pub status: u16,
    pub body: Vec<u8>,
}

/// Fixed responses by request path (the target without its query), whatever the method.
pub type HttpRoutes = BTreeMap<String, HttpReply>;

/// A request as the stub read it, handed to a rule's function.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: Method,
    /// The target's path, as sent (not percent-decoded).
    pub path: String,
    /// The target's query, without its `?`, if it had one.
    pub query: Option<String>,
    /// Each header's name and value, in the order sent.
    pub headers: Vec<(String, String)>,
    /// The body, exactly its Content-Length.
    pub body: Vec<u8>,
    /// The variable segments the matching pattern captured, by name, in path order.
    pub params: Vec<(String, String)>,
}

impl HttpRequest {
    /// The segment the matching template captured as `{name}`.
    pub fn param(&self, name: &str) -> Option<&str> {
        let found = self.params.iter().find(|(k, _)| k == name);
        found.map(|(_, v)| v.as_str())
    }

    /// The first header named `name`, ignoring case.
    pub fn header(&self, name: &str) -> Option<&str> {
        let found = self
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name));
        found.map(|(_, v)| v.as_str())
    }
}

/// How the stub takes a login (decision 0195), one before each of a session's openings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StubLogin {
    /// Answered 200 with an empty body and these headers, by name and value: where a venue gives
    /// what the opening handshake carries.
    Answers(Vec<(String, String)>),
    /// Answered 200 with this body and these headers: where a venue says in the body, too, that
    /// the login succeeded.
    AnswersBody {
        body: Vec<u8>,
        headers: Vec<(String, String)>,
    },
    /// Refused with this status and body, and these headers: a redirect's `Location`, say.
    Refuses {
        reply: HttpReply,
        headers: Vec<(String, String)>,
    },
    /// Never answered: the connection is held until the client closes it.
    Never,
}

/// What a rule gives a request: a response, its headers beside the stub's own, or `None` to hold
/// the connection unanswered.
pub(crate) type Given = Option<(HttpReply, Vec<(String, String)>)>;

/// Why a path template was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PatternError {
    /// It does not start with `/`.
    NotAbsolute,
    /// A segment holds a brace but is not exactly `{name}` with a name.
    Segment(String),
    /// A variable's name appears twice.
    Repeated(String),
}

impl fmt::Display for PatternError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PatternError::NotAbsolute => f.write_str("a path template starts with /"),
            PatternError::Segment(s) => {
                write!(f, "segment {s} is neither literal nor one {{name}}")
            }
            PatternError::Repeated(name) => write!(f, "variable {name} is named twice"),
        }
    }
}

impl std::error::Error for PatternError {}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Segment {
    Literal(String),
    Variable(String),
}

/// Which request paths a rule answers. Paths are compared as sent, never percent-decoded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathPattern(Kind);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Kind {
    Prefix(String),
    /// Whole paths of these segments.
    Template(Vec<Segment>),
}

impl PathPattern {
    /// The path itself, or anything below it: a prefix ending in `/` matches every path that
    /// starts with it; any other prefix matches itself and every path continuing it with `/`
    /// (`/orders` matches `/orders` and `/orders/9`, never `/ordersx`).
    pub fn prefix(prefix: impl Into<String>) -> PathPattern {
        PathPattern(Kind::Prefix(prefix.into()))
    }

    /// Exactly `path`, captured nothing: a template of literal segments.
    pub fn exact(path: &str) -> PathPattern {
        let literal = |s: &str| Segment::Literal(s.to_owned());
        PathPattern(Kind::Template(path.split('/').map(literal).collect()))
    }

    /// A path with variable segments, e.g. `/orders/by-client/{client_id}`: whole paths of its
    /// segments, a `{name}` segment matching any one non-empty segment and capturing it under
    /// that name.
    pub fn template(template: &str) -> Result<PathPattern, PatternError> {
        if !template.starts_with('/') {
            return Err(PatternError::NotAbsolute);
        }
        let mut segments = Vec::new();
        for s in template.split('/') {
            if !s.contains(['{', '}']) {
                segments.push(Segment::Literal(s.to_owned()));
                continue;
            }
            let name = s.strip_prefix('{').and_then(|s| s.strip_suffix('}'));
            let name = name.filter(|n| !n.is_empty() && !n.contains(['{', '}']));
            let name = name.ok_or_else(|| PatternError::Segment(s.to_owned()))?;
            let seen = |seg: &Segment| *seg == Segment::Variable(name.to_owned());
            if segments.iter().any(seen) {
                return Err(PatternError::Repeated(name.to_owned()));
            }
            segments.push(Segment::Variable(name.to_owned()));
        }
        Ok(PathPattern(Kind::Template(segments)))
    }

    /// The variables `path` binds, by name in path order, if it matches.
    pub fn matches(&self, path: &str) -> Option<Vec<(String, String)>> {
        match &self.0 {
            Kind::Prefix(prefix) => {
                let rest = path.strip_prefix(prefix.as_str())?;
                let boundary = prefix.ends_with('/') || rest.is_empty() || rest.starts_with('/');
                boundary.then(Vec::new)
            }
            Kind::Template(segments) => {
                let parts: Vec<&str> = path.split('/').collect();
                if parts.len() != segments.len() {
                    return None;
                }
                let mut params = Vec::new();
                for (segment, part) in segments.iter().zip(parts) {
                    match segment {
                        Segment::Literal(literal) if literal == part => {}
                        Segment::Variable(name) if !part.is_empty() => {
                            params.push((name.clone(), part.to_owned()));
                        }
                        _ => return None,
                    }
                }
                Some(params)
            }
        }
    }
}

type ReplyFn = dyn Fn(&HttpRequest) -> HttpReply + Send + Sync;
type LoginFn = dyn Fn(&HttpRequest) -> StubLogin + Send + Sync;

enum Answer {
    Fixed(HttpReply),
    Computed(Arc<ReplyFn>),
    Login(Arc<LoginFn>),
}

struct Rule {
    /// `None` answers any method (0025's fixed routes).
    method: Option<Method>,
    pattern: PathPattern,
    answer: Answer,
}

/// The answer to a request taken from the rules ([`HttpRouter::taking`]), given once it is known:
/// the response, or `None`, or the sender dropped, to withhold it.
pub(crate) struct Later {
    pub(crate) reply: oneshot::Receiver<Option<HttpReply>>,
    /// Told once the client has closed the connection: after it read the response, or, for one
    /// withheld, after it gave up on it.
    pub(crate) closed: oneshot::Sender<()>,
    /// What the request is, as a breach names its exchange ([`Exchanges::open`]).
    pub(crate) what: String,
    /// The connection epoch the request counts under should its answer be withheld
    /// ([`Exchanges::withheld`]): the order-entry checks' count of the session's epochs that had
    /// ended when the stub took it.
    pub(crate) epoch: usize,
}

/// What an exchange is until its request is read.
const UNREAD: &str = "a request on a connection the stub accepted, not yet read whole";

/// The HTTP exchanges the stub has accepted and not finished: each from its connection's accept
/// until the client has closed the connection after reading the response, or until the answer
/// to come is withheld, and from then on counted withheld, under the connection epoch its request
/// counts under, until the client closes the connection. The order-entry checks over HTTP move the
/// clock only once none is open and the session holds no request of its current epoch in flight
/// but those withheld under that epoch (decision 0188); nothing else reads them.
#[derive(Clone, Default)]
pub(crate) struct Exchanges(Arc<Mutex<Open>>);

/// The open exchanges, by the order accepted, each with what it is, and how many withheld ones
/// the client has not closed yet, by the connection epoch each counts under.
#[derive(Default)]
struct Open {
    next: u64,
    what: BTreeMap<u64, String>,
    withheld: BTreeMap<usize, usize>,
}

impl Exchanges {
    /// An exchange the stub has just accepted the connection of, open until dropped.
    fn accepted(&self) -> Exchange {
        let mut open = lock(&self.0);
        let id = open.next;
        open.next += 1;
        open.what.insert(id, UNREAD.to_owned());
        Exchange {
            exchanges: self.clone(),
            id,
        }
    }

    /// What each open exchange is, in the order accepted.
    pub(crate) fn open(&self) -> Vec<String> {
        lock(&self.0).what.values().cloned().collect()
    }

    /// How many exchanges whose answer is withheld under connection epoch `epoch` the client has
    /// not closed yet.
    pub(crate) fn withheld(&self, epoch: usize) -> usize {
        lock(&self.0).withheld.get(&epoch).copied().unwrap_or(0)
    }
}

/// An HTTP exchange the stub accepted, open until dropped.
pub(crate) struct Exchange {
    exchanges: Exchanges,
    id: u64,
}

impl Exchange {
    /// Says what the exchange is, once its request is read.
    pub(crate) fn is(&self, what: String) {
        lock(&self.exchanges.0).what.insert(self.id, what);
    }

    /// The exchange's answer is withheld: it is no longer open, nothing being on its way, and
    /// counted withheld under connection epoch `epoch`, in the same step, until the [`Withheld`]
    /// given is dropped, as the client closes the connection.
    pub(crate) fn withhold(self, epoch: usize) -> Withheld {
        let exchanges = self.exchanges.clone();
        {
            let mut open = lock(&exchanges.0);
            open.what.remove(&self.id);
            *open.withheld.entry(epoch).or_default() += 1;
        }
        Withheld(exchanges, epoch)
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        lock(&self.exchanges.0).what.remove(&self.id);
    }
}

/// An exchange whose answer is withheld, counted under its connection epoch until dropped.
pub(crate) struct Withheld(Exchanges, usize);

impl Drop for Withheld {
    fn drop(&mut self) {
        *lock(&(self.0).0).withheld.entry(self.1).or_default() -= 1;
    }
}

type TakeFn = dyn Fn(&HttpRequest) -> Option<Later> + Send + Sync;

/// The stub's HTTP rules, tried in the order they were added; the first whose method and
/// pattern match answers. A request no rule matches is answered 404 with an empty body, and one
/// the stub cannot read 400.
#[derive(Default)]
pub struct HttpRouter {
    rules: Vec<Rule>,
    /// What takes a request before the rules are tried, answering it later: the order-entry
    /// checks' requests carried over HTTP (`suite/carried.rs`).
    take: Option<Arc<TakeFn>>,
    /// The exchanges of the stub serving it that are open.
    exchanges: Exchanges,
    /// How many requests it answered that are no login ([`HttpRouter::routed`]).
    routed: Arc<AtomicUsize>,
}

impl HttpRouter {
    pub fn new() -> HttpRouter {
        HttpRouter::default()
    }

    /// Answers `method` on paths `pattern` matches with `reply`.
    pub fn route(self, method: Method, pattern: PathPattern, reply: HttpReply) -> HttpRouter {
        self.rule(Some(method), pattern, Answer::Fixed(reply))
    }

    /// Answers `method` on paths `pattern` matches with what `reply` computes from the request.
    /// A panic in `reply` drops the connection unanswered, so the client sees the failure.
    pub fn route_fn(
        self,
        method: Method,
        pattern: PathPattern,
        reply: impl Fn(&HttpRequest) -> HttpReply + Send + Sync + 'static,
    ) -> HttpRouter {
        self.rule(Some(method), pattern, Answer::Computed(Arc::new(reply)))
    }

    /// Takes a login, `method` on paths `pattern` matches, as `login` says for each request: a
    /// fresh value a login, a refusal, or no answer.
    pub fn login(
        self,
        method: Method,
        pattern: PathPattern,
        login: impl Fn(&HttpRequest) -> StubLogin + Send + Sync + 'static,
    ) -> HttpRouter {
        self.rule(Some(method), pattern, Answer::Login(Arc::new(login)))
    }

    /// This router, handing each request to `take` first: a request it takes is answered when
    /// the answer it gives comes, and any other by the rules.
    pub(crate) fn taking(
        self,
        take: impl Fn(&HttpRequest) -> Option<Later> + Send + Sync + 'static,
    ) -> HttpRouter {
        HttpRouter {
            take: Some(Arc::new(take)),
            ..self
        }
    }

    /// The answer to come to `request`, when it is taken from the rules.
    pub(crate) fn take(&self, request: &HttpRequest) -> Option<Later> {
        self.take.as_ref().and_then(|take| take(request))
    }

    /// An exchange the stub serving it has just accepted the connection of, open until dropped.
    pub(crate) fn exchange(&self) -> Exchange {
        self.exchanges.accepted()
    }

    /// The exchanges of the stub serving it that are open.
    pub(crate) fn exchanges(&self) -> Exchanges {
        self.exchanges.clone()
    }

    /// How many requests it has answered as the stub serves it, one no rule matches included, but
    /// for those a login's rule answered: a login comes before its opening, so in order with what
    /// the stub sends after it.
    pub(crate) fn routed(&self) -> Arc<AtomicUsize> {
        self.routed.clone()
    }

    fn rule(mut self, method: Option<Method>, pattern: PathPattern, answer: Answer) -> HttpRouter {
        let rule = Rule {
            method,
            pattern,
            answer,
        };
        self.rules.push(rule);
        self
    }

    /// What `request` is given, its `params` filled from the rule that matched.
    pub(crate) fn answer(&self, mut request: HttpRequest) -> Given {
        for rule in &self.rules {
            let method = rule.method.as_ref().is_none_or(|m| *m == request.method);
            let Some(params) = method
                .then(|| rule.pattern.matches(&request.path))
                .flatten()
            else {
                continue;
            };
            request.params = params;
            let reply = match &rule.answer {
                Answer::Fixed(reply) => reply.clone(),
                Answer::Computed(reply) => reply(&request),
                Answer::Login(login) => {
                    return match login(&request) {
                        StubLogin::Answers(headers) => Some((empty(200), headers)),
                        StubLogin::AnswersBody { body, headers } => {
                            Some((HttpReply { status: 200, body }, headers))
                        }
                        StubLogin::Refuses { reply, headers } => Some((reply, headers)),
                        StubLogin::Never => None,
                    };
                }
            };
            self.routed.fetch_add(1, Ordering::SeqCst);
            return Some((reply, Vec::new()));
        }
        self.routed.fetch_add(1, Ordering::SeqCst);
        Some((empty(404), Vec::new()))
    }
}

fn empty(status: u16) -> HttpReply {
    HttpReply {
        status,
        body: Vec::new(),
    }
}

impl From<HttpRoutes> for HttpRouter {
    /// One exact-path rule per entry, answering any method, in path order.
    fn from(routes: HttpRoutes) -> HttpRouter {
        let fixed = |(path, reply): (String, HttpReply)| Rule {
            method: None,
            pattern: PathPattern::exact(&path),
            answer: Answer::Fixed(reply),
        };
        HttpRouter {
            rules: routes.into_iter().map(fixed).collect(),
            ..HttpRouter::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every request the router answers counts, one no rule matches included, but a login,
    /// answered or not.
    #[test]
    fn a_login_alone_is_not_counted_among_the_requests_answered() {
        let never = |_: &HttpRequest| StubLogin::Never;
        let read = |_: &HttpRequest| empty(200);
        let router = HttpRouter::new()
            .login(Method::POST, PathPattern::exact("/login"), never)
            .route_fn(Method::GET, PathPattern::exact("/read"), read);
        let ask = |method, path: &str| {
            let _ = router.answer(HttpRequest {
                method,
                path: path.into(),
                query: None,
                headers: Vec::new(),
                body: Vec::new(),
                params: Vec::new(),
            });
            router.routed().load(Ordering::SeqCst)
        };
        assert_eq!(ask(Method::POST, "/login"), 0);
        assert_eq!(ask(Method::GET, "/read"), 1);
        assert_eq!(ask(Method::GET, "/other"), 2);
    }
}
