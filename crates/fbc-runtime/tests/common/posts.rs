//! The venue's HTTP end for order-entry requests (FBC-4nfb, decision 0181): an HTTP/1.1 server,
//! plain or behind TLS, that tells the test what became of each connection it accepted, the whole
//! requests one brought or that one closed and how many bytes of another had come by then, and
//! answers only what the test answers, keeping the connection open after an answer when the test
//! says (FBC-yfc7).

use std::net::SocketAddr;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

use super::listen;
use super::tls::TlsServer;

/// What became of one accepted connection.
pub enum Came {
    /// A whole request, waiting for the test.
    Post(Post),
    /// The client closed the connection with no whole request: the bytes of one that had come, of
    /// the application's data behind TLS.
    Closed(usize),
}

/// One request the server read: answer it, hold it unanswered, or drop it, which closes the
/// connection without an answer.
pub struct Post {
    /// The connection it came on, counted from 0 in the order they were accepted.
    pub conn: usize,
    /// The request line's method and target.
    pub line: String,
    /// The header lines as sent.
    #[allow(dead_code)]
    pub headers: String,
    pub body: String,
    reply: oneshot::Sender<(String, Then)>,
}

/// What the server does with a connection once it has answered.
enum Then {
    /// Closes it, saying once the client has closed it too.
    Close(oneshot::Sender<()>),
    /// Keeps it for another request, until this is dropped.
    Keep(oneshot::Receiver<()>),
}

/// A connection the server keeps open: dropped, the server closes it once no request is on it.
pub struct Open(#[allow(dead_code)] oneshot::Sender<()>);

impl Post {
    /// Answers 200 with `body`.
    pub fn answer(self, body: &str) {
        self.answer_as("200 OK", "", body);
    }

    /// Answers 200 with `body`, and returns once the client has closed the connection, done with
    /// the answer.
    pub async fn answer_taken(self, body: &str) {
        let _ = self.replies("200 OK", "", body).await;
    }

    /// Answers `status` with the header lines `headers`, each ended by a CRLF, and `body`.
    pub fn answer_as(self, status: &str, headers: &str, body: &str) {
        drop(self.replies(status, headers, body));
    }

    /// Answers 200 with `body`, and keeps the connection open for another request.
    pub fn answer_open(self, body: &str) -> Open {
        let (open, kept) = oneshot::channel();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let _ = self.reply.send((reply, Then::Keep(kept)));
        Open(open)
    }

    /// [`Post::answer_as`], and what comes once the client has closed the connection after it.
    fn replies(self, status: &str, headers: &str, body: &str) -> oneshot::Receiver<()> {
        let length = body.len();
        let (done, closed) = oneshot::channel();
        let reply = format!(
            "HTTP/1.1 {status}\r\n{headers}Content-Length: {length}\r\nConnection: close\r\n\r\n\
             {body}"
        );
        let _ = self.reply.send((reply, Then::Close(done)));
        closed
    }
}

/// The server: what became of each connection, in the order it was known.
pub struct Posts {
    pub addr: SocketAddr,
    came: mpsc::UnboundedReceiver<Came>,
}

impl Posts {
    pub async fn start() -> Posts {
        Posts::run(None).await
    }

    /// The same server behind TLS.
    pub async fn start_tls(tls: TlsServer) -> Posts {
        Posts::run(Some(tls)).await
    }

    async fn run(tls: Option<TlsServer>) -> Posts {
        let (listener, addr) = listen().await;
        let (tx, came) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            for conn in 0.. {
                let (stream, _) = listener.accept().await.unwrap();
                stream.set_nodelay(true).unwrap();
                let (tx, tls) = (tx.clone(), tls.clone());
                tokio::spawn(async move {
                    match tls {
                        None => serve(conn, stream, tx).await,
                        Some(tls) => {
                            if let Some(stream) = tls.accept(stream).await {
                                serve(conn, stream, tx).await;
                            }
                        }
                    }
                });
            }
        });
        Posts { addr, came }
    }

    /// What became of the next connection.
    pub async fn next(&mut self) -> Came {
        self.came.recv().await.unwrap()
    }

    /// The next connection's request.
    pub async fn post(&mut self) -> Post {
        match self.next().await {
            Came::Post(post) => post,
            Came::Closed(after) => panic!("closed after {after} bytes"),
        }
    }

    /// Whether nothing more has come of any connection.
    pub fn quiet(&mut self) -> bool {
        self.came.try_recv().is_err()
    }
}

async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    conn: usize,
    mut stream: S,
    came: mpsc::UnboundedSender<Came>,
) {
    // Held while no request is on the connection: gone, the server closes it.
    let mut kept: Option<oneshot::Receiver<()>> = None;
    loop {
        let mut seen = Vec::new();
        let (line, headers, body) = loop {
            if let Some(request) = whole(&seen) {
                break request;
            }
            let mut chunk = [0u8; 4096];
            let read = tokio::select! {
                biased;
                read = stream.read(&mut chunk) => read,
                _ = async { kept.as_mut().unwrap().await }, if kept.is_some() && seen.is_empty() => {
                    let _ = stream.shutdown().await;
                    return;
                }
            };
            match read {
                Ok(n) if n > 0 => seen.extend_from_slice(&chunk[..n]),
                _ => {
                    let _ = came.send(Came::Closed(seen.len()));
                    return;
                }
            }
        };
        let (reply, answer) = oneshot::channel();
        let post = Post {
            conn,
            line,
            headers,
            body,
            reply,
        };
        let _ = came.send(Came::Post(post));
        let Ok((response, then)) = answer.await else {
            return;
        };
        let _ = stream.write_all(response.as_bytes()).await;
        match then {
            Then::Close(done) => {
                let _ = stream.shutdown().await;
                while stream.read(&mut [0u8; 64]).await.is_ok_and(|n| n > 0) {}
                let _ = done.send(());
                return;
            }
            Then::Keep(open) => kept = Some(open),
        }
    }
}

/// The request line's method and target, the header lines and the body of the request `seen` holds, once whole.
fn whole(seen: &[u8]) -> Option<(String, String, String)> {
    let text = std::str::from_utf8(seen).unwrap();
    let (head, body) = text.split_once("\r\n\r\n")?;
    let length = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        let named = name.eq_ignore_ascii_case("content-length");
        named.then(|| value.trim().parse::<usize>().unwrap())
    });
    let (first, headers) = head.split_once("\r\n")?;
    let line = first.rsplit_once(' ')?.0;
    let whole = body.len() == length.unwrap_or(0);
    whole.then(|| (line.to_owned(), headers.to_owned(), body.to_owned()))
}
