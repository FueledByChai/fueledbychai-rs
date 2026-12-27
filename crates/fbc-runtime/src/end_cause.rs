//! Why an order-entry connection epoch ended ([`EndCause`], FBC-dmlw): what
//! [`ExecHandler::on_epoch_cause`](crate::ExecHandler::on_epoch_cause) is told, in types that show
//! no text a venue or the protocol library wrote.

use std::fmt;

use tokio_tungstenite::tungstenite::error::ProtocolError;

use crate::error::Cause;
use crate::session_core::WsError;

/// Why an order-entry connection epoch ended, as
/// [`ExecHandler::on_epoch_cause`](crate::ExecHandler::on_epoch_cause) is told it: one cause per
/// end, the first that ended the epoch, but that a stop or a drain ending it is told over what it
/// had heard, and a run's error or a dropped run over both.
///
/// Neither its `Debug` nor its `Display` holds a secret: a codec's reason is text of the codec's
/// own source, a connection's failure is an I/O error's kind or text of this crate's source, and a
/// close frame's reason, the venue's free text, shows by its length only ([`VenueClose`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EndCause {
    /// The codec asked to connect again ([`fbc_core::Effect::Reconnect`]), giving `reason`; on the
    /// order connection, one asked before the session read its drain call, and not made since,
    /// included (decision 0169 item 2). Another endpoint's epoch stays open behind such a one until
    /// the drain ends it, and is told [`EndCause::Drained`].
    Reconnect {
        /// What the codec gave, text of its own source.
        reason: &'static str,
    },
    /// The venue sent a close frame: its code and reason, `None` for one that carried neither.
    VenueClosed(Option<VenueClose>),
    /// The connection ended or failed as it was read, no close frame heard.
    Lost(Cause),
    /// A write on the connection failed.
    WriteFailed(Cause),
    /// A write did not complete within the consumer's write-stall window (decision 0036).
    WriteStalled,
    /// Nothing was heard within the consumer's silence window (decision 0160).
    Silence,
    /// The connection was let go before the venue's order-entry lifetime (decision 0160).
    Rotation,
    /// What the epoch owes before it places failed: its cancel-on-disconnect arm (decision 0058)
    /// or, behind a dead-man timer, which takes no arm, a timer's first refresh on it (decision
    /// 0182 item 4), rejected, unanswered by its deadline, or not sent, the codec or the rate
    /// limits refusing it.
    ArmFailed,
    /// The protection a dead-man timer was given on the epoch ended: no refresh of it was accepted
    /// in time (decision 0182 item 9). The venue cancels its market's orders, or, where the timer
    /// is the account's, all of them (decision 0196).
    DeadManLapsed,
    /// A resync did not end within the consumer's deadline: the epoch's own, or with `on_demand`
    /// one the consumer asked for (decision 0171 item 6).
    ResyncDeadline {
        /// Whether the consumer asked for the resync.
        on_demand: bool,
    },
    /// The rate limits had no room yet for what the codec's `on_open` or the epoch's resync asked
    /// to send.
    RateBudget,
    /// The consumer dropped the session's control, during a drain too (decision 0169 item 7).
    Stopped,
    /// The consumer asked the session to drain then stop, and the drain took what it found, or its
    /// bound cut it (decision 0169 item 6).
    Drained,
    /// The session's run ends in an error, which
    /// [`ExecSession::run`](crate::ExecSession::run) returns.
    Failed,
    /// The session's run, or the session, was dropped with the epoch open.
    RunDropped,
}

impl fmt::Display for EndCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            EndCause::Reconnect { reason } => {
                return write!(f, "the codec asked to connect again: {reason}");
            }
            EndCause::VenueClosed(None) => "the venue closed it, giving no code",
            EndCause::VenueClosed(Some(close)) => {
                return write!(f, "the venue closed it ({close})");
            }
            EndCause::Lost(cause) => return write!(f, "the connection was lost: {cause}"),
            EndCause::WriteFailed(cause) => return write!(f, "a write failed: {cause}"),
            EndCause::WriteStalled => "a write stalled",
            EndCause::Silence => "nothing was heard within the silence window",
            EndCause::Rotation => "the session let it go before the venue's connection lifetime",
            EndCause::ArmFailed => {
                "the cancel-on-disconnect arm or a first dead-man refresh failed"
            }
            EndCause::DeadManLapsed => "a dead-man timer's protection ended",
            EndCause::ResyncDeadline { on_demand: false } => {
                "its resync did not end within the deadline"
            }
            EndCause::ResyncDeadline { on_demand: true } => {
                "an on-demand resync did not end within the deadline"
            }
            EndCause::RateBudget => "the rate limits had no room for its first frames",
            EndCause::Stopped => "the session was stopped",
            EndCause::Drained => "the session drained, then stopped",
            EndCause::Failed => "the session's run ended in an error",
            EndCause::RunDropped => "the session's run was dropped",
        };
        f.write_str(text)
    }
}

/// A venue's close frame. Its `Debug` and `Display` show the code, and the reason by its length
/// only: the reason is free text of the venue's, which may quote what it was sent, a credential
/// included (decision 0041).
#[derive(Clone, PartialEq, Eq)]
pub struct VenueClose {
    code: u16,
    reason: String,
}

impl VenueClose {
    /// A close frame of `code` and `reason`: what the session builds from the one it read, and a
    /// consumer's test of its own handler from none.
    pub fn new(code: u16, reason: String) -> VenueClose {
        VenueClose { code, reason }
    }

    /// The frame's status code (RFC 6455 §7.4). One the RFC allows no endpoint to send comes as
    /// the WebSocket layer reads it, 1002 with a reason of its own.
    pub fn code(&self) -> u16 {
        self.code
    }

    /// The frame's reason as the venue wrote it, never logged or shown as it is: it may hold a
    /// credential. fbc-live's `shown` is what withholds one.
    pub fn raw_reason(&self) -> &str {
        &self.reason
    }
}

impl fmt::Debug for VenueClose {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VenueClose")
            .field("code", &self.code)
            .field("reason_bytes", &self.reason.len())
            .finish()
    }
}

impl fmt::Display for VenueClose {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.code, self.reason.len()) {
            (code, 0) => write!(f, "code {code}, no reason"),
            (code, bytes) => write!(f, "code {code}, a reason of {bytes} bytes not shown"),
        }
    }
}

/// Why a read that gave `read`, no message, ended the connection; `None` is a stream that gives
/// nothing more.
pub(crate) fn read_end(read: Option<&WsError>) -> Cause {
    read.map_or(Cause::Protocol("the WebSocket stream ended"), ws_cause)
}

/// The WebSocket layer's error as the runtime keeps it: an I/O error's kind, or text of this
/// source. Its own description is never kept, since some of them quote what was read or written.
pub(crate) fn ws_cause(error: &WsError) -> Cause {
    Cause::Protocol(match error {
        WsError::Io(error) => return Cause::Io(error.kind()),
        WsError::ConnectionClosed | WsError::AlreadyClosed => "the WebSocket was already closed",
        WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake) => {
            "the socket ended with no close frame"
        }
        WsError::Protocol(_) => "a WebSocket protocol violation",
        WsError::Capacity(_) => "a WebSocket message over the size limit",
        WsError::WriteBufferFull(_) => "the WebSocket write buffer is full",
        WsError::Utf8(_) => "a WebSocket text that is not UTF-8",
        WsError::Tls(_) => "a TLS error",
        _ => "a WebSocket error",
    })
}

#[cfg(test)]
mod tests {
    use std::io;

    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::error::{CapacityError, TlsError, UrlError};

    use super::*;

    const TOKEN: &str = "SYNTHETIC.session-token.end-cause";

    /// Every cause an end can be told, each `Lost` and `WriteFailed` one the runtime builds.
    fn every_cause() -> Vec<EndCause> {
        let close = VenueClose::new(1008, format!("token {TOKEN} expired"));
        vec![
            EndCause::Reconnect {
                reason: "the login was refused",
            },
            EndCause::VenueClosed(None),
            EndCause::VenueClosed(Some(close)),
            EndCause::Lost(Cause::Io(io::ErrorKind::ConnectionReset)),
            EndCause::WriteFailed(Cause::Protocol("the WebSocket was already closed")),
            EndCause::WriteStalled,
            EndCause::Silence,
            EndCause::Rotation,
            EndCause::ArmFailed,
            EndCause::DeadManLapsed,
            EndCause::ResyncDeadline { on_demand: false },
            EndCause::ResyncDeadline { on_demand: true },
            EndCause::RateBudget,
            EndCause::Stopped,
            EndCause::Drained,
            EndCause::Failed,
            EndCause::RunDropped,
        ]
    }

    #[test]
    fn every_cause_reads_as_a_sentence_of_its_own() {
        let shown: Vec<String> = every_cause().iter().map(EndCause::to_string).collect();
        assert_eq!(
            shown,
            [
                "the codec asked to connect again: the login was refused",
                "the venue closed it, giving no code",
                "the venue closed it (code 1008, a reason of 47 bytes not shown)",
                "the connection was lost: connection reset",
                "a write failed: the WebSocket was already closed",
                "a write stalled",
                "nothing was heard within the silence window",
                "the session let it go before the venue's connection lifetime",
                "the cancel-on-disconnect arm or a first dead-man refresh failed",
                "a dead-man timer's protection ended",
                "its resync did not end within the deadline",
                "an on-demand resync did not end within the deadline",
                "the rate limits had no room for its first frames",
                "the session was stopped",
                "the session drained, then stopped",
                "the session's run ended in an error",
                "the session's run was dropped",
            ]
        );
    }

    #[test]
    fn a_close_reason_is_read_by_name_alone_and_shown_nowhere() {
        let reason = format!("token {TOKEN} expired");
        let close = VenueClose::new(1008, reason.clone());
        assert_eq!((close.code(), close.raw_reason()), (1008, reason.as_str()));
        assert_eq!(
            format!("{close:?}"),
            "VenueClose { code: 1008, reason_bytes: 47 }"
        );
        let none = VenueClose::new(1000, String::new());
        assert_eq!(none.to_string(), "code 1000, no reason");
        for cause in every_cause() {
            for text in [
                format!("{cause:?}"),
                format!("{cause:#?}"),
                cause.to_string(),
            ] {
                assert!(!text.contains(TOKEN), "{text}");
                assert!(!text.contains("expired"), "{text}");
            }
        }
    }

    /// What tungstenite says of some errors quotes the peer's bytes or ours; what is kept of each
    /// is this source's text or an I/O error's kind.
    #[test]
    fn each_websocket_error_is_kept_as_fixed_words_or_an_io_kind() {
        let reset = || WsError::Io(io::Error::new(io::ErrorKind::ConnectionReset, TOKEN));
        let cases = [
            (reset(), Cause::Io(io::ErrorKind::ConnectionReset)),
            (
                WsError::ConnectionClosed,
                Cause::Protocol("the WebSocket was already closed"),
            ),
            (
                WsError::AlreadyClosed,
                Cause::Protocol("the WebSocket was already closed"),
            ),
            (
                WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake),
                Cause::Protocol("the socket ended with no close frame"),
            ),
            (
                WsError::Protocol(ProtocolError::InvalidOpcode(11)),
                Cause::Protocol("a WebSocket protocol violation"),
            ),
            (
                WsError::Capacity(CapacityError::TooManyHeaders),
                Cause::Protocol("a WebSocket message over the size limit"),
            ),
            (
                WsError::WriteBufferFull(Box::new(Message::text(TOKEN))),
                Cause::Protocol("the WebSocket write buffer is full"),
            ),
            (
                WsError::Utf8(TOKEN.to_owned()),
                Cause::Protocol("a WebSocket text that is not UTF-8"),
            ),
            (
                WsError::Url(UrlError::UnableToConnect(TOKEN.to_owned())),
                Cause::Protocol("a WebSocket error"),
            ),
            (WsError::AttackAttempt, Cause::Protocol("a WebSocket error")),
        ];
        for (error, kept) in cases {
            assert_eq!(ws_cause(&error), kept, "{error}");
            assert_eq!(read_end(Some(&error)), kept, "{error}");
        }
        assert_eq!(
            read_end(None),
            Cause::Protocol("the WebSocket stream ended")
        );
        // `TlsError` is not built without a TLS feature, which this workspace does not enable.
        let _: fn(TlsError) -> WsError = WsError::Tls;
    }
}
