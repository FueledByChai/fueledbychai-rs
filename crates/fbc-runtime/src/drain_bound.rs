//! The bound on an order-entry session's drain (FBC-s3p2, decision 0169 items 1 and 4).
//!
//! A consumer that audits its account once it has stopped order entry asks the session to drain
//! then stop ([`ExecControl::drain_then_stop`](crate::ExecControl::drain_then_stop)): the session
//! hands on what each connection gives without waiting, then ends every epoch as at a stop. The
//! consumer's [`DrainBound`] bounds that drain, from its beginning, on the runtime's clock; once
//! it has passed, nothing more is read or taken, and the drain is counted cut. The bound is the
//! consumer's, given where it asks, with no default in code (0009).

use std::fmt;
use std::time::Duration;

/// The consumer's drain bound: the longest a session's drain may read before it ends.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct DrainBound {
    after: Duration,
}

/// Why a [`DrainBound`] was refused.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum DrainBoundError {
    /// A zero bound would end every drain before its first read.
    Zero,
}

impl fmt::Display for DrainBoundError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            DrainBoundError::Zero => "the drain bound is zero",
        })
    }
}

impl std::error::Error for DrainBoundError {}

impl DrainBound {
    /// A drain that has read for `after` reads nothing more. A bound past the end of the clock
    /// never passes.
    pub fn new(after: Duration) -> Result<DrainBound, DrainBoundError> {
        if after.is_zero() {
            return Err(DrainBoundError::Zero);
        }
        Ok(DrainBound { after })
    }

    /// The bound, from the drain's beginning (decision 0169 item 4).
    pub fn after(&self) -> Duration {
        self.after
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_drain_bound_refuses_zero_and_takes_the_end_of_the_clock() {
        let zero = DrainBound::new(Duration::ZERO);
        assert_eq!(zero, Err(DrainBoundError::Zero));
        assert_eq!(DrainBoundError::Zero.to_string(), "the drain bound is zero");
        let never = DrainBound::new(Duration::MAX).unwrap();
        assert_eq!(never.after(), Duration::MAX);
        let second = DrainBound::new(Duration::from_secs(1)).unwrap();
        assert_eq!(second.after(), Duration::from_secs(1));
    }
}
