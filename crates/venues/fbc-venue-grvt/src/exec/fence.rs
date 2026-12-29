//! The fence of [`MODE_PRODUCTION_PROBE`](crate::MODE_PRODUCTION_PROBE) (decision 0200 item 2). Under it a
//! place is sent only when it is one of two:
//!
//! - a buy, post-only good-till-time or IOC, no larger than [`probe_fence`]. One that is reduce-only is
//!   held to it like any other;
//! - a reduce-only IOC sell, of any size, which can only close a long position. Its limit is the least it
//!   can receive, so it bounds nothing.

use fbc_core::{InstrumentSpec, Lots, NewOrder, Side, Ticks, Tif};
use rust_decimal::Decimal;

/// The largest buy of `spec` at the limit price `px`: the smallest whole number of size steps worth at
/// least twice the instrument's `min_notional` at that price, or its `min_size` where that is larger. None
/// where the instrument states no `min_notional`, where the price is not above zero, or where the values
/// are past what a `Decimal` holds.
///
/// The size, the value and the step are GRVT's. The one number of ours is the two: it leaves room to
/// close the position at a lower price.
pub fn probe_fence(spec: &InstrumentSpec, px: Ticks) -> Option<Lots> {
    let twice = Decimal::try_from_i128_with_scale(spec.min_notional?.nanos, 9).ok()?;
    let twice = exact_product(twice, Decimal::TWO)?;
    let px = spec.price_grid.px_of(px)?.to_decimal()?;
    if px <= Decimal::ZERO {
        return None;
    }
    // What one step is worth.
    let worth = exact_product(px, spec.size_step.get())?;
    // The quotient is rounded, so the count is settled by the products.
    let mut steps = twice.checked_div(worth)?.ceil();
    while exact_product(worth, steps)? < twice {
        steps += Decimal::ONE;
    }
    while exact_product(worth, steps - Decimal::ONE)? >= twice {
        steps -= Decimal::ONE;
    }
    let steps = Lots::new(i64::try_from(steps).ok()?)?;
    Some(steps.max(spec.min_size))
}

/// `a` times `b`, or none where it would be rounded.
fn exact_product(a: Decimal, b: Decimal) -> Option<Decimal> {
    let (a, b) = (a.normalize(), b.normalize());
    let product = a.checked_mul(b)?;
    (product.is_zero() || product.scale() == a.scale() + b.scale()).then_some(product)
}

/// Whether the fence lets `new` out, a limit order at `px`.
pub(super) fn admits(new: &NewOrder, px: Ticks, spec: &InstrumentSpec) -> bool {
    let ioc = new.tif == Tif::Ioc && !new.post_only;
    let rests = new.tif == Tif::Gtc && new.post_only;
    match new.side {
        Side::Buy => (ioc || rests) && probe_fence(spec, px).is_some_and(|most| new.qty <= most),
        Side::Sell => ioc && new.reduce_only,
    }
}
