//! Whether the owner's size fits, and which would (decision 0200 item 6): arithmetic on the market's own
//! numbers. Nothing here changes a size.

use fbc_core::{InstrumentSpec, Lots, Ticks};
use fbc_venue_grvt::exec::probe_fence;
use rust_decimal::Decimal;

/// How far the price may move against a position before it is closed, in basis points.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Room {
    /// The fall the owner states.
    pub fall_bps: u32,
    /// How far through the touch the closing order is priced.
    pub through_bps: u32,
}

/// What `lots` are worth at `px` once the price has fallen and the closing order is priced through it.
pub fn worth_after(spec: &InstrumentSpec, lots: Lots, px: Ticks, room: Room) -> Option<Decimal> {
    let left = |bps: u32| (Decimal::from(10_000) - Decimal::from(bps)) / Decimal::from(10_000);
    let px = spec.price_grid.px_of(px)?.to_decimal()?;
    Decimal::from(lots.get())
        .checked_mul(spec.size_step.get())?
        .checked_mul(px)?
        .checked_mul(left(room.fall_bps))?
        .checked_mul(left(room.through_bps))
}

/// The smallest order value GRVT accepts on the market.
fn least_value(spec: &InstrumentSpec) -> Option<Decimal> {
    Decimal::try_from_i128_with_scale(spec.min_notional?.nanos, 9).ok()
}

const NO_LEAST: &str = "the market states no smallest order value";

/// Whether a buy of `lots` at `px` is within the fence and its position could still be closed; why not,
/// without a number.
pub fn fits(spec: &InstrumentSpec, lots: Lots, px: Ticks, room: Room) -> Result<(), &'static str> {
    let fence = probe_fence(spec, px).ok_or(NO_LEAST)?;
    let least = least_value(spec).ok_or(NO_LEAST)?;
    if lots < spec.min_size {
        return Err("it is under the market's smallest order");
    }
    if lots > fence || spec.max_order_size.is_some_and(|most| lots > most) {
        return Err("it is past the fence of twice GRVT's smallest order value");
    }
    match worth_after(spec, lots, px, room) {
        Some(worth) if worth >= least => Ok(()),
        _ => Err(
            "after the fall and the closing order's distance it is worth less than GRVT's smallest \
             order value, so its position could not be closed",
        ),
    }
}

/// The smallest and largest size that fit at every price from `low` to `high`; none when no size does.
pub fn that_fit(
    spec: &InstrumentSpec,
    low: Ticks,
    high: Ticks,
    room: Room,
) -> Option<(Lots, Lots)> {
    let most = probe_fence(spec, high)?;
    let most = spec.max_order_size.map_or(most, |max| most.min(max));
    let one = worth_after(spec, Lots::new(1)?, low, room)?;
    let steps = least_value(spec)?.checked_div(one)?.ceil();
    let mut least = Lots::new(i64::try_from(steps).ok()?)?.max(spec.min_size);
    // The quotient is rounded, so the check itself has the last word.
    if fits(spec, least, low, room).is_err() {
        least = least.checked_add(Lots::new(1)?)?;
    }
    let both = |lots| fits(spec, lots, low, room).is_ok() && fits(spec, lots, high, room).is_ok();
    (least <= most && both(least) && both(most)).then_some((least, most))
}
