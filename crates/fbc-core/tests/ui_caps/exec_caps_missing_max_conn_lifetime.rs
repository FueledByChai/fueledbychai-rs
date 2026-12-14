use fbc_core::{ExecCaps, FillCaps, OrderCaps};

// An exec block states how long the venue keeps an order-entry connection, `None` where it states
// no limit: one without the lifetime does not compile (decisions 0003, 0015, 0160).
fn exec(order: OrderCaps, fills: FillCaps) -> ExecCaps {
    ExecCaps { order, fills }
}

fn main() {
    let _ = exec;
}
