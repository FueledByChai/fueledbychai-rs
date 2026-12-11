//! Waiting until the runtime has polled its I/O and time drivers, wherever on a current-thread
//! runtime the waiting task is polled (FBC-y0cj, decision 0100 items 2 and 4): for the shard
//! host's rounds and for an order-entry session's drain (FBC-0imh, decision 0169 item 3).
//!
//! A frame the kernel has delivered stays unseen until the runtime polls its I/O driver: tokio
//! holds the socket not readable until then. `tokio::task::yield_now` hands the task's waker to
//! the scheduler, which wakes it only after a driver poll, but the yield itself is over at the
//! task's next poll, whatever brought that about. `Runtime::block_on` polls its own future only
//! after a driver poll, so there the two are the same. A spawned task is polled again as soon as
//! anything wakes it: a task already woken while it ran (a command submitted to one of its
//! sessions wakes it), or woken since by another task, another thread or a sibling in a
//! `select!`, resumes with the drivers not polled. A second yield absorbs one such wake, a third
//! two; no number absorbs them all.
//!
//! [`driver_turn`] hands the scheduler a waker of its own and waits until that one is woken,
//! whatever else wakes the task. On the pinned tokio (1.53.2, decision 0019) a current-thread
//! scheduler keeps the wakers it is handed in a list (`Context::defer`,
//! `runtime/scheduler/current_thread/mod.rs`) and wakes them in one place, `park_internal`, right
//! after `driver.park` or `driver.park_timeout` returns. It gets there once no task is ready, and
//! at the latest after polling `event_interval` tasks (61 by default), so a runtime whose tasks
//! are always awake still gets there. It does not block there while its list holds a waker, so
//! the wait is never for an event. A `LocalSet` has no list of its own: its tasks' wakers reach
//! the scheduler that polls the set. A `LocalRuntime` runs the same scheduler. The unit tests
//! below, `tests/shard_host.rs` and `tests/exec_endpoints.rs` hold this, so a tokio that does
//! otherwise fails there.
//!
//! The same list holds the waker of an operation the task's spent coop budget cut short
//! (`task::coop`), so after such a cut a set of futures that polls only those woken, as a
//! session's HTTP requests are, polls that one again only once the turn is over.
//!
//! **Where it cannot be.** Where no scheduler polls the task, the waker is woken at once, no
//! driver polled: `block_on` of a multi-thread runtime or of a runtime's `Handle`, a
//! `Runtime::block_on` while another thread drives that runtime, and a poll outside tokio.
//! [`driver_turn`] says so. On a multi-thread runtime's worker the list is woken after the worker
//! tried for the one driver its workers share, which another worker may hold
//! (`Parker::park_timeout`), so the wake proves no driver poll; [`can_turn`] refuses that runtime
//! by its flavor. The shard host refuses to run where [`can_turn`] is false; a session run alone
//! runs there, its drain falling back to one `yield_now` where [`driver_turn`] is false.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use futures_util::task::AtomicWaker;
use tokio::runtime::{Handle, RuntimeFlavor};

/// The waker [`driver_turn`] hands the scheduler, which remembers that it was woken.
#[derive(Default)]
struct Turned {
    woken: AtomicBool,
    /// The task that waits for it, as last polled.
    task: AtomicWaker,
}

impl Wake for Turned {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.task.wake();
    }
}

/// Ends once the runtime has polled its I/O and time drivers after the first poll of it, however
/// often the task is woken before that: true. False, at once, where no scheduler polls the task
/// (the module docs say where), so that nothing says when a driver is polled.
pub(crate) async fn driver_turn() -> bool {
    let turned = Arc::new(Turned::default());
    let deferred = Waker::from(Arc::clone(&turned));
    poll_fn(|cx| {
        if turned.woken.load(Ordering::Acquire) {
            return Poll::Ready(true);
        }
        turned.task.register(cx.waker());
        // Handed over at every poll, not the first alone: a scheduler drops the wakers it holds
        // when its `block_on` returns, and no poll in a later `block_on` would end the wait for
        // one it dropped. It keeps one of a waker handed to it several times in a row.
        let yielded = pin!(tokio::task::yield_now());
        let _ = yielded.poll(&mut Context::from_waker(&deferred));
        // A scheduler wakes it from its own loop, on this thread, so never during this poll.
        if turned.woken.load(Ordering::Acquire) {
            return Poll::Ready(false);
        }
        Poll::Pending
    })
    .await
}

/// Whether [`driver_turn`] can wait for a driver poll where this is called: in a poll by the
/// scheduler of a current-thread runtime. The flavor read is that of the runtime entered on this
/// thread, so under another runtime's `Handle::enter` guard it says nothing of the one polling.
pub(crate) fn can_turn() -> bool {
    let flavor = Handle::try_current().map(|runtime| runtime.runtime_flavor());
    if !matches!(flavor, Ok(RuntimeFlavor::CurrentThread)) {
        return false;
    }
    // Whether the scheduler takes the waker, with nothing to wake once it wakes it.
    let turn = pin!(driver_turn());
    turn.poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use tokio::runtime::Builder;

    /// Polls of the task end no turn, only the scheduler's own wake of what it was handed.
    /// `#[tokio::test]` runs the test as `block_on`'s own future, whose yield resumes only once
    /// the scheduler has woken that.
    #[tokio::test]
    async fn a_turn_is_over_once_the_scheduler_wakes_its_waker_however_often_it_is_polled() {
        assert!(can_turn());
        let mut turn = pin!(driver_turn());
        for _ in 0..3 {
            assert_eq!(turn.as_mut().now_or_never(), None);
        }
        tokio::task::yield_now().await;
        assert_eq!(turn.now_or_never(), Some(true));
    }

    /// A `block_on` that returns drops the wakers its scheduler was handed, so a turn begun in
    /// it waits for one of the next `block_on`'s, and is not lost with them.
    #[test]
    fn a_turn_outlives_the_block_on_it_began_in() {
        let runtime = Builder::new_current_thread().build().unwrap();
        let mut turn = Box::pin(driver_turn());
        runtime.block_on(async { assert_eq!((&mut turn).now_or_never(), None) });
        runtime.block_on(async {
            assert_eq!((&mut turn).now_or_never(), None);
            tokio::task::yield_now().await;
            assert_eq!((&mut turn).now_or_never(), Some(true));
        });
    }

    /// A thread that drives no runtime has no turn to wait for: outside tokio, and in a runtime
    /// handle's `block_on`.
    #[test]
    fn no_turn_is_waited_for_where_no_scheduler_polls_the_task() {
        assert!(!can_turn());
        assert_eq!(driver_turn().now_or_never(), Some(false));
        let runtime = Builder::new_current_thread().build().unwrap();
        let handle = runtime.handle();
        assert!(!handle.block_on(async { can_turn() }));
        assert!(!handle.block_on(driver_turn()));
        assert!(runtime.block_on(async { can_turn() }));
        assert!(runtime.block_on(driver_turn()));
    }
}
