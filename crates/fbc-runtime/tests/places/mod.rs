//! Where, on a current-thread runtime, a run is polled, and what shares its task: for the tests
//! that a shard host (FBC-y0cj, `shard_host.rs`) and a session's drain (FBC-0imh,
//! `exec_endpoints.rs`) read what the kernel holds wherever they run.

#![allow(dead_code)]

use std::cell::RefCell;
use std::rc::Rc;

/// Where, on a current-thread runtime, a run is polled.
#[derive(Copy, Clone, Debug)]
pub enum Place {
    /// In `Runtime::block_on`'s own future.
    BlockOn,
    /// In a task of the runtime's queue (`tokio::spawn`).
    Spawn,
    /// In a task of a `LocalSet` (its `spawn_local`).
    LocalSet,
    /// In a task of a `LocalRuntime`'s queue (`spawn_local` with no `LocalSet`).
    LocalRuntime,
}

/// [`Place`], every one of them.
pub const PLACES: [Place; 4] = [
    Place::BlockOn,
    Place::Spawn,
    Place::LocalSet,
    Place::LocalRuntime,
];

/// What shares the run's task, polled before the run each time the task is.
#[derive(Copy, Clone, Debug)]
pub enum Sibling {
    /// Nothing.
    None,
    /// A branch that wakes the task each time, as a wake from anywhere may.
    Wakes,
    /// A branch that also spends the whole of the task poll's coop budget every other time, as
    /// one reading a channel that is never empty does beside the run in a `join!`, which starts
    /// at another of its branches each time.
    Spends,
}

impl Sibling {
    /// The branch, which never ends.
    async fn run(self) -> std::convert::Infallible {
        let mut spend = false;
        std::future::poll_fn(|cx| {
            if !matches!(self, Sibling::None) {
                cx.waker().wake_by_ref();
            }
            spend = matches!(self, Sibling::Spends) && !spend;
            while spend && tokio::task::coop::has_budget_remaining() {
                let _ = futures_util::FutureExt::now_or_never(tokio::task::coop::consume_budget());
            }
            std::task::Poll::Pending
        })
        .await
    }
}

thread_local! {
    /// What [`Place::Spawn`]'s task polls. A run is not `Send` and `tokio::spawn` takes
    /// only what is, so the run stays here and the task, which a current-thread runtime polls
    /// on the one thread that drives it, reaches it here.
    static SPAWNED: RefCell<Option<LocalRun>> = const { RefCell::new(None) };
}

/// A run kept for [`SPAWNED`].
type LocalRun = std::pin::Pin<Box<dyn Future<Output = ()>>>;

/// Runs `run` where `place` says, beside `sibling`, on a runtime of its own whose clock stands
/// still, so no timer fires: what `run` returns.
pub fn run_at<T: 'static>(
    place: Place,
    sibling: Sibling,
    run: impl Future<Output = T> + 'static,
) -> T {
    run_every(None, place, sibling, run)
}

/// [`run_at`], on a runtime that polls its drivers at the latest after `interval` polls of its
/// tasks (its `event_interval`), or after tokio's own number of them.
pub fn run_every<T: 'static>(
    interval: Option<u32>,
    place: Place,
    sibling: Sibling,
    run: impl Future<Output = T> + 'static,
) -> T {
    let returned = Rc::new(RefCell::new(None));
    let slot = Rc::clone(&returned);
    let run = async move {
        // A blocked thread keeps the paused clock from auto-advancing while the sockets are idle.
        let (thaw, frozen) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || frozen.recv());
        let ran = tokio::select! {
            biased;
            never = sibling.run() => match never {},
            ran = run => ran,
        };
        *slot.borrow_mut() = Some(ran);
        drop(thaw);
    };
    let mut builder = tokio::runtime::Builder::new_current_thread();
    builder.enable_all().start_paused(true);
    if let Some(interval) = interval {
        builder.event_interval(interval);
    }
    match place {
        Place::BlockOn => builder.build().unwrap().block_on(run),
        Place::Spawn => {
            SPAWNED.set(Some(Box::pin(run)));
            let polled = std::future::poll_fn(|cx| {
                SPAWNED.with_borrow_mut(|run| run.as_mut().unwrap().as_mut().poll(cx))
            });
            let task = async { tokio::spawn(polled).await.unwrap() };
            builder.build().unwrap().block_on(task);
            SPAWNED.set(None);
        }
        Place::LocalSet => {
            let runtime = builder.build().unwrap();
            let task = async { tokio::task::spawn_local(run).await.unwrap() };
            tokio::task::LocalSet::new().block_on(&runtime, task);
        }
        Place::LocalRuntime => {
            let runtime = builder.build_local(Default::default()).unwrap();
            runtime.block_on(async { tokio::task::spawn_local(run).await.unwrap() });
        }
    }
    returned.take().expect("the run returned")
}
