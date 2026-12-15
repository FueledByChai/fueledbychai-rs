//! Why a session said each epoch ended (FBC-dmlw), kept in a log of its own: a decoder replay
//! tells no cause, so the logs a test compares live against replay stay as they were.

use std::cell::{Cell, Ref, RefCell, RefMut};
use std::rc::Rc;

use fbc_core::ConnKey;
use fbc_runtime::EndCause;

/// What a test's handler was told of its epochs' ends. A live session's end comes with exactly one
/// cause, told right before it with the same key, and a replay's with none; a handler that tells
/// this log of every call it is given fails its test at the first end that comes otherwise.
#[derive(Clone, Default)]
pub struct EndCauses {
    replay: bool,
    told: Rc<RefCell<Vec<(ConnKey, EndCause)>>>,
    /// The epoch whose cause was told and whose end has not come yet.
    ending: Rc<Cell<Option<ConnKey>>>,
}

impl EndCauses {
    /// The log of a replay's handler, which is told no cause.
    pub fn of_a_replay() -> EndCauses {
        EndCauses {
            replay: true,
            ..EndCauses::default()
        }
    }

    /// `ExecHandler::on_epoch_cause`, as the handler is told it.
    pub fn cause(&self, key: ConnKey, cause: &EndCause) {
        assert!(!self.replay, "a replay told {key:?} ended: {cause:?}");
        assert_eq!(self.ending.replace(Some(key)), None, "two causes, {key:?}");
        self.told.borrow_mut().push((key, cause.clone()));
    }

    /// `ExecHandler::on_epoch_end`, as the handler is told it.
    pub fn end(&self, key: ConnKey) {
        let told = (!self.replay).then_some(key);
        assert_eq!(self.ending.take(), told, "{key:?} ended");
    }

    /// Any other call of the handler: none comes between a cause and its end.
    pub fn other(&self) {
        assert_eq!(
            self.ending.get(),
            None,
            "a call between a cause and its end"
        );
    }

    /// Every cause told, in order, each with its epoch.
    pub fn told(&self) -> Vec<(ConnKey, EndCause)> {
        self.told.borrow().clone()
    }

    /// The causes told of connection `conn`'s epochs, in order.
    pub fn of(&self, conn: u16) -> Vec<EndCause> {
        let told = self.told.borrow();
        let of = told.iter().filter(|(key, _)| key.conn == conn);
        of.map(|(_, cause)| cause.clone()).collect()
    }
}

/// A handler's log of what it heard, with why each epoch ended kept beside it. Read and written as
/// the `RefCell` it holds.
pub struct HeardLog<T> {
    heard: RefCell<Vec<T>>,
    /// Why each epoch ended.
    pub causes: EndCauses,
}

impl<T> Default for HeardLog<T> {
    fn default() -> HeardLog<T> {
        HeardLog {
            heard: RefCell::default(),
            causes: EndCauses::default(),
        }
    }
}

impl<T> HeardLog<T> {
    /// The log of a replay's handler, which is told no cause.
    pub fn of_a_replay() -> HeardLog<T> {
        HeardLog {
            causes: EndCauses::of_a_replay(),
            ..HeardLog::default()
        }
    }

    pub fn borrow(&self) -> Ref<'_, Vec<T>> {
        self.heard.borrow()
    }

    pub fn borrow_mut(&self) -> RefMut<'_, Vec<T>> {
        self.heard.borrow_mut()
    }
}
