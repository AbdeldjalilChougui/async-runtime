//! Test-only seams (compiled with `cfg(test)` only): a callback slot that the runtime calls at
//! one exact point of a lost-wake-up window, so a unit test can inject an event there instead
//! of hoping a stress run hits the interleaving.

use std::sync::Mutex;

type Callback<A> = Box<dyn FnMut(A) + Send>;

pub(crate) struct Hook<A>(Mutex<Option<Callback<A>>>);

impl<A> Default for Hook<A> {
    fn default() -> Self {
        Hook(Mutex::new(None))
    }
}

impl<A> Hook<A> {
    pub(crate) fn set(&self, f: impl FnMut(A) + Send + 'static) {
        *self.0.lock().unwrap() = Some(Box::new(f));
    }

    pub(crate) fn clear(&self) {
        self.0.lock().unwrap().take();
    }

    pub(crate) fn call(&self, a: A) {
        if let Some(f) = self.0.lock().unwrap().as_mut() {
            f(a);
        }
    }
}

/// Where a multi-thread worker is on its way to sleep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WorkerIdle {
    /// `find_task` came back empty; not yet in the sleepers list.
    BeforeRegister,
    /// Registered as a sleeper and re-checked; about to `park_timeout`.
    BeforePark,
}

/// Where the local executor is on its way into `reactor.turn`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalIdle {
    /// Run queue drained; `parked` not yet set.
    BeforeParkedFlag,
    /// `parked` set and the queue re-checked empty; about to block in `reactor.turn`.
    BeforeTurn,
}
