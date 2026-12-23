//! Thread-local "current runtime", so `spawn`, `sleep` and `TcpStream::connect` can find the
//! executor and reactor without passing handles around.

use crate::reactor::Reactor;
use crate::task::JoinHandle;
use crate::{local, multi};
use std::cell::RefCell;
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;

#[derive(Clone)]
pub(crate) enum Handle {
    Local(Rc<local::State>),
    Multi(Arc<multi::Shared>),
}

impl Handle {
    fn reactor(&self) -> Arc<Reactor> {
        match self {
            Handle::Local(s) => s.reactor(),
            Handle::Multi(s) => s.reactor.clone(),
        }
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Handle>> = const { RefCell::new(None) };
}

pub(crate) struct EnterGuard(Option<Handle>);

impl Drop for EnterGuard {
    fn drop(&mut self) {
        let prev = self.0.take();
        CURRENT.with(|c| *c.borrow_mut() = prev);
    }
}

pub(crate) fn enter(h: Handle) -> EnterGuard {
    EnterGuard(CURRENT.with(|c| c.borrow_mut().replace(h)))
}

/// Like [`enter`], but refuses to nest: a `block_on` inside a runtime would block the thread
/// that has to run the tasks it waits for.
#[track_caller]
pub(crate) fn enter_block_on(h: Handle) -> EnterGuard {
    assert!(
        CURRENT.with(|c| c.borrow().is_none()),
        "block_on called inside a runtime; await the future instead"
    );
    enter(h)
}

fn current() -> Handle {
    CURRENT
        .with(|c| c.borrow().clone())
        .expect("no async-runtime running on this thread (call block_on first)")
}

pub(crate) fn reactor() -> Arc<Reactor> {
    current().reactor()
}

/// Spawn a task on the current runtime (either kind).
pub fn spawn<F>(f: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match current() {
        Handle::Local(s) => local::spawn_on(&s, f),
        Handle::Multi(s) => multi::spawn_on(&s, f),
    }
}

/// Spawn a `!Send` task. Only works inside a [`crate::LocalRuntime`].
pub fn spawn_local<F>(f: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    match current() {
        Handle::Local(s) => local::spawn_on(&s, f),
        Handle::Multi(_) => panic!("spawn_local called outside a LocalRuntime"),
    }
}
