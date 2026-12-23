//! Single-threaded executor. Tasks live in a thread-local slab and may be `!Send`; wakers
//! are `Send` (they only push a task id onto a mutex-protected run queue), so a task can be
//! woken from any thread. When the run queue is empty the executor thread drives the
//! reactor itself, blocking in `epoll_wait`.

use crate::context::{self, Handle};
use crate::reactor::Reactor;
use crate::task::{self, JoinHandle};
use slab::Slab;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::pin::{pin, Pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

type LocalTask = Pin<Box<dyn Future<Output = ()>>>;

const MAIN: usize = usize::MAX;

/// The thread-safe part: run queue + "is the executor blocked in the reactor" flag.
struct Queue {
    ready: Mutex<VecDeque<usize>>,
    parked: AtomicBool,
    reactor: Arc<Reactor>,
    /// Test seam: called on the way into `reactor.turn`.
    #[cfg(test)]
    idle_hook: crate::hooks::Hook<crate::hooks::LocalIdle>,
}

struct TaskWaker {
    id: usize,
    queue: Arc<Queue>,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.queue.ready.lock().unwrap().push_back(self.id);
        // Only pay for the eventfd write when the executor is actually asleep.
        if self.queue.parked.load(SeqCst) {
            self.queue.reactor.notify();
        }
    }
}

pub(crate) struct State {
    tasks: RefCell<Slab<(Option<LocalTask>, Waker)>>,
    queue: Arc<Queue>,
}

impl State {
    pub(crate) fn reactor(&self) -> Arc<Reactor> {
        self.queue.reactor.clone()
    }

    fn run_task(&self, id: usize) {
        // Take the future out so the task may spawn (borrow the slab) while being polled.
        let (fut, waker) = {
            let mut tasks = self.tasks.borrow_mut();
            match tasks.get_mut(id) {
                Some((f @ Some(_), w)) => (f.take().unwrap(), w.clone()),
                _ => return, // stale wake: task finished or already being polled
            }
        };
        let mut fut = fut;
        let done = fut.as_mut().poll(&mut Context::from_waker(&waker)).is_ready();
        let mut tasks = self.tasks.borrow_mut();
        if done {
            tasks.remove(id);
        } else if let Some(slot) = tasks.get_mut(id) {
            slot.0 = Some(fut);
        }
    }
}

pub(crate) fn spawn_on<F>(state: &Rc<State>, f: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let (task, handle) = task::wrap(f);
    let mut tasks = state.tasks.borrow_mut();
    let entry = tasks.vacant_entry();
    let id = entry.key();
    let waker = Waker::from(Arc::new(TaskWaker { id, queue: state.queue.clone() }));
    entry.insert((Some(Box::pin(task)), waker));
    state.queue.ready.lock().unwrap().push_back(id);
    handle
}

/// A current-thread runtime: `block_on` runs the main future and every spawned task on the
/// calling thread.
pub struct LocalRuntime {
    state: Rc<State>,
}

impl LocalRuntime {
    pub fn new() -> io::Result<Self> {
        let queue = Arc::new(Queue {
            ready: Mutex::new(VecDeque::new()),
            parked: AtomicBool::new(false),
            reactor: Reactor::new()?,
            #[cfg(test)]
            idle_hook: Default::default(),
        });
        Ok(LocalRuntime { state: Rc::new(State { tasks: RefCell::new(Slab::new()), queue }) })
    }

    /// Spawn a (possibly `!Send`) task; it starts running once `block_on` is driving.
    pub fn spawn<F>(&self, f: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        spawn_on(&self.state, f)
    }

    /// Number of tasks that have not finished yet.
    pub fn live_tasks(&self) -> usize {
        self.state.tasks.borrow().len()
    }

    #[cfg(test)]
    pub(crate) fn set_idle_hook(&self, f: impl FnMut(crate::hooks::LocalIdle) + Send + 'static) {
        self.state.queue.idle_hook.set(f);
    }

    /// Run `f` and every spawned task on the calling thread until `f` finishes.
    ///
    /// Panics if the calling thread is already inside a runtime.
    #[track_caller]
    pub fn block_on<F: Future>(&self, f: F) -> F::Output {
        let _guard = context::enter_block_on(Handle::Local(self.state.clone()));
        let queue = &self.state.queue;
        let main_waker = Waker::from(Arc::new(TaskWaker { id: MAIN, queue: queue.clone() }));
        let mut main = pin!(f);
        queue.ready.lock().unwrap().push_back(MAIN);

        loop {
            loop {
                let next = queue.ready.lock().unwrap().pop_front();
                match next {
                    None => break,
                    Some(MAIN) => {
                        if let Poll::Ready(v) = main.as_mut().poll(&mut Context::from_waker(&main_waker)) {
                            return v;
                        }
                    }
                    Some(id) => self.state.run_task(id),
                }
            }
            // Nothing runnable: block in the reactor. `parked` is set *before* the final
            // emptiness check so a concurrent waker either sees it or we see its push.
            #[cfg(test)]
            queue.idle_hook.call(crate::hooks::LocalIdle::BeforeParkedFlag);
            queue.parked.store(true, SeqCst);
            if queue.ready.lock().unwrap().is_empty() {
                #[cfg(test)]
                queue.idle_hook.call(crate::hooks::LocalIdle::BeforeTurn);
                queue.reactor.turn(None).expect("reactor failed");
            }
            queue.parked.store(false, SeqCst);
        }
    }
}
