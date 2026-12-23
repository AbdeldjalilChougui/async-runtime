//! Multi-threaded work-stealing executor.
//!
//! Each worker owns a LIFO-ish local deque (`crossbeam_deque::Worker`); tasks woken on a
//! worker thread go to that worker's deque, tasks woken elsewhere go to a global injector.
//! An idle worker takes from its own deque, then the injector, then steals from siblings,
//! and finally parks. A dedicated thread drives the reactor.

use crate::context::{self, Handle};
use crate::reactor::Reactor;
use crate::task::{self, JoinHandle};
use crossbeam_deque::{Injector, Steal, Stealer, Worker};
use slab::Slab;
use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle as ThreadHandle, Thread};
use std::time::Duration;

type BoxTask = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(crate) struct Task {
    future: Mutex<Option<BoxTask>>,
    /// Set while the task sits in some queue, so N wakes enqueue it once.
    scheduled: AtomicBool,
    /// Key in `Shared::tasks`.
    id: usize,
    shared: Weak<Shared>,
}

impl Task {
    fn run(self: Arc<Self>) {
        self.scheduled.store(false, SeqCst);
        let waker = Waker::from(self.clone());
        let mut slot = self.future.lock().unwrap();
        if let Some(f) = slot.as_mut() {
            if f.as_mut().poll(&mut Context::from_waker(&waker)).is_ready() {
                *slot = None;
                if let Some(s) = self.shared.upgrade() {
                    s.tasks.lock().unwrap().remove(self.id);
                }
            }
        }
    }
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.scheduled.swap(true, SeqCst) {
            if let Some(s) = self.shared.upgrade() {
                s.schedule(self.clone());
            }
        }
    }
}

pub(crate) struct Shared {
    injector: Injector<Arc<Task>>,
    stealers: Mutex<Vec<Stealer<Arc<Task>>>>,
    sleepers: Mutex<Vec<Thread>>,
    pub(crate) reactor: Arc<Reactor>,
    shutdown: AtomicBool,
    /// Every task that has not finished, so that dropping the runtime can cancel them. A
    /// waiting task is otherwise reachable only through whatever holds its waker.
    tasks: Mutex<Slab<Weak<Task>>>,
    /// Counts tasks taken from a sibling's deque, for tests and curiosity.
    pub(crate) steals: AtomicUsize,
    /// How long an idle worker parks before re-polling the queues (a safety net only).
    park_timeout: Duration,
    /// Test seam: called on the way to `park_timeout`.
    #[cfg(test)]
    idle_hook: crate::hooks::Hook<crate::hooks::WorkerIdle>,
}

thread_local! {
    /// (address of the owning `Shared`, this worker's local deque)
    static LOCAL: RefCell<Option<(usize, Worker<Arc<Task>>)>> = const { RefCell::new(None) };
}

impl Shared {
    fn schedule(self: &Arc<Self>, t: Arc<Task>) {
        let me = Arc::as_ptr(self) as usize;
        let t = LOCAL.with(|l| match &*l.borrow() {
            Some((owner, w)) if *owner == me => {
                w.push(t);
                None
            }
            _ => Some(t),
        });
        if let Some(t) = t {
            self.injector.push(t);
        }
        self.wake_one();
    }

    fn wake_one(&self) {
        if let Some(th) = self.sleepers.lock().unwrap().pop() {
            th.unpark();
        }
    }

    fn find_task(&self, local: &Worker<Arc<Task>>, my_index: usize) -> Option<Arc<Task>> {
        if let Some(t) = local.pop() {
            return Some(t);
        }
        loop {
            match self.injector.steal_batch_and_pop(local) {
                Steal::Success(t) => return Some(t),
                Steal::Retry => continue,
                Steal::Empty => break,
            }
        }
        let stealers = self.stealers.lock().unwrap();
        let n = stealers.len();
        for k in 1..n {
            let s = &stealers[(my_index + k) % n];
            loop {
                match s.steal_batch_and_pop(local) {
                    Steal::Success(t) => {
                        self.steals.fetch_add(1, SeqCst);
                        return Some(t);
                    }
                    Steal::Retry => continue,
                    Steal::Empty => break,
                }
            }
        }
        None
    }

    fn has_work(&self) -> bool {
        !self.injector.is_empty() || self.stealers.lock().unwrap().iter().any(|s| !s.is_empty())
    }
}

pub(crate) fn spawn_on<F>(shared: &Arc<Shared>, f: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (fut, handle) = task::wrap(f);
    if shared.shutdown.load(SeqCst) {
        // A destructor spawned while the runtime is being dropped. Nothing will run the task;
        // dropping it here resolves the handle.
        return handle;
    }
    let future: BoxTask = Box::pin(fut);
    let t = {
        let mut tasks = shared.tasks.lock().unwrap();
        let entry = tasks.vacant_entry();
        let t = Arc::new(Task {
            future: Mutex::new(Some(future)),
            scheduled: AtomicBool::new(true),
            id: entry.key(),
            shared: Arc::downgrade(shared),
        });
        entry.insert(Arc::downgrade(&t));
        t
    };
    shared.schedule(t);
    handle
}

fn worker_loop(shared: Arc<Shared>, local: Worker<Arc<Task>>, index: usize) {
    let _guard = context::enter(Handle::Multi(shared.clone()));
    LOCAL.with(|l| *l.borrow_mut() = Some((Arc::as_ptr(&shared) as usize, local)));
    while !shared.shutdown.load(SeqCst) {
        let task = LOCAL.with(|l| {
            let l = l.borrow();
            shared.find_task(&l.as_ref().unwrap().1, index)
        });
        match task {
            Some(t) => t.run(),
            None => {
                #[cfg(test)]
                shared.idle_hook.call(crate::hooks::WorkerIdle::BeforeRegister);
                // Register as a sleeper, re-check, then park. A push after registration
                // unparks us, so no wake-up is lost; the timeout is only a safety net.
                shared.sleepers.lock().unwrap().push(thread::current());
                if shared.has_work() || shared.shutdown.load(SeqCst) {
                    let id = thread::current().id();
                    shared.sleepers.lock().unwrap().retain(|t| t.id() != id);
                    continue;
                }
                #[cfg(test)]
                shared.idle_hook.call(crate::hooks::WorkerIdle::BeforePark);
                thread::park_timeout(shared.park_timeout);
                let id = thread::current().id();
                shared.sleepers.lock().unwrap().retain(|t| t.id() != id);
            }
        }
    }
    // Drop queued tasks while still inside the runtime context.
    LOCAL.with(|l| l.borrow_mut().take());
}

/// A work-stealing runtime with `n` worker threads plus one reactor thread.
///
/// Dropping it stops the threads and drops every unfinished task; their [`JoinHandle`]s
/// resolve with a cancelled [`crate::JoinError`].
pub struct Runtime {
    shared: Arc<Shared>,
    threads: Vec<ThreadHandle<()>>,
}

impl Runtime {
    pub fn new(workers: usize) -> io::Result<Self> {
        Self::with_park_timeout(workers, Duration::from_millis(50))
    }

    fn with_park_timeout(workers: usize, park_timeout: Duration) -> io::Result<Self> {
        let workers = workers.max(1);
        let shared = Arc::new(Shared {
            injector: Injector::new(),
            stealers: Mutex::new(Vec::new()),
            sleepers: Mutex::new(Vec::new()),
            reactor: Reactor::new()?,
            shutdown: AtomicBool::new(false),
            tasks: Mutex::new(Slab::new()),
            steals: AtomicUsize::new(0),
            park_timeout,
            #[cfg(test)]
            idle_hook: Default::default(),
        });
        let locals: Vec<Worker<Arc<Task>>> = (0..workers).map(|_| Worker::new_lifo()).collect();
        *shared.stealers.lock().unwrap() = locals.iter().map(|w| w.stealer()).collect();

        let mut threads = Vec::new();
        for (i, local) in locals.into_iter().enumerate() {
            let s = shared.clone();
            threads.push(
                thread::Builder::new()
                    .name(format!("ar-worker-{i}"))
                    .spawn(move || worker_loop(s, local, i))?,
            );
        }
        let s = shared.clone();
        threads.push(thread::Builder::new().name("ar-reactor".into()).spawn(move || {
            while !s.shutdown.load(SeqCst) {
                if let Err(e) = s.reactor.turn(None) {
                    eprintln!("reactor error: {e}");
                    break;
                }
            }
        })?);
        Ok(Runtime { shared, threads })
    }

    /// Test constructor: a park timeout long enough that a lost wake-up cannot be hidden by
    /// the safety net, plus access to the idle hook.
    #[cfg(test)]
    pub(crate) fn for_wakeup_test(workers: usize) -> io::Result<Self> {
        Self::with_park_timeout(workers, Duration::from_secs(3600))
    }

    #[cfg(test)]
    pub(crate) fn set_idle_hook(&self, f: impl FnMut(crate::hooks::WorkerIdle) + Send + 'static) {
        self.shared.idle_hook.set(f);
    }

    pub fn spawn<F>(&self, f: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        spawn_on(&self.shared, f)
    }

    /// Tasks spawned and not yet finished.
    pub fn live_tasks(&self) -> usize {
        self.shared.tasks.lock().unwrap().len()
    }

    /// How many times a worker stole from a sibling's deque.
    pub fn steal_count(&self) -> usize {
        self.shared.steals.load(SeqCst)
    }

    /// Run `f` on the calling thread (parking it between polls) while workers run tasks.
    ///
    /// Panics if the calling thread is already inside a runtime.
    #[track_caller]
    pub fn block_on<F: Future>(&self, f: F) -> F::Output {
        struct ThreadWaker(Thread, AtomicBool);
        impl Wake for ThreadWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref()
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.1.store(true, SeqCst);
                self.0.unpark();
            }
        }
        let _guard = context::enter_block_on(Handle::Multi(self.shared.clone()));
        let tw = Arc::new(ThreadWaker(thread::current(), AtomicBool::new(false)));
        let waker = Waker::from(tw.clone());
        let mut f = pin!(f);
        loop {
            if let Poll::Ready(v) = f.as_mut().poll(&mut Context::from_waker(&waker)) {
                return v;
            }
            while !tw.1.swap(false, SeqCst) {
                thread::park();
            }
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.shared.shutdown.store(true, SeqCst);
        for t in self.shared.sleepers.lock().unwrap().drain(..) {
            t.unpark();
        }
        self.shared.reactor.notify();
        for t in &self.threads {
            t.thread().unpark();
        }
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
        // Cancel what never finished. A waiting task and the reactor keep each other alive
        // (future -> `Sleep` -> reactor -> waker -> task), so drop the futures explicitly.
        // Destructors run inside the runtime context, with no lock held on the registry.
        let _guard = context::enter(Handle::Multi(self.shared.clone()));
        let unfinished: Vec<_> = self.shared.tasks.lock().unwrap().drain().collect();
        for t in unfinished.iter().filter_map(Weak::upgrade) {
            let future = t.future.lock().unwrap().take();
            drop(future);
        }
        while !matches!(self.shared.injector.steal(), Steal::Empty) {}
    }
}
