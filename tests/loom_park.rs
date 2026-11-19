//! loom models of the two "go to sleep without losing a wake-up" handshakes.
//!
//! Run with: `RUSTFLAGS="--cfg loom" cargo test --release --test loom_park`
//!
//! The structs below mirror the real logic step for step, with loom's atomics, `Mutex`,
//! `Condvar` and `park`/`unpark` in place of std's (the real code also leans on
//! `crossbeam-deque` and `epoll`, which loom cannot see). loom runs every interleaving; a
//! lost wake-up shows up as a thread parked forever, which loom reports as a deadlock.
//! Each model also runs with its re-check removed, in a child process, and must then fail.
#![cfg(loom)]

use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use loom::sync::{Arc, Condvar, Mutex};
use loom::thread::{self, Thread};

/// `multi.rs`: an injector (here a counter of queued tasks) and a list of sleeping workers.
struct Pool {
    queued: AtomicUsize,
    sleepers: Mutex<Vec<Thread>>,
    recheck: bool,
}

impl Pool {
    fn new(recheck: bool) -> Arc<Self> {
        Arc::new(Pool { queued: AtomicUsize::new(0), sleepers: Mutex::new(Vec::new()), recheck })
    }

    /// `Shared::schedule` + `wake_one`: push, then unpark one registered sleeper.
    fn schedule(&self) {
        self.queued.fetch_add(1, SeqCst);
        if let Some(t) = self.sleepers.lock().unwrap().pop() {
            t.unpark();
        }
    }

    fn try_take(&self) -> bool {
        let mut n = self.queued.load(SeqCst);
        while n > 0 {
            match self.queued.compare_exchange(n, n - 1, SeqCst, SeqCst) {
                Ok(_) => return true,
                Err(cur) => n = cur,
            }
        }
        false
    }

    fn unregister(&self) {
        let me = thread::current().id();
        self.sleepers.lock().unwrap().retain(|t| t.id() != me);
    }

    /// `worker_loop` until one task has been taken. `park` has no timeout here: the
    /// real 50 ms safety net would hide exactly the bug being looked for.
    fn worker_take_one(&self) {
        loop {
            if self.try_take() {
                return;
            }
            self.sleepers.lock().unwrap().push(thread::current());
            if self.recheck && self.queued.load(SeqCst) > 0 {
                self.unregister();
                continue;
            }
            thread::park();
            self.unregister();
        }
    }
}

/// `local.rs`: run queue + `parked` flag; the reactor's eventfd is a flag + condvar.
struct Local {
    ready: Mutex<usize>,
    parked: AtomicBool,
    eventfd: Mutex<bool>,
    cv: Condvar,
    recheck: bool,
}

impl Local {
    fn new(recheck: bool) -> Arc<Self> {
        Arc::new(Local {
            ready: Mutex::new(0),
            parked: AtomicBool::new(false),
            eventfd: Mutex::new(false),
            cv: Condvar::new(),
            recheck,
        })
    }

    /// `TaskWaker::wake_by_ref`: push, and pay for the eventfd write only when parked.
    fn wake(&self) {
        *self.ready.lock().unwrap() += 1;
        if self.parked.load(SeqCst) {
            *self.eventfd.lock().unwrap() = true;
            self.cv.notify_one();
        }
    }

    /// `block_on`'s outer loop until one task has run.
    fn executor_run_one(&self) {
        loop {
            {
                let mut q = self.ready.lock().unwrap();
                if *q > 0 {
                    *q -= 1;
                    return;
                }
            }
            self.parked.store(true, SeqCst);
            let empty = !self.recheck || *self.ready.lock().unwrap() == 0;
            if empty {
                // `reactor.turn(None)`: block until the eventfd is written, then drain it.
                let mut ev = self.eventfd.lock().unwrap();
                while !*ev {
                    ev = self.cv.wait(ev).unwrap();
                }
                *ev = false;
            }
            self.parked.store(false, SeqCst);
        }
    }
}

/// Check that loom finds the lost wake-up in a deliberately broken model. On a deadlock
/// loom panics and the process then aborts (a loom object is dropped outside the model), so
/// `#[should_panic]` cannot catch it: the test re-runs itself in a child process instead.
fn must_deadlock(test_name: &str, broken_model: fn()) {
    if std::env::var_os("LOOM_PARK_CHILD").is_some() {
        broken_model();
        return;
    }
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test_name, "--nocapture", "--test-threads", "1"])
        .env("LOOM_PARK_CHILD", "1")
        .output()
        .unwrap();
    let log = String::from_utf8_lossy(&out.stderr) + String::from_utf8_lossy(&out.stdout);
    assert!(!out.status.success(), "loom passed a model with the re-check removed");
    assert!(log.contains("deadlock"), "expected a loom deadlock report, got:\n{log}");
}

/// Run `model` under every interleaving loom can produce (within `bound` preemptions, if
/// given) and return how many executions it explored.
fn explore(bound: Option<usize>, model: impl Fn() + Send + Sync + 'static) -> usize {
    let runs = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let r = runs.clone();
    let mut b = loom::model::Builder::new();
    b.preemption_bound = bound;
    b.check(move || {
        r.fetch_add(1, SeqCst);
        model()
    });
    runs.load(SeqCst)
}

fn pool_one_worker(recheck: bool) -> usize {
    explore(None, move || {
        let pool = Pool::new(recheck);
        let p = pool.clone();
        let worker = thread::spawn(move || p.worker_take_one());
        pool.schedule(); // a wake from a non-worker thread
        worker.join().unwrap();
    })
}

fn local_cross_thread_wake(recheck: bool) -> usize {
    explore(None, move || {
        let local = Local::new(recheck);
        let l = local.clone();
        let waker = thread::spawn(move || l.wake());
        local.executor_run_one();
        waker.join().unwrap();
    })
}

#[test]
fn worker_never_misses_a_wake() {
    let n = pool_one_worker(true);
    eprintln!("worker model: {n} interleavings");
    assert!(n > 1);
}

#[test]
fn two_workers_two_wakes() {
    // Three threads explode the state space (unbounded, it runs for many minutes); a
    // preemption bound of 3 keeps it under a second and still covers a wake landing at any
    // point between "queue looked empty" and `park` on either worker.
    let n = explore(Some(3), || {
        let pool = Pool::new(true);
        let workers: Vec<_> = (0..2)
            .map(|_| {
                let p = pool.clone();
                thread::spawn(move || p.worker_take_one())
            })
            .collect();
        pool.schedule();
        pool.schedule();
        for w in workers {
            w.join().unwrap();
        }
    });
    eprintln!("two-worker model: {n} interleavings");
    assert!(n > 1);
}

#[test]
fn worker_without_recheck_is_caught() {
    must_deadlock("worker_without_recheck_is_caught", || {
        pool_one_worker(false);
    });
}

#[test]
fn local_executor_never_misses_a_wake() {
    let n = local_cross_thread_wake(true);
    eprintln!("local model: {n} interleavings");
    assert!(n > 1);
}

#[test]
fn local_executor_without_recheck_is_caught() {
    must_deadlock("local_executor_without_recheck_is_caught", || {
        local_cross_thread_wake(false);
    });
}
