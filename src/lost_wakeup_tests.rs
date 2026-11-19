//! Deterministic lost-wake-up tests. Each one uses a `cfg(test)` hook to inject an event at
//! the exact interleaving point that a re-check guards, then asserts the task still finishes.
//! A lost wake-up would hang, so every test runs on its own thread under a deadline.

use crate::context;
use crate::hooks::{LocalIdle, WorkerIdle};
use crate::net::TcpListener;
use crate::reactor::Direction;
use crate::{LocalRuntime, Runtime};
use std::future::{poll_fn, Future};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

/// Run `f` on a fresh thread; fail (instead of hanging) if it does not finish in time.
fn must_finish<T: Send + 'static>(what: &str, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    match rx.recv_timeout(Duration::from_secs(10)) {
        Ok(v) => v,
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("{what}: lost wake-up, task never completed")
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => panic!("{what}: test thread panicked"),
    }
}

/// A one-shot event whose waker can be fired from another OS thread.
#[derive(Default)]
struct Signal {
    state: Mutex<(bool, Option<Waker>)>,
}

impl Signal {
    fn has_waiter(&self) -> bool {
        self.state.lock().unwrap().1.is_some()
    }

    /// Complete the signal from a separate thread (a cross-thread wake), and wait for it.
    /// `JoinHandle::join` rather than `thread::scope`: a scope waits with `thread::park`,
    /// which would eat the unpark token a worker is about to rely on.
    fn set_from_other_thread(self: &Arc<Self>) {
        let me = self.clone();
        thread::spawn(move || {
            let w = {
                let mut st = me.state.lock().unwrap();
                st.0 = true;
                st.1.take()
            };
            if let Some(w) = w {
                w.wake();
            }
        })
        .join()
        .unwrap();
    }

    fn wait(&self) -> impl Future<Output = ()> + '_ {
        poll_fn(|cx| {
            let mut st = self.state.lock().unwrap();
            if st.0 {
                Poll::Ready(())
            } else {
                st.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
    }
}

/// A hook body that fires the signal once, at `point`, after the task has parked on it.
fn fire_once_at<P: PartialEq + Send + 'static>(
    point: P,
    sig: &Arc<Signal>,
    fired: &Arc<AtomicBool>,
) -> impl FnMut(P) + Send + 'static {
    let (sig, fired) = (sig.clone(), fired.clone());
    move |p| {
        if p == point && sig.has_waiter() && !fired.swap(true, SeqCst) {
            sig.set_from_other_thread();
        }
    }
}

// (a) poll_io: readiness delivered between `WouldBlock` and storing the waker.

#[test]
fn poll_io_readiness_between_wouldblock_and_park() {
    must_finish("poll_io", || {
        let rt = LocalRuntime::new().unwrap();
        rt.block_on(async {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap();
            let reactor = Arc::downgrade(&context::reactor());
            let consumed = Arc::new(AtomicBool::new(false));
            let c = consumed.clone();
            let mut client = None;
            l.scheduled_io().before_park.set(move |d| {
                if d != Direction::Read || client.is_some() {
                    return;
                }
                client = Some(std::net::TcpStream::connect(addr).unwrap());
                // Play the reactor right now: consume the edge-triggered event while no
                // waker is stored. epoll will not report this edge again.
                let r = reactor.upgrade().unwrap();
                let deadline = Instant::now() + Duration::from_secs(5);
                while r.turn(Some(Duration::from_millis(100))).unwrap() == 0 {
                    assert!(Instant::now() < deadline, "connection never became readable");
                }
                c.store(true, SeqCst);
            });
            let accepted = l.accept().await;
            l.scheduled_io().before_park.clear();
            assert!(consumed.load(SeqCst), "hook did not run at the injection point");
            accepted.unwrap();
        })
    })
}

// (b) multi-thread worker: a cross-thread wake while the worker is going to sleep.

fn multi_wake_at(point: WorkerIdle) {
    must_finish("multi worker", move || {
        // One worker, and a park timeout of an hour so the 50 ms safety net cannot hide a
        // lost wake-up.
        let rt = Runtime::for_wakeup_test(1).unwrap();
        let sig = Arc::new(Signal::default());
        let fired = Arc::new(AtomicBool::new(false));
        rt.set_idle_hook(fire_once_at(point, &sig, &fired));
        let s = sig.clone();
        let h = rt.spawn(async move {
            s.wait().await;
            7
        });
        assert_eq!(rt.block_on(h).unwrap(), 7);
        assert!(fired.load(SeqCst), "hook did not run at {point:?}");
    })
}

#[test]
fn multi_wake_before_sleeper_registration() {
    // Guarded by the re-check after registering: `wake_one` found no sleeper to unpark.
    multi_wake_at(WorkerIdle::BeforeRegister);
}

#[test]
fn multi_wake_after_sleeper_registration() {
    // Guarded by `wake_one` unparking the registered sleeper (the unpark token persists).
    multi_wake_at(WorkerIdle::BeforePark);
}

// (c) local executor: a cross-thread wake around the `parked` flag.

fn local_wake_at(point: LocalIdle) {
    must_finish("local executor", move || {
        let rt = LocalRuntime::new().unwrap();
        let sig = Arc::new(Signal::default());
        let fired = Arc::new(AtomicBool::new(false));
        rt.set_idle_hook(fire_once_at(point, &sig, &fired));
        rt.block_on(sig.wait());
        assert!(fired.load(SeqCst), "hook did not run at {point:?}");
    })
}

#[test]
fn local_wake_before_parked_flag() {
    // The waker saw `parked == false` and skipped the eventfd write; the re-check of the
    // run queue after setting `parked` must catch the push.
    local_wake_at(LocalIdle::BeforeParkedFlag);
}

#[test]
fn local_wake_before_reactor_turn() {
    // The waker sees `parked == true` and writes the eventfd, so `turn` returns at once.
    local_wake_at(LocalIdle::BeforeTurn);
}
