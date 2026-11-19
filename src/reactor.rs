//! The reactor: one `mio::Poll` (epoll on Linux) plus a timer wheel-ish `BTreeMap`.
//!
//! I/O sources register here and get a [`ScheduledIo`]: two readiness flags and two waker
//! slots (read and write). `turn` blocks in `epoll_wait` until an fd is ready, the next timer
//! is due, or someone calls [`Reactor::notify`]; then it sets flags and wakes the stored wakers.

use mio::event::Source;
use mio::{Events, Interest, Poll, Registry, Token};
use slab::Slab;
use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::Waker;
use std::time::{Duration, Instant};

const WAKE_TOKEN: Token = Token(usize::MAX);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    Read,
    Write,
}

/// Readiness state shared between the reactor and one I/O object.
#[derive(Default)]
pub(crate) struct ScheduledIo {
    read_ready: AtomicBool,
    write_ready: AtomicBool,
    read_waker: Mutex<Option<Waker>>,
    write_waker: Mutex<Option<Waker>>,
    /// Test seam: called by `poll_io` between `WouldBlock` and `park`.
    #[cfg(test)]
    pub(crate) before_park: crate::hooks::Hook<Direction>,
}

impl ScheduledIo {
    fn flag(&self, d: Direction) -> &AtomicBool {
        match d {
            Direction::Read => &self.read_ready,
            Direction::Write => &self.write_ready,
        }
    }

    fn slot(&self, d: Direction) -> &Mutex<Option<Waker>> {
        match d {
            Direction::Read => &self.read_waker,
            Direction::Write => &self.write_waker,
        }
    }

    /// Forget past readiness; called right before retrying the syscall.
    pub(crate) fn clear(&self, d: Direction) {
        self.flag(d).store(false, SeqCst);
    }

    /// Store the waker. Returns true if readiness arrived since `clear`, in which case the
    /// caller must retry instead of returning `Pending` (otherwise that event is lost:
    /// mio is edge-triggered).
    pub(crate) fn park(&self, d: Direction, waker: &Waker) -> bool {
        let mut slot = self.slot(d).lock().unwrap();
        match slot.as_ref() {
            Some(w) if w.will_wake(waker) => {}
            _ => *slot = Some(waker.clone()),
        }
        drop(slot);
        self.flag(d).load(SeqCst)
    }

    fn fire(&self, d: Direction) {
        self.flag(d).store(true, SeqCst);
        let w = self.slot(d).lock().unwrap().take();
        if let Some(w) = w {
            w.wake();
        }
    }
}

pub struct Reactor {
    poll: Mutex<(Poll, Events)>,
    registry: Registry,
    waker: mio::Waker,
    sources: Mutex<Slab<Arc<ScheduledIo>>>,
    timers: Mutex<BTreeMap<(Instant, u64), Waker>>,
    timer_seq: AtomicU64,
}

impl Reactor {
    pub fn new() -> io::Result<Arc<Self>> {
        let poll = Poll::new()?;
        let registry = poll.registry().try_clone()?;
        let waker = mio::Waker::new(poll.registry(), WAKE_TOKEN)?;
        Ok(Arc::new(Reactor {
            poll: Mutex::new((poll, Events::with_capacity(1024))),
            registry,
            waker,
            sources: Mutex::new(Slab::new()),
            timers: Mutex::new(BTreeMap::new()),
            timer_seq: AtomicU64::new(0),
        }))
    }

    pub(crate) fn register(
        &self,
        src: &mut impl Source,
        interest: Interest,
    ) -> io::Result<(usize, Arc<ScheduledIo>)> {
        let io = Arc::new(ScheduledIo::default());
        let token = self.sources.lock().unwrap().insert(io.clone());
        if let Err(e) = self.registry.register(src, Token(token), interest) {
            self.sources.lock().unwrap().remove(token);
            return Err(e);
        }
        Ok((token, io))
    }

    pub(crate) fn deregister(&self, src: &mut impl Source, token: usize) {
        let _ = self.registry.deregister(src);
        let mut s = self.sources.lock().unwrap();
        if s.contains(token) {
            s.remove(token);
        }
    }

    pub(crate) fn next_timer_id(&self) -> u64 {
        self.timer_seq.fetch_add(1, SeqCst)
    }

    /// Insert or refresh a timer. Wakes the poller if this is the new earliest deadline,
    /// because it may be sleeping in `epoll_wait` with a longer timeout.
    pub(crate) fn set_timer(&self, deadline: Instant, id: u64, waker: &Waker) {
        let mut t = self.timers.lock().unwrap();
        let key = (deadline, id);
        if let Some(w) = t.get_mut(&key) {
            if !w.will_wake(waker) {
                *w = waker.clone();
            }
            return;
        }
        t.insert(key, waker.clone());
        let earliest = t.keys().next() == Some(&key);
        drop(t);
        if earliest {
            self.notify();
        }
    }

    pub(crate) fn remove_timer(&self, deadline: Instant, id: u64) {
        self.timers.lock().unwrap().remove(&(deadline, id));
    }

    /// Interrupt a blocked `turn` from any thread.
    pub fn notify(&self) {
        let _ = self.waker.wake();
    }

    /// Wait for events (at most `max_wait`, or until the next timer), then wake whoever
    /// was waiting on them. Returns the number of wakers fired.
    pub fn turn(&self, max_wait: Option<Duration>) -> io::Result<usize> {
        let mut guard = self.poll.lock().unwrap();
        let (poll, events) = &mut *guard;

        let now = Instant::now();
        let next_timer = self.timers.lock().unwrap().keys().next().map(|(d, _)| *d);
        let timeout = match (next_timer.map(|d| d.saturating_duration_since(now)), max_wait) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };

        match poll.poll(events, timeout) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }

        let mut fired = 0;
        for ev in events.iter() {
            if ev.token() == WAKE_TOKEN {
                continue;
            }
            let io = self.sources.lock().unwrap().get(ev.token().0).cloned();
            let Some(io) = io else { continue };
            if ev.is_readable() || ev.is_read_closed() || ev.is_error() {
                io.fire(Direction::Read);
                fired += 1;
            }
            if ev.is_writable() || ev.is_write_closed() || ev.is_error() {
                io.fire(Direction::Write);
                fired += 1;
            }
        }
        drop(guard);

        // Expired timers: collect under the lock, wake outside it.
        let now = Instant::now();
        let due: Vec<Waker> = {
            let mut t = self.timers.lock().unwrap();
            let later = t.split_off(&(now, u64::MAX));
            std::mem::replace(&mut *t, later).into_values().collect()
        };
        fired += due.len();
        for w in due {
            w.wake();
        }
        Ok(fired)
    }
}
