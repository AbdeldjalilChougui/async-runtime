//! Timers. A `Sleep` registers `(deadline, id) -> waker` in the reactor's ordered map; the
//! reactor uses the earliest deadline as its `epoll_wait` timeout.

use crate::context;
use crate::reactor::Reactor;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

pub struct Sleep {
    deadline: Instant,
    id: u64,
    registered: bool,
    reactor: Arc<Reactor>,
}

pub fn sleep(d: Duration) -> Sleep {
    sleep_until(Instant::now() + d)
}

pub fn sleep_until(deadline: Instant) -> Sleep {
    let reactor = context::reactor();
    Sleep { deadline, id: reactor.next_timer_id(), registered: false, reactor }
}

impl Sleep {
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if Instant::now() >= self.deadline {
            if self.registered {
                self.reactor.remove_timer(self.deadline, self.id);
                self.registered = false;
            }
            return Poll::Ready(());
        }
        self.reactor.set_timer(self.deadline, self.id, cx.waker());
        self.registered = true;
        Poll::Pending
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        if self.registered {
            self.reactor.remove_timer(self.deadline, self.id);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed;

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("deadline elapsed")
    }
}

impl std::error::Error for Elapsed {}

pub struct Timeout<F> {
    fut: Pin<Box<F>>,
    sleep: Sleep,
}

/// Run `f`, giving up after `d`.
pub fn timeout<F: Future>(d: Duration, f: F) -> Timeout<F> {
    Timeout { fut: Box::pin(f), sleep: sleep(d) }
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Poll::Ready(v) = self.fut.as_mut().poll(cx) {
            return Poll::Ready(Ok(v));
        }
        match Pin::new(&mut self.sleep).poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(Elapsed)),
            Poll::Pending => Poll::Pending,
        }
    }
}
