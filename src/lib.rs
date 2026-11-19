//! A small async runtime written from scratch, for learning.
//!
//! - [`LocalRuntime`]: single-threaded executor; the executor thread also drives the reactor.
//! - [`Runtime`]: multi-threaded work-stealing executor with a dedicated reactor thread.
//! - [`net`]: async `TcpListener` / `TcpStream` over mio (epoll).
//! - [`time`]: `sleep`, `sleep_until`, `timeout`.
//! - [`spawn`], [`spawn_local`], [`join`], [`join_all`].

mod context;
#[cfg(test)]
mod hooks;
pub mod join;
pub mod local;
pub mod multi;
pub mod net;
pub mod reactor;
mod task;
pub mod time;

#[cfg(test)]
mod lost_wakeup_tests;

pub use context::{spawn, spawn_local};
pub use join::{join, join_all};
pub use local::LocalRuntime;
pub use multi::Runtime;
pub use task::{JoinError, JoinHandle};

/// Give other tasks a chance to run: returns `Pending` once after waking itself.
pub async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await
}
