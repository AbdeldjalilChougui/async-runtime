//! `JoinHandle`: the receiving half of a spawned task's result, plus panic capture.

use std::fmt;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

/// Why a task has no output: it panicked, or it was dropped before it finished.
#[derive(Debug, Clone)]
pub struct JoinError(Repr);

#[derive(Debug, Clone)]
enum Repr {
    /// Holds the panic message when it was a string.
    Panicked(String),
    Cancelled,
}

impl JoinError {
    /// The task panicked. The message is part of the `Display` output.
    pub fn is_panic(&self) -> bool {
        matches!(self.0, Repr::Panicked(_))
    }

    /// The task was dropped before it finished, because its runtime was dropped.
    pub fn is_cancelled(&self) -> bool {
        matches!(self.0, Repr::Cancelled)
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Repr::Panicked(msg) => write!(f, "task panicked: {msg}"),
            Repr::Cancelled => f.write_str("task was dropped before it finished"),
        }
    }
}

impl std::error::Error for JoinError {}

struct JoinState<T> {
    result: Option<Result<T, JoinError>>,
    waker: Option<Waker>,
}

/// Awaiting it yields the task's output. Dropping it detaches the task.
pub struct JoinHandle<T> {
    state: Arc<Mutex<JoinState<T>>>,
}

impl<T> JoinHandle<T> {
    /// True once the task has finished (successfully or by panicking).
    pub fn is_finished(&self) -> bool {
        self.state.lock().unwrap().result.is_some()
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut s = self.state.lock().unwrap();
        match s.result.take() {
            Some(r) => Poll::Ready(r),
            None => {
                s.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

fn panic_message(p: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "<non-string panic>".into()
    }
}

/// Polls the inner future, turning a panic into `Err(JoinError)`.
struct CatchUnwind<F>(Pin<Box<F>>);

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = self.0.as_mut();
        match catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
            Err(p) => Poll::Ready(Err(JoinError(Repr::Panicked(panic_message(p))))),
        }
    }
}

/// The sending half of a `JoinHandle`. It lives inside the task, so if the task is dropped
/// before it finished, the handle resolves with an error instead of waiting forever.
struct Completer<T> {
    state: Arc<Mutex<JoinState<T>>>,
    completed: bool,
}

impl<T> Completer<T> {
    fn complete(&mut self, r: Result<T, JoinError>) {
        self.completed = true;
        let w = {
            let mut s = self.state.lock().unwrap();
            s.result = Some(r);
            s.waker.take()
        };
        if let Some(w) = w {
            w.wake();
        }
    }
}

impl<T> Drop for Completer<T> {
    fn drop(&mut self) {
        if !self.completed {
            self.complete(Err(JoinError(Repr::Cancelled)));
        }
    }
}

/// Wrap a future so that it reports its output to a `JoinHandle`.
pub(crate) fn wrap<F: Future>(f: F) -> (impl Future<Output = ()>, JoinHandle<F::Output>) {
    let state = Arc::new(Mutex::new(JoinState { result: None, waker: None }));
    let mut completer = Completer { state: state.clone(), completed: false };
    let task = async move {
        let r = CatchUnwind(Box::pin(f)).await;
        completer.complete(r);
    };
    (task, JoinHandle { state })
}
