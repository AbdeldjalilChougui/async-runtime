//! `join` / `join_all`: poll several futures concurrently inside one task.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

enum MaybeDone<F: Future> {
    Pending(Pin<Box<F>>),
    Done(Option<F::Output>),
}

impl<F: Future> MaybeDone<F> {
    /// Poll if still pending; returns true once done.
    fn poll(&mut self, cx: &mut Context<'_>) -> bool {
        if let MaybeDone::Pending(f) = self {
            match f.as_mut().poll(cx) {
                Poll::Ready(v) => *self = MaybeDone::Done(Some(v)),
                Poll::Pending => return false,
            }
        }
        true
    }

    fn take(&mut self) -> F::Output {
        match self {
            MaybeDone::Done(v) => v.take().expect("output already taken"),
            MaybeDone::Pending(_) => unreachable!(),
        }
    }
}

pub struct Join2<A: Future, B: Future>(MaybeDone<A>, MaybeDone<B>);

// All state is boxed, so moving the combinator is fine.
impl<A: Future, B: Future> Unpin for Join2<A, B> {}

pub fn join<A: Future, B: Future>(a: A, b: B) -> Join2<A, B> {
    Join2(MaybeDone::Pending(Box::pin(a)), MaybeDone::Pending(Box::pin(b)))
}

impl<A: Future, B: Future> Future for Join2<A, B> {
    type Output = (A::Output, B::Output);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let a = self.0.poll(cx);
        let b = self.1.poll(cx);
        if a && b {
            Poll::Ready((self.0.take(), self.1.take()))
        } else {
            Poll::Pending
        }
    }
}

pub struct JoinAll<F: Future>(Vec<MaybeDone<F>>);

impl<F: Future> Unpin for JoinAll<F> {}

pub fn join_all<F: Future>(futs: impl IntoIterator<Item = F>) -> JoinAll<F> {
    JoinAll(futs.into_iter().map(|f| MaybeDone::Pending(Box::pin(f))).collect())
}

impl<F: Future> Future for JoinAll<F> {
    type Output = Vec<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut all = true;
        for f in self.0.iter_mut() {
            all &= f.poll(cx);
        }
        if all {
            Poll::Ready(self.0.iter_mut().map(MaybeDone::take).collect())
        } else {
            Poll::Pending
        }
    }
}
