//! Dropping a runtime cancels what is still running.

use async_runtime::net::TcpListener;
use async_runtime::time::sleep;
use async_runtime::{spawn, yield_now, JoinError, JoinHandle, LocalRuntime, Runtime};
use std::future::{pending, Future};
use std::io::{ErrorKind, Read};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

const LONG: Duration = Duration::from_secs(3600);

struct CountDrop(Arc<AtomicUsize>);

impl Drop for CountDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

/// The result a finished handle holds, without needing a runtime.
fn result_now<T>(h: JoinHandle<T>) -> Option<Result<T, JoinError>> {
    match pin!(h).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(r) => Some(r),
        Poll::Pending => None,
    }
}

#[test]
fn dropping_the_runtime_drops_sleeping_tasks() {
    let drops = Arc::new(AtomicUsize::new(0));
    let rt = Runtime::new(2).unwrap();
    for _ in 0..10 {
        let guard = CountDrop(drops.clone());
        rt.spawn(async move {
            let _guard = guard;
            sleep(LONG).await;
        });
    }
    rt.block_on(async { sleep(Duration::from_millis(50)).await }); // let them register their timers
    assert_eq!(drops.load(SeqCst), 0);
    drop(rt);
    assert_eq!(drops.load(SeqCst), 10);
}

#[test]
fn dropping_the_runtime_closes_connections_held_by_tasks() {
    let rt = Runtime::new(2).unwrap();
    let mut client = rt.block_on(async {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let (s, _) = l.accept().await.unwrap();
        spawn(async move {
            let _ = s.read(&mut [0; 16]).await; // the client never writes
        });
        sleep(Duration::from_millis(50)).await;
        client
    });
    drop(rt);
    client.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    match client.read(&mut [0; 1]) {
        Ok(0) => {}
        Err(e) if e.kind() == ErrorKind::ConnectionReset => {}
        r => panic!("the server side is still open: {r:?}"),
    }
}

#[test]
fn handles_of_cancelled_tasks_resolve() {
    let rt = Runtime::new(2).unwrap();
    let asleep = rt.spawn(async { sleep(LONG).await });
    let stuck = rt.spawn(pending::<()>());
    rt.block_on(async { sleep(Duration::from_millis(50)).await });
    drop(rt);
    assert!(result_now(asleep).expect("resolved").unwrap_err().is_cancelled());
    assert!(result_now(stuck).expect("resolved").unwrap_err().is_cancelled());

    let rt = LocalRuntime::new().unwrap();
    let stuck = rt.spawn(pending::<()>());
    rt.block_on(yield_now()); // poll it once
    let never_polled = rt.spawn(async {});
    drop(rt);
    assert!(result_now(stuck).expect("resolved").unwrap_err().is_cancelled());
    assert!(result_now(never_polled).expect("resolved").unwrap_err().is_cancelled());
}
