//! Executor, waker, timer and TCP tests for both runtimes.

use async_runtime::net::{TcpListener, TcpStream};
use async_runtime::time::{sleep, timeout};
use async_runtime::{join, join_all, spawn, spawn_local, yield_now, LocalRuntime, Runtime};
use std::future::{poll_fn, Future};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

/// A one-shot signal completed by a plain OS thread: tests cross-thread wakeups.
#[derive(Default)]
struct Signal {
    state: Mutex<(bool, Option<Waker>)>,
}

impl Signal {
    fn set(&self) {
        let w = {
            let mut s = self.state.lock().unwrap();
            s.0 = true;
            s.1.take()
        };
        if let Some(w) = w {
            w.wake();
        }
    }

    fn wait(&self) -> impl Future<Output = ()> + '_ {
        poll_fn(|cx| {
            let mut s = self.state.lock().unwrap();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
    }
}

fn multi() -> Runtime {
    Runtime::new(4).unwrap()
}

#[test]
fn local_block_on_and_spawn_local() {
    let rt = LocalRuntime::new().unwrap();
    let out = rt.block_on(async {
        let rc = std::rc::Rc::new(5); // !Send is fine on the local runtime
        let rc2 = rc.clone();
        let h = spawn_local(async move { *rc2 * 2 });
        h.await.unwrap() + *rc
    });
    assert_eq!(out, 15);
    assert_eq!(rt.live_tasks(), 0);
}

#[test]
fn local_wakeup_from_other_thread() {
    let rt = LocalRuntime::new().unwrap();
    let sig = Arc::new(Signal::default());
    let s2 = sig.clone();
    let t = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        s2.set();
    });
    let start = Instant::now();
    rt.block_on(sig.wait());
    assert!(start.elapsed() >= Duration::from_millis(45));
    t.join().unwrap();
}

#[test]
fn multi_wakeup_from_other_thread_inside_task() {
    let rt = multi();
    let sig = Arc::new(Signal::default());
    let s2 = sig.clone();
    let h = rt.spawn(async move {
        s2.wait().await;
        42
    });
    std::thread::sleep(Duration::from_millis(30));
    assert!(!h.is_finished());
    sig.set();
    assert_eq!(rt.block_on(h).unwrap(), 42);
}

#[test]
fn many_wakes_poll_once_each_time() {
    // Waking the same task many times before it runs must not run it many times.
    let rt = multi();
    let polls = Arc::new(AtomicUsize::new(0));
    let p = polls.clone();
    let out = rt.block_on(async move {
        spawn(async move {
            let mut first = true;
            poll_fn(|cx| {
                p.fetch_add(1, SeqCst);
                if first {
                    first = false;
                    for _ in 0..100 {
                        cx.waker().wake_by_ref();
                    }
                    Poll::Pending
                } else {
                    Poll::Ready(7)
                }
            })
            .await
        })
        .await
    });
    assert_eq!(out.unwrap(), 7);
    assert!(polls.load(SeqCst) <= 3, "polled {} times", polls.load(SeqCst));
}

#[test]
fn yield_now_interleaves_on_local() {
    let rt = LocalRuntime::new().unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    rt.block_on(async {
        let mut hs = Vec::new();
        for id in 0..2 {
            let log = log.clone();
            hs.push(spawn_local(async move {
                for i in 0..3 {
                    log.lock().unwrap().push((id, i));
                    yield_now().await;
                }
            }));
        }
        join_all(hs).await;
    });
    let log = log.lock().unwrap();
    assert_eq!(*log, vec![(0, 0), (1, 0), (0, 1), (1, 1), (0, 2), (1, 2)]);
}

#[test]
fn timers_fire_in_deadline_order() {
    for local in [true, false] {
        let order = Arc::new(Mutex::new(Vec::new()));
        let o = order.clone();
        let work = async move {
            let mut hs = Vec::new();
            for ms in [80u64, 10, 50, 30, 0, 60] {
                let o = o.clone();
                hs.push(spawn(async move {
                    sleep(Duration::from_millis(ms)).await;
                    o.lock().unwrap().push(ms);
                }));
            }
            join_all(hs).await;
        };
        let start = Instant::now();
        if local {
            LocalRuntime::new().unwrap().block_on(work);
        } else {
            multi().block_on(work);
        }
        let el = start.elapsed();
        assert!(el >= Duration::from_millis(80) && el < Duration::from_millis(500), "{el:?}");
        assert_eq!(*order.lock().unwrap(), vec![0, 10, 30, 50, 60, 80]);
    }
}

#[test]
fn sleep_is_accurate_and_timeout_works() {
    let rt = LocalRuntime::new().unwrap();
    rt.block_on(async {
        let t = Instant::now();
        sleep(Duration::from_millis(40)).await;
        let el = t.elapsed();
        assert!(el >= Duration::from_millis(40) && el < Duration::from_millis(200), "{el:?}");

        let r = timeout(Duration::from_millis(20), sleep(Duration::from_secs(10))).await;
        assert!(r.is_err());
        let r = timeout(Duration::from_millis(200), async { 3 }).await;
        assert_eq!(r, Ok(3));
    });
}

#[test]
fn dropped_sleep_does_not_wake_reactor_forever() {
    // A cancelled 10 s timer must not keep block_on alive.
    let rt = LocalRuntime::new().unwrap();
    let t = Instant::now();
    rt.block_on(async {
        let _ = timeout(Duration::from_millis(10), sleep(Duration::from_secs(10))).await;
    });
    assert!(t.elapsed() < Duration::from_secs(1));
}

#[test]
fn join_runs_concurrently() {
    let rt = multi();
    let t = Instant::now();
    let (a, b) = rt.block_on(join(
        async {
            sleep(Duration::from_millis(60)).await;
            1
        },
        async {
            sleep(Duration::from_millis(60)).await;
            2
        },
    ));
    assert_eq!((a, b), (1, 2));
    assert!(t.elapsed() < Duration::from_millis(110));
}

#[test]
fn panicking_task_reports_join_error_and_runtime_survives() {
    let rt = multi();
    let r = rt.block_on(async { spawn(async { panic!("boom") }).await });
    let e: async_runtime::JoinError = r.unwrap_err();
    assert!(e.is_panic() && !e.is_cancelled());
    assert!(e.to_string().contains("boom"));
    assert_eq!(rt.block_on(async { spawn(async { 1 }).await.unwrap() }), 1);
}

#[test]
fn work_is_stolen_across_workers() {
    let rt = multi();
    let threads = Arc::new(Mutex::new(std::collections::HashSet::new()));
    let th = threads.clone();
    rt.block_on(async move {
        // All 64 tasks are spawned from one worker, so they land in its local deque;
        // other workers only get them by stealing.
        spawn(async move {
            let hs: Vec<_> = (0..64)
                .map(|_| {
                    let th = th.clone();
                    spawn(async move {
                        std::thread::sleep(Duration::from_millis(2)); // "CPU work"
                        th.lock().unwrap().insert(std::thread::current().id());
                    })
                })
                .collect();
            join_all(hs).await;
        })
        .await
        .unwrap();
    });
    let n = threads.lock().unwrap().len();
    if std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1) > 1 {
        assert!(n > 1, "only {n} worker(s) ran tasks");
        assert!(rt.steal_count() > 0);
    }
    assert_eq!(rt.live_tasks(), 0);
}

#[test]
fn spawn_many_tasks() {
    let rt = multi();
    let n = Arc::new(AtomicUsize::new(0));
    let n2 = n.clone();
    rt.block_on(async move {
        let hs: Vec<_> = (0..10_000)
            .map(|_| {
                let n = n2.clone();
                spawn(async move {
                    yield_now().await;
                    n.fetch_add(1, SeqCst);
                })
            })
            .collect();
        for h in hs {
            h.await.unwrap();
        }
    });
    assert_eq!(n.load(SeqCst), 10_000);
}

async fn echo_server(l: TcpListener) {
    loop {
        let (s, _) = l.accept().await.unwrap();
        spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                match s.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if s.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }
}

async fn echo_clients(addr: std::net::SocketAddr, clients: usize, rounds: usize) -> usize {
    let hs: Vec<_> = (0..clients)
        .map(|c| {
            spawn(async move {
                let s = TcpStream::connect(addr).await.unwrap();
                let mut ok = 0;
                for r in 0..rounds {
                    let msg = format!("client {c} round {r} {}", "x".repeat(c * 37 % 3000));
                    s.write_all(msg.as_bytes()).await.unwrap();
                    let mut back = vec![0u8; msg.len()];
                    s.read_exact(&mut back).await.unwrap();
                    assert_eq!(back, msg.as_bytes());
                    ok += 1;
                }
                ok
            })
        })
        .collect();
    join_all(hs).await.into_iter().map(|r| r.unwrap()).sum()
}

#[test]
fn concurrent_tcp_echo_multi() {
    let rt = multi();
    let total = rt.block_on(async {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        spawn(echo_server(l));
        echo_clients(addr, 100, 20).await
    });
    assert_eq!(total, 2000);
}

#[test]
fn concurrent_tcp_echo_local() {
    let rt = LocalRuntime::new().unwrap();
    let total = rt.block_on(async {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        spawn(echo_server(l));
        echo_clients(addr, 50, 20).await
    });
    assert_eq!(total, 1000);
}

#[test]
fn std_clients_against_runtime_server() {
    // Blocking clients from OS threads: the server must make progress on all of them.
    use std::io::{Read, Write};
    let rt = multi();
    let addr = rt.block_on(async {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let a = l.local_addr().unwrap();
        spawn(echo_server(l));
        a
    });
    let ts: Vec<_> = (0..16)
        .map(|i| {
            std::thread::spawn(move || {
                let mut s = std::net::TcpStream::connect(addr).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let msg = format!("hello {i}");
                s.write_all(msg.as_bytes()).unwrap();
                let mut b = vec![0; msg.len()];
                s.read_exact(&mut b).unwrap();
                assert_eq!(b, msg.as_bytes());
            })
        })
        .collect();
    for t in ts {
        t.join().unwrap();
    }
}

#[test]
fn connect_refused_is_an_error() {
    let rt = LocalRuntime::new().unwrap();
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    }; // listener dropped: nothing listens there now
    let r = rt.block_on(TcpStream::connect(([127, 0, 0, 1], port).into()));
    assert!(r.is_err());
}

#[test]
fn eof_after_peer_shutdown() {
    let rt = multi();
    rt.block_on(async {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        let srv = spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let mut all = Vec::new();
            let mut buf = [0; 64];
            loop {
                let n = s.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                all.extend_from_slice(&buf[..n]);
            }
            all
        });
        let c = TcpStream::connect(addr).await.unwrap();
        c.write_all(b"bye").await.unwrap();
        c.shutdown_write().unwrap();
        assert_eq!(srv.await.unwrap(), b"bye");
    });
}
