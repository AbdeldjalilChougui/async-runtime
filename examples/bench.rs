//! Rough comparison with Tokio. `cargo run --release --example bench`
//!
//! 1. spawn/yield: spawn N tasks that each yield once, await them all.
//! 2. HTTP: the same keep-alive "hello" server on each runtime, hammered for a few
//!    seconds by blocking client threads (one request in flight per connection).

use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

const RESPONSE: &[u8] =
    b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 13\r\n\r\nHello, world!";
const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";
const TASKS: usize = 200_000;

fn workers() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).min(4)
}

fn count_requests(buf: &mut Vec<u8>) -> usize {
    let mut n = 0;
    while let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
        buf.drain(..p + 4);
        n += 1;
    }
    n
}

fn spawn_ours() -> Duration {
    let rt = async_runtime::Runtime::new(workers()).unwrap();
    let t = Instant::now();
    rt.block_on(async {
        let hs: Vec<_> = (0..TASKS)
            .map(|i| {
                async_runtime::spawn(async move {
                    async_runtime::yield_now().await;
                    i
                })
            })
            .collect();
        for h in hs {
            h.await.unwrap();
        }
    });
    t.elapsed()
}

fn spawn_tokio() -> Duration {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(workers()).build().unwrap();
    let t = Instant::now();
    rt.block_on(async {
        let hs: Vec<_> = (0..TASKS)
            .map(|i| {
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    i
                })
            })
            .collect();
        for h in hs {
            h.await.unwrap();
        }
    });
    t.elapsed()
}

fn server_ours() -> (SocketAddr, Box<dyn FnOnce()>) {
    let rt = Arc::new(async_runtime::Runtime::new(workers()).unwrap());
    let addr = rt.block_on(async {
        let l = async_runtime::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let a = l.local_addr().unwrap();
        async_runtime::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                async_runtime::spawn(async move {
                    let _ = s.set_nodelay(true);
                    let (mut buf, mut chunk) = (Vec::new(), [0u8; 4096]);
                    loop {
                        let n = match s.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&chunk[..n]);
                        let k = count_requests(&mut buf);
                        if s.write_all(&RESPONSE.repeat(k)).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        a
    });
    (addr, Box::new(move || drop(rt)))
}

fn server_tokio() -> (SocketAddr, Box<dyn FnOnce()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let rt =
        tokio::runtime::Builder::new_multi_thread().worker_threads(workers()).enable_all().build().unwrap();
    let addr = rt.block_on(async {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = l.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                tokio::spawn(async move {
                    let _ = s.set_nodelay(true);
                    let (mut buf, mut chunk) = (Vec::new(), [0u8; 4096]);
                    loop {
                        let n = match s.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&chunk[..n]);
                        let k = count_requests(&mut buf);
                        if s.write_all(&RESPONSE.repeat(k)).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        a
    });
    (addr, Box::new(move || rt.shutdown_background()))
}

fn hammer(addr: SocketAddr, conns: usize, dur: Duration) -> f64 {
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let ts: Vec<_> = (0..conns)
        .map(|_| {
            let (stop, done) = (stop.clone(), done.clone());
            std::thread::spawn(move || {
                let mut s = std::net::TcpStream::connect(addr).unwrap();
                s.set_nodelay(true).unwrap();
                let mut buf = [0u8; 4096];
                while !stop.load(SeqCst) {
                    s.write_all(REQUEST).unwrap();
                    let mut got = 0;
                    while got < RESPONSE.len() {
                        got += s.read(&mut buf).unwrap();
                    }
                    done.fetch_add(1, SeqCst);
                }
            })
        })
        .collect();
    let t = Instant::now();
    std::thread::sleep(dur);
    stop.store(true, SeqCst);
    for th in ts {
        th.join().unwrap();
    }
    done.load(SeqCst) as f64 / t.elapsed().as_secs_f64()
}

fn main() {
    println!("workers: {}", workers());
    println!("spawn+yield {TASKS} tasks: async-runtime {:?}, tokio {:?}", spawn_ours(), spawn_tokio());
    for conns in [1, 32] {
        let (a, stop) = server_ours();
        let ours = hammer(a, conns, Duration::from_secs(3));
        stop();
        let (a, stop) = server_tokio();
        let tok = hammer(a, conns, Duration::from_secs(3));
        stop();
        println!("http {conns:>2} conns: async-runtime {ours:>9.0} req/s, tokio {tok:>9.0} req/s");
    }
}
