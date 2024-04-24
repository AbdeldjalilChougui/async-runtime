# async-runtime

A small async runtime for Rust written from scratch: a single-threaded executor, a
multi-threaded work-stealing executor, wakers, an epoll reactor (through `mio`), async TCP,
timers, `spawn` and `join`. About 1 100 lines including comments, no `unsafe`.

## What it teaches

- What a `Waker` really is (here: an `Arc` implementing `std::task::Wake` that pushes a task
  id or task pointer onto a run queue) and why wakers must be `Send` even on one thread.
- How edge-triggered readiness turns `WouldBlock` into `Poll::Pending` without losing events.
- How a reactor doubles as the timer driver (`epoll_wait` timeout = next deadline).
- Work stealing with `crossbeam-deque`: local LIFO deques, a global injector, stealers,
  parking idle workers without lost wake-ups.

## Quick start

```sh
cargo test
cargo run --release --example echo -- 7000          # nc 127.0.0.1 7000
cargo run --release --example http -- 8080          # curl 127.0.0.1:8080
cargo run --release --example http -- --local 8080  # same, on the single-threaded runtime
cargo run --release --example bench                 # compare with Tokio
```

```rust
use async_runtime::{net::TcpListener, spawn, time::sleep, Runtime};

let rt = Runtime::new(4)?;
rt.block_on(async {
    let l = TcpListener::bind("127.0.0.1:7000")?;
    loop {
        let (s, _) = l.accept().await?;
        spawn(async move {
            let mut buf = [0; 1024];
            while let Ok(n @ 1..) = s.read(&mut buf).await {
                sleep(std::time::Duration::from_millis(1)).await;
                if s.write_all(&buf[..n]).await.is_err() { break }
            }
        });
    }
})
```

## How it works

- `reactor.rs`: one `mio::Poll` plus a `BTreeMap<(Instant, id), Waker>` of timers. Each
  registered socket gets a `ScheduledIo` (read/write readiness flag + waker slot). `turn()`
  waits for events, the next timer or a `mio::Waker` notification, then fires wakers.
- `net.rs`: `poll_io` is the core loop: clear the flag, try the syscall, on `WouldBlock`
  store the waker and **re-check the flag** (an event may have landed in between), else
  return `Pending`. `TcpListener::accept`, `TcpStream::{connect, read, write, write_all,
  read_exact}` are built on it. Methods take `&self`, so a stream can be shared.
- `local.rs`: `LocalRuntime`. Tasks (may be `!Send`) live in a thread-local slab; the run
  queue is a `Mutex<VecDeque<usize>>`. When the queue is empty the executor thread sets a
  `parked` flag, re-checks the queue and blocks in `reactor.turn()`. Wakers from other
  threads write to the eventfd only when `parked` is set.
- `multi.rs`: `Runtime`. Tasks are `Arc<Task>` with a `scheduled` flag so many wakes enqueue
  once. A wake on a worker thread pushes to that worker's deque; anywhere else it goes to the
  injector. Idle workers pop local → injector batch → steal from siblings → register as a
  sleeper, re-check, `park_timeout`. A dedicated thread runs the reactor. `block_on` parks
  the calling thread between polls.
- `task.rs`: `JoinHandle<T>` resolves to `Result<T, JoinError>`; panics inside a task are
  caught with `catch_unwind` so workers survive.
- `time.rs`: `sleep`, `sleep_until`, `timeout`. A dropped `Sleep` removes its timer.
- `join.rs`: `join(a, b)` and `join_all(iter)`.

## Tests

`cargo test` (17 tests in `tests/runtime.rs`): cross-thread wakeups on both runtimes,
"100 wakes before a poll runs the task at most a couple of times", `yield_now` interleaving
order, timers firing in deadline order on both runtimes, sleep accuracy, `timeout`,
cancelled timers not keeping the runtime alive, `join` concurrency, panics → `JoinError`,
work actually being stolen (tasks run on more than one worker), 10 000 spawned tasks,
100 concurrent async echo clients (multi) and 50 (local), blocking std clients, connection
refused, EOF after `shutdown(Write)`.

## Benchmark vs Tokio

`cargo run --release --example bench`, 4 workers each, on an 8-thread laptop, client
threads on the same machine (so treat it as rough):

| test | async-runtime | Tokio 1.x |
|---|---|---|
| spawn + yield once, 200 000 tasks | 916 ms | 332 ms |
| HTTP keep-alive, 1 connection | 8 633 req/s | 12 855 req/s |
| HTTP keep-alive, 32 connections | 30 540 req/s | 38 199 req/s |

Tokio wins, as expected. The main reasons: the reactor runs on its own thread, so every I/O
wake-up is a cross-thread hand-off through the global injector (Tokio drives the reactor
from a worker and keeps the woken task local, with a LIFO slot); every schedule takes the
sleepers mutex; and task allocation is a `Box` plus an `Arc` plus a `Mutex` per task.

## Status / limitations

Learning project; use Tokio for real work.
- Linux/macOS via mio; tested on Linux only. TCP only (no UDP, no Unix sockets, no files).
- No `AsyncRead`/`AsyncWrite` trait impls, so it does not plug into the futures/hyper ecosystem.
- No cooperative budgeting: a task that never yields hogs its worker.
- `block_on` on `Runtime` polls the main future on the caller thread; nested `block_on`
  is not detected.
- Tasks that never finish are leaked at shutdown rather than cancelled cleanly.
- Timers are a `BTreeMap`, not a hierarchical wheel; fine for thousands, not millions.

## License

MIT, see [LICENSE](LICENSE).
