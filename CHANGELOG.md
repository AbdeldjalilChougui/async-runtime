# Changelog

## 0.2.0

- Dropping a `Runtime` now drops its unfinished tasks. Before, a waiting task and the reactor
  kept each other alive, so destructors never ran and sockets stayed open. (#1)
- `block_on` panics when the thread is already inside a runtime. Before, it blocked a worker,
  or hung for good on `LocalRuntime`. (#2)
- A `JoinHandle` resolves with an error if its task is dropped before it finished. (#3)
- **Breaking:** the string inside `JoinError` is private. Use `is_panic()`, `is_cancelled()`
  and `to_string()`.
- CI: rustfmt, clippy, tests and the loom models.

## 0.1.1

- Deterministic lost-wake-up tests and a loom model of the park handshakes.

## 0.1.0

- First version: single-threaded and work-stealing executors, mio reactor, TCP, timers,
  `spawn`, `join`.
