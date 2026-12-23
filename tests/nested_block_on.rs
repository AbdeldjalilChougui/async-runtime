//! `block_on` inside a runtime is refused instead of hanging.

use async_runtime::time::sleep;
use async_runtime::{join, spawn, spawn_local, LocalRuntime, Runtime};
use std::sync::mpsc;
use std::time::Duration;

/// Fail instead of hanging when the bug under test is a hang.
fn with_deadline(f: impl FnOnce() + Send + 'static) {
    let (tx, rx) = mpsc::channel();
    let t = std::thread::spawn(move || {
        f();
        let _ = tx.send(());
    });
    match rx.recv_timeout(Duration::from_secs(20)) {
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("test hung"),
        _ => t.join().unwrap_or_else(|p| std::panic::resume_unwind(p)),
    }
}

#[test]
#[should_panic(expected = "block_on called inside")]
fn nested_block_on_panics_on_local() {
    with_deadline(|| {
        let rt = LocalRuntime::new().unwrap();
        rt.block_on(async { rt.block_on(async {}) });
    });
}

#[test]
fn nested_block_on_panics_on_a_worker() {
    with_deadline(|| {
        let rt = Runtime::new(1).unwrap();
        let r = rt.block_on(async { spawn(async { LocalRuntime::new().unwrap().block_on(async {}) }).await });
        assert!(r.unwrap_err().to_string().contains("block_on called inside"));
    });
}

/// Without the check this hung: both main futures shared one id in the run queue, so the
/// inner loop took the wake-up meant for the outer one.
#[test]
fn nested_block_on_cannot_steal_the_outer_wakeup() {
    with_deadline(|| {
        let rt = LocalRuntime::new().unwrap();
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rt.block_on(async {
                let h = spawn_local(async {});
                join(
                    async {
                        let _ = h.await;
                    },
                    async { rt.block_on(sleep(Duration::from_millis(20))) },
                )
                .await
            })
        }));
        assert!(r.is_err());
        assert_eq!(rt.block_on(async { 7 }), 7, "usable again after the panic");
    });
}
