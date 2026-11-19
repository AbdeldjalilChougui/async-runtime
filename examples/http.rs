//! Tiny keep-alive HTTP/1.1 server answering every request with "Hello, world!".
//! `cargo run --release --example http -- [--local] [port]` then `curl -v 127.0.0.1:8080/`

use async_runtime::net::{TcpListener, TcpStream};
use async_runtime::{spawn, LocalRuntime, Runtime};

const RESPONSE: &[u8] =
    b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 13\r\n\r\nHello, world!";

/// Handles pipelined GETs: one response per "\r\n\r\n" seen. Bodies are not supported.
async fn conn(s: TcpStream) {
    let _ = s.set_nodelay(true);
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    loop {
        let n = match s.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        buf.extend_from_slice(&chunk[..n]);
        let mut out = Vec::new();
        while let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            buf.drain(..pos + 4);
            out.extend_from_slice(RESPONSE);
        }
        if buf.len() > 64 * 1024 {
            return; // header too large
        }
        if !out.is_empty() && s.write_all(&out).await.is_err() {
            return;
        }
    }
}

async fn serve(port: u16) {
    let l = TcpListener::bind(("127.0.0.1", port)).expect("bind");
    println!("http listening on http://{}", l.local_addr().unwrap());
    while let Ok((s, _)) = l.accept().await {
        spawn(conn(s));
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let port = args.iter().find_map(|a| a.parse().ok()).unwrap_or(8080);
    if args.iter().any(|a| a == "--local") {
        LocalRuntime::new().unwrap().block_on(serve(port));
    } else {
        Runtime::new(std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4))
            .unwrap()
            .block_on(serve(port));
    }
}
