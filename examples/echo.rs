//! TCP echo server. `cargo run --example echo -- [--local] [port]`
//! Try: `nc 127.0.0.1 7000`

use async_runtime::net::TcpListener;
use async_runtime::{spawn, LocalRuntime, Runtime};

async fn serve(port: u16) {
    let l = TcpListener::bind(("127.0.0.1", port)).expect("bind");
    println!("echo listening on {}", l.local_addr().unwrap());
    loop {
        let (s, peer) = match l.accept().await {
            Ok(x) => x,
            Err(e) => {
                eprintln!("accept: {e}");
                continue;
            }
        };
        spawn(async move {
            let mut buf = [0u8; 8192];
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
            println!("{peer} closed");
        });
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let local = args.iter().any(|a| a == "--local");
    let port = args.iter().find_map(|a| a.parse().ok()).unwrap_or(7000);
    if local {
        LocalRuntime::new().unwrap().block_on(serve(port));
    } else {
        Runtime::new(std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4))
            .unwrap()
            .block_on(serve(port));
    }
}
