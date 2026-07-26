use std::{
    io::{Read, Write},
    net::TcpStream,
    time::Duration,
};

use tinyweb::{Config, SseResponse};

mod common;
use common::{raw_request, start_server_graceful};

#[test]
fn test_shutdown_drains_sse() {
    let (port, stop_tx, join) = start_server_graceful(
        |_req| {
            SseResponse::new(|w| {
                while !w.is_shutdown() {
                    if w.keepalive().is_err() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
            })
        },
        Config::default(),
    );

    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    stream
        .write_all(b"GET /events HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut buf = [0u8; 1024];
    let n = stream.read(&mut buf).unwrap();
    let resp = String::from_utf8_lossy(&buf[..n]).to_lowercase();
    assert!(resp.contains("text/event-stream"), "resp: {}", resp);

    let start = std::time::Instant::now();
    stop_tx.send(()).unwrap();
    join.join().unwrap();
    // The handler polls is_shutdown, so the drain must beat the 2s timeout.
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "shutdown took {:?}",
        start.elapsed()
    );
}

#[test]
fn test_head_sse_sends_headers_only() {
    let (port, _stop_tx, _join) = start_server_graceful(
        |_req| {
            SseResponse::new(|w| {
                let _ = w.send("should not be sent");
            })
        },
        Config::default(),
    );

    let resp = raw_request(port, b"HEAD /events HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let lower = resp.to_lowercase();
    assert!(lower.contains("200"), "response: {}", resp);
    assert!(lower.contains("text/event-stream"), "response: {}", resp);
    assert!(!resp.contains("data:"), "response: {}", resp);
}
