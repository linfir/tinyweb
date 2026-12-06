//! A server started on demand by systemd socket activation, which exits when unused.
//!
//! systemd keeps listening while the server is down, and starts it again on the next
//! connection; connections arriving as it exits stay queued for the next instance.
//!
//! With these two user units in `~/.config/systemd/user/`:
//!
//! ```text
//! # tinyweb.socket
//! [Socket]
//! ListenStream=127.0.0.1:8080
//!
//! [Install]
//! WantedBy=sockets.target
//!
//! # tinyweb.service
//! [Service]
//! ExecStart=/path/to/tinyweb/target/debug/examples/socket_activation
//! Environment=RUST_LOG=info
//! ```
//!
//! run `cargo build --example socket_activation`, then
//! `systemctl --user daemon-reload && systemctl --user start tinyweb.socket`,
//! and follow it with `journalctl --user -fu tinyweb`.
//!
//! Without systemd, it binds 127.0.0.1:8080 itself; `systemfd` can also pass it a socket:
//! `systemfd --no-pid -s http::8080 -- cargo run --example socket_activation`.

use std::{net::TcpListener, sync::mpsc, time::Duration};

use listenfd::ListenFd;
use tinyweb::{Config, ContentType, Request, Response};

fn main() {
    env_logger::init();

    let listener = match ListenFd::from_env().take_tcp_listener(0) {
        Ok(Some(listener)) => listener,
        Ok(None) => TcpListener::bind("127.0.0.1:8080").unwrap_or_else(|e| {
            eprintln!("bind: {e}");
            std::process::exit(1);
        }),
        Err(e) => {
            eprintln!("socket passed by systemd: {e}");
            std::process::exit(1);
        }
    };

    let mut config = Config::default();
    // Idle keep-alive connections count as in use, so they delay the stop.
    config.idle_timeout = Duration::from_secs(5);
    config.stop_when_idle = Some(Duration::from_secs(10));

    // Never sent to, but kept alive: dropping it would stop the server at once.
    let (_stop_tx, stop_rx) = mpsc::channel::<()>();

    tinyweb::serve_graceful(
        listener,
        config,
        |_req: &Request| Response::ok(ContentType::PLAIN, "Hello!\n"),
        stop_rx,
    );
}
