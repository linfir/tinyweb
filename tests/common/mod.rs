#![allow(dead_code)]

use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    thread::JoinHandle,
    time::Duration,
};

use tinyweb::{AnyResponse, Config, Request, Response};

pub fn start_server<F>(handler: F, config: Config) -> u16
where
    F: Fn(&Request) -> Response + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        tinyweb::serve(listener, config, handler);
    });
    std::thread::sleep(Duration::from_millis(100));
    port
}

pub fn start_server_graceful<F, R>(
    handler: F,
    config: Config,
) -> (u16, mpsc::Sender<()>, JoinHandle<()>)
where
    F: Fn(&Request) -> R + Send + Sync + 'static,
    R: Into<AnyResponse>,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop_tx, stop_rx) = mpsc::channel::<()>();
    let join = std::thread::spawn(move || {
        tinyweb::serve_graceful(listener, config, handler, stop_rx);
    });
    std::thread::sleep(Duration::from_millis(100));
    (port, stop_tx, join)
}

pub fn raw_request(port: u16, request: &[u8]) -> String {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    stream.write_all(request).unwrap();
    stream.shutdown(std::net::Shutdown::Write).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

pub fn status_line(response: &str) -> &str {
    response.lines().next().unwrap_or("")
}
