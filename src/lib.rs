#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(feature = "ws")]
mod base64;
mod date;
mod enc;
mod generated;
mod request;
mod response;
mod server;
#[cfg(feature = "ws")]
mod sha1;
#[cfg(feature = "sse")]
mod sse;
mod threadpool;
mod types;
#[cfg(feature = "ws")]
mod ws;

#[cfg(feature = "sse")]
pub use crate::sse::{SseResponse, SseWriter};
#[cfg(feature = "ws")]
pub use crate::ws::{Message, Recv, WebSocket, WsResponse};
pub use crate::{
    request::Request,
    response::Response,
    server::{AnyResponse, Config, serve, serve_graceful},
    types::*,
};
