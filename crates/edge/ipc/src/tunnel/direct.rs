//! Direct pipe: `GET /ws/c` on the phone listener (LAN, Tailscale).

use super::TunnelHost;
use super::pipe::{PipeSink, PipeSource, RecordPipe};
use super::routes::kind_of;
use crate::http_util::{HeaderProfile, RespBody, upgrade_websocket};
use hrn_edge_e2ee::record::MAX_FRAME;
use hrn_edge_http::{UpgradedWsReader, UpgradedWsWriter, WsEvent, WsFrame, WsOpcode};
use hrn_kernel::{HrnError, Result};
use http::{Request, Response};
use hyper::body::Incoming;
use std::net::IpAddr;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Largest WebSocket message accepted on `/ws/c`: one record frame.
const MAX_MESSAGE: usize = MAX_FRAME;

/// Upgrade `req` and run a tunnel session on it.
pub(crate) fn upgrade(
    host: Arc<TunnelHost>,
    peer: Option<IpAddr>,
    req: Request<Incoming>,
) -> Response<RespBody> {
    let (resp, on_upgrade) = match upgrade_websocket(req, HeaderProfile::Web) {
        Ok(pair) => pair,
        Err(resp) => return *resp,
    };
    let route = peer.map_or("lan", kind_of);
    tokio::spawn(async move {
        let Ok(upgraded) = on_upgrade.await else {
            return;
        };
        let (reader, writer) = hrn_edge_http::split_upgraded_ws(upgraded, MAX_MESSAGE);
        host.serve(DirectPipe::new(reader, writer), route).await;
    });
    resp
}

/// A server-side WebSocket as a [`RecordPipe`]. Pings and the phone's text `"ping"` are
/// answered here and never reach the session.
pub struct DirectPipe {
    reader: UpgradedWsReader,
    writer: Arc<Mutex<UpgradedWsWriter>>,
}

impl DirectPipe {
    /// Wrap an upgraded socket.
    pub fn new(reader: UpgradedWsReader, writer: UpgradedWsWriter) -> Self {
        Self {
            reader,
            writer: Arc::new(Mutex::new(writer)),
        }
    }
}

/// Receiving half of [`DirectPipe`].
pub struct DirectSource {
    reader: UpgradedWsReader,
    writer: Arc<Mutex<UpgradedWsWriter>>,
}

/// Sending half of [`DirectPipe`].
pub struct DirectSink {
    writer: Arc<Mutex<UpgradedWsWriter>>,
    closed: bool,
}

impl RecordPipe for DirectPipe {
    type Source = DirectSource;
    type Sink = DirectSink;

    fn split(self) -> (DirectSource, DirectSink) {
        (
            DirectSource {
                reader: self.reader,
                writer: Arc::clone(&self.writer),
            },
            DirectSink {
                writer: self.writer,
                closed: false,
            },
        )
    }
}

impl PipeSource for DirectSource {
    async fn recv(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            match self.reader.next_event().await? {
                WsEvent::Binary(frame) => return Ok(Some(frame)),
                WsEvent::Text(t) if t == "ping" => {
                    self.writer.lock().await.send_text("pong").await?;
                }
                WsEvent::Text(_) => {
                    return Err(HrnError::Tool("text frame on /ws/c".to_owned()));
                }
                WsEvent::Ping(payload) => {
                    self.writer.lock().await.send_pong(&payload).await?;
                }
                WsEvent::Closed => return Ok(None),
            }
        }
    }
}

impl PipeSink for DirectSink {
    async fn send(&mut self, frame: Vec<u8>) -> Result<()> {
        if self.closed {
            return Err(HrnError::Io("pipe closed".to_owned()));
        }
        self.writer.lock().await.send_binary(&frame).await
    }

    async fn close(&mut self, code: u16) {
        if self.closed {
            return;
        }
        self.closed = true;
        let frame = WsFrame {
            fin: true,
            opcode: WsOpcode::Close,
            payload: code.to_be_bytes().to_vec(),
        };
        let _ = self.writer.lock().await.send_frame(&frame).await;
    }
}
