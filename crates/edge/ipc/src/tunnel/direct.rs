//! Direct pipe: `GET /ws/c` on the phone listener (LAN, Tailscale).

use super::TunnelHost;
use super::pipe::{PipeSink, PipeSource, RecordPipe};
use super::routes::kind_of;
use crate::http_util::{HeaderProfile, RespBody, json_error, upgrade_websocket};
use hrn_edge_e2ee::record::MAX_FRAME;
use hrn_edge_http::{UpgradedWsReader, UpgradedWsWriter, WsEvent, WsFrame, WsOpcode};
use hrn_kernel::{HrnError, Result};
use http::{Request, Response, StatusCode};
use hyper::body::Incoming;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};

/// Largest WebSocket message accepted on `/ws/c`: one record frame.
const MAX_MESSAGE: usize = MAX_FRAME;
/// Open `/ws/c` sockets across the listener.
pub const MAX_SOCKETS: usize = 32;
/// Open `/ws/c` sockets from one peer address.
pub const MAX_SOCKETS_PER_IP: usize = 8;

/// Admission for `/ws/c`: a global socket budget plus a per-address one.
pub(crate) struct Gate {
    sem: Arc<Semaphore>,
    per_ip: Arc<std::sync::Mutex<HashMap<IpAddr, usize>>>,
    per_ip_cap: usize,
}

/// One admitted socket; frees its slots on drop.
pub(crate) struct Ticket {
    _permit: OwnedSemaphorePermit,
    ip: Option<IpAddr>,
    per_ip: Arc<std::sync::Mutex<HashMap<IpAddr, usize>>>,
}

impl Default for Gate {
    fn default() -> Self {
        Self::new(MAX_SOCKETS, MAX_SOCKETS_PER_IP)
    }
}

impl Gate {
    pub(crate) fn new(total: usize, per_ip: usize) -> Self {
        Self {
            sem: Arc::new(Semaphore::new(total)),
            per_ip: Arc::default(),
            per_ip_cap: per_ip,
        }
    }

    /// A ticket, or `None` when either budget is spent. `peer` is `None` behind a local proxy.
    pub(crate) fn admit(&self, peer: Option<IpAddr>) -> Option<Ticket> {
        let mut map = self
            .per_ip
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ip) = peer
            && map.get(&ip).copied().unwrap_or(0) >= self.per_ip_cap
        {
            return None;
        }
        let permit = Arc::clone(&self.sem).try_acquire_owned().ok()?;
        if let Some(ip) = peer {
            *map.entry(ip).or_default() += 1;
        }
        Some(Ticket {
            _permit: permit,
            ip: peer,
            per_ip: Arc::clone(&self.per_ip),
        })
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let Some(ip) = self.ip else { return };
        let mut map = self
            .per_ip
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(n) = map.get_mut(&ip) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                map.remove(&ip);
            }
        }
    }
}

/// Upgrade `req` and run a tunnel session on it.
pub(crate) fn upgrade(
    host: Arc<TunnelHost>,
    peer: Option<IpAddr>,
    req: Request<Incoming>,
) -> Response<RespBody> {
    let Some(ticket) = host.direct_gate().admit(peer) else {
        return json_error(
            HeaderProfile::Web,
            StatusCode::SERVICE_UNAVAILABLE,
            "too many connections",
        );
    };
    let (resp, on_upgrade) = match upgrade_websocket(req, HeaderProfile::Web) {
        Ok(pair) => pair,
        Err(resp) => return *resp,
    };
    let route = peer.map_or("lan", kind_of);
    tokio::spawn(async move {
        let _ticket = ticket;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn ip(n: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, n))
    }

    #[test]
    fn gate_caps_per_address_and_releases_on_drop() {
        let gate = Gate::new(8, 2);
        let a = gate.admit(Some(ip(1))).expect("1st");
        let _b = gate.admit(Some(ip(1))).expect("2nd");
        assert!(gate.admit(Some(ip(1))).is_none());
        assert!(gate.admit(Some(ip(2))).is_some());
        drop(a);
        assert!(gate.admit(Some(ip(1))).is_some());
    }

    #[test]
    fn gate_caps_the_listener_across_addresses() {
        let gate = Gate::new(3, 2);
        let held: Vec<_> = (1..=3)
            .map(|n| gate.admit(Some(ip(n))).expect("slot"))
            .collect();
        assert!(gate.admit(Some(ip(9))).is_none());
        assert!(gate.admit(None).is_none());
        assert_eq!(gate.per_ip.lock().expect("lock").len(), 3);
        drop(held);
        assert!(gate.per_ip.lock().expect("lock").is_empty());
        assert!(gate.admit(None).is_some());
    }
}
