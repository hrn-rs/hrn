//! WebSocket client for long-lived binary protocols: extra request headers (bearer tokens),
//! RFC 6455 close codes in both directions, and Pong events. Used by the relay v2 control and
//! pipe sockets; the reader half also serves upgraded server sockets.

use crate::seal::ct_eq;
use crate::ws::{WsTarget, build_tls_config, parse_general_ws_url, read_http_head};
use crate::ws_frame::{WsCodec, WsCodecReader, WsCodecWriter, WsFrame, WsIo, WsOpcode};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use hrn_kernel::{HrnError, Result};
use rustls::pki_types::ServerName;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

/// Close code for a close frame that carried none (RFC 6455 section 7.1.5).
pub const CLOSE_NO_STATUS: u16 = 1005;
/// Close code for a connection that ended without a close frame.
pub const CLOSE_ABNORMAL: u16 = 1006;

/// One message or control event, with the peer's close code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WsMsg {
    /// Complete text message.
    Text(String),
    /// Complete binary message.
    Binary(Vec<u8>),
    /// Ping payload; the caller answers it.
    Ping(Vec<u8>),
    /// Pong payload.
    Pong(Vec<u8>),
    /// Close frame (its code, or [`CLOSE_NO_STATUS`]) or EOF ([`CLOSE_ABNORMAL`]).
    Close(u16),
}

/// Message reader over any codec read half. Reassembles fragments and keeps close codes.
pub struct WsMsgReader<R> {
    inner: WsCodecReader<R>,
    max_message_bytes: usize,
    assembled: Vec<u8>,
    frag: Option<WsOpcode>,
}

impl<R: AsyncRead + Unpin> WsMsgReader<R> {
    /// Wraps `inner`; messages above `max_message_bytes` fail with [`HrnError::Tool`]
    /// containing `too large`.
    pub fn new(mut inner: WsCodecReader<R>, max_message_bytes: usize) -> Self {
        inner.set_max_message_bytes(max_message_bytes);
        Self {
            inner,
            max_message_bytes,
            assembled: Vec::new(),
            frag: None,
        }
    }

    /// Next message. A read error is returned as is; EOF is `Close(1006)`.
    pub async fn next(&mut self) -> Result<WsMsg> {
        loop {
            let Some(frame) = self.inner.read_frame().await? else {
                return Ok(WsMsg::Close(CLOSE_ABNORMAL));
            };
            match frame.opcode {
                WsOpcode::Close => return Ok(WsMsg::Close(close_code(&frame.payload))),
                WsOpcode::Ping => return Ok(WsMsg::Ping(frame.payload)),
                WsOpcode::Pong => return Ok(WsMsg::Pong(frame.payload)),
                op @ (WsOpcode::Text | WsOpcode::Binary) => {
                    if self.frag.is_some() {
                        return Err(HrnError::Tool("ws data frame inside a fragment".to_owned()));
                    }
                    if frame.fin {
                        return finish(op, frame.payload);
                    }
                    self.frag = Some(op);
                    self.assembled = frame.payload;
                }
                WsOpcode::Continuation => {
                    let Some(op) = self.frag else {
                        return Err(HrnError::Tool("unexpected ws continuation".to_owned()));
                    };
                    if self.assembled.len().saturating_add(frame.payload.len())
                        > self.max_message_bytes
                    {
                        return Err(HrnError::Tool("ws message too large".to_owned()));
                    }
                    self.assembled.extend_from_slice(&frame.payload);
                    if frame.fin {
                        self.frag = None;
                        return finish(op, std::mem::take(&mut self.assembled));
                    }
                }
            }
        }
    }
}

/// Whether `err` is an inbound message over the reader's size cap.
pub fn is_too_large(err: &HrnError) -> bool {
    matches!(err, HrnError::Tool(m) if m.contains("byte limit") || m.contains("too large"))
}

fn finish(op: WsOpcode, data: Vec<u8>) -> Result<WsMsg> {
    if op == WsOpcode::Text {
        String::from_utf8(data)
            .map(WsMsg::Text)
            .map_err(|_| HrnError::Tool("ws invalid UTF-8".to_owned()))
    } else {
        Ok(WsMsg::Binary(data))
    }
}

fn close_code(payload: &[u8]) -> u16 {
    match payload {
        [a, b, ..] => u16::from_be_bytes([*a, *b]),
        _ => CLOSE_NO_STATUS,
    }
}

/// Sends a close frame carrying `code` on any codec write half.
pub async fn send_close_code<W: AsyncWrite + Unpin>(
    writer: &mut WsCodecWriter<W>,
    code: u16,
) -> Result<()> {
    writer
        .send_frame(&WsFrame {
            fin: true,
            opcode: WsOpcode::Close,
            payload: code.to_be_bytes().to_vec(),
        })
        .await
}

/// Read half of a [`WsClient`].
pub struct WsClientReader(WsMsgReader<ReadHalf<WsIo>>);

impl WsClientReader {
    /// Next message.
    pub async fn next(&mut self) -> Result<WsMsg> {
        self.0.next().await
    }
}

/// Write half of a [`WsClient`] (masked frames).
pub struct WsClientWriter(WsCodecWriter<WriteHalf<WsIo>>);

impl WsClientWriter {
    /// Sends a binary message.
    pub async fn send_binary(&mut self, data: &[u8]) -> Result<()> {
        self.0.send_binary(data).await
    }

    /// Sends a text message.
    pub async fn send_text(&mut self, text: &str) -> Result<()> {
        self.0.send_text(text).await
    }

    /// Sends a Ping.
    pub async fn send_ping(&mut self, payload: &[u8]) -> Result<()> {
        self.0.send_ping(payload).await
    }

    /// Sends a Pong.
    pub async fn send_pong(&mut self, payload: &[u8]) -> Result<()> {
        self.0.send_pong(payload).await
    }

    /// Sends a close frame with `code`.
    pub async fn close(&mut self, code: u16) -> Result<()> {
        send_close_code(&mut self.0, code).await
    }
}

/// A connected client socket.
pub struct WsClient {
    reader: WsClientReader,
    writer: WsClientWriter,
}

impl WsClient {
    /// Splits into halves for concurrent use.
    pub fn into_split(self) -> (WsClientReader, WsClientWriter) {
        (self.reader, self.writer)
    }

    /// Sends a binary message.
    pub async fn send_binary(&mut self, data: &[u8]) -> Result<()> {
        self.writer.send_binary(data).await
    }

    /// Sends a text message.
    pub async fn send_text(&mut self, text: &str) -> Result<()> {
        self.writer.send_text(text).await
    }

    /// Sends a Ping.
    pub async fn send_ping(&mut self, payload: &[u8]) -> Result<()> {
        self.writer.send_ping(payload).await
    }

    /// Sends a close frame with `code`.
    pub async fn close(&mut self, code: u16) -> Result<()> {
        self.writer.close(code).await
    }

    /// Next message.
    pub async fn next(&mut self) -> Result<WsMsg> {
        self.reader.next().await
    }
}

/// Connects to `ws://` or `wss://` with extra request headers. A non-101 answer maps to an
/// error by status: 401/403 -> [`HrnError::Auth`], 404 -> [`HrnError::NotFound`],
/// 429 and 5xx -> retryable [`HrnError::Provider`], anything else -> [`HrnError::Tool`].
/// Header values never appear in errors.
pub async fn connect_ws_client(
    url: &str,
    headers: &[(&str, &str)],
    timeout: Duration,
    max_message_bytes: usize,
) -> Result<WsClient> {
    for (k, v) in headers {
        if [k, v]
            .iter()
            .any(|s| s.bytes().any(|b| matches!(b, b'\r' | b'\n' | 0)))
        {
            return Err(HrnError::Config("invalid ws request header".to_owned()));
        }
    }
    let target = parse_general_ws_url(url)?;
    let disp = target.display_url.clone();
    let mut io = dial(&target, timeout).await?;

    let mut key_bytes = [0u8; 16];
    getrandom::getrandom(&mut key_bytes)
        .map_err(|e| HrnError::Tool(format!("ws key rng failed: {e}")))?;
    let key = B64.encode(key_bytes);
    let mut req = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n",
        target.path_and_query, target.host_header
    );
    for (k, v) in headers {
        req.push_str(k);
        req.push_str(": ");
        req.push_str(v);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");
    let handshake = async {
        io.write_all(req.as_bytes())
            .await
            .map_err(|e| HrnError::Tool(format!("ws handshake write failed: {e}")))?;
        io.flush()
            .await
            .map_err(|e| HrnError::Tool(format!("ws handshake flush failed: {e}")))?;
        let mut buf = Vec::with_capacity(1024);
        let mut chunk = [0u8; 1024];
        let end = read_http_head(&mut io, &mut buf, &mut chunk, timeout, &disp).await?;
        Ok::<_, HrnError>((buf, end))
    };
    let (buf, head_end) = tokio::time::timeout(timeout, handshake)
        .await
        .map_err(|_| HrnError::Tool(format!("ws handshake timed out for {disp}")))??;
    let head = String::from_utf8_lossy(buf.get(..head_end).unwrap_or_default());
    let status_line = head.lines().next().unwrap_or_default();
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    if status != 101 {
        return Err(upgrade_error(status, &disp));
    }
    let expected = crate::ws_accept_key(&key);
    let accepted = head.lines().skip(1).any(|line| {
        line.split_once(':').is_some_and(|(k, v)| {
            k.trim().eq_ignore_ascii_case("sec-websocket-accept")
                && ct_eq(v.trim().as_bytes(), expected.as_bytes())
        })
    });
    if !accepted {
        return Err(HrnError::Auth(format!(
            "ws server `{disp}` returned invalid Sec-WebSocket-Accept"
        )));
    }
    let leftover = buf.get(head_end + 4..).unwrap_or_default().to_vec();
    let (r, w) = WsCodec::client(io, leftover).into_split();
    Ok(WsClient {
        reader: WsClientReader(WsMsgReader::new(r, max_message_bytes)),
        writer: WsClientWriter(w),
    })
}

async fn dial(target: &WsTarget, timeout: Duration) -> Result<WsIo> {
    let disp = &target.display_url;
    let tcp = tokio::time::timeout(
        timeout,
        TcpStream::connect((target.bare_host.as_str(), target.port)),
    )
    .await
    .map_err(|_| HrnError::Tool(format!("ws connect timed out for {disp}")))?
    .map_err(|e| HrnError::Tool(format!("ws connect failed for {disp}: {e}")))?;
    let _ = tcp.set_nodelay(true);
    if !target.is_tls {
        return Ok(WsIo::Plain(tcp));
    }
    let server_name = ServerName::try_from(target.bare_host.clone())
        .map_err(|_| HrnError::Config(format!("invalid TLS host `{}`", target.bare_host)))?;
    let connector = TlsConnector::from(Arc::new(build_tls_config()?));
    let tls = tokio::time::timeout(timeout, connector.connect(server_name, tcp))
        .await
        .map_err(|_| HrnError::Tool(format!("ws TLS handshake timeout for {disp}")))?
        .map_err(|e| HrnError::Tool(format!("ws TLS connect failed for {disp}: {e}")))?;
    Ok(WsIo::Tls(Box::new(tls)))
}

fn upgrade_error(status: u16, disp: &str) -> HrnError {
    let msg = format!("ws upgrade to {disp} answered {status}");
    match status {
        401 | 403 => HrnError::Auth(msg),
        404 => HrnError::NotFound(msg),
        429 | 500..=599 => HrnError::Provider {
            message: msg,
            retryable: true,
            retry_after_secs: None,
        },
        _ => HrnError::Tool(msg),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ws_frame::WsConfig;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    async fn serve_once(status: &'static str) -> (u16, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut req = vec![0u8; 4096];
            let n = sock.read(&mut req).await.expect("read");
            let text = String::from_utf8_lossy(&req[..n]).into_owned();
            let key = text
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("sec-websocket-key")
                        .then(|| v.trim().to_owned())
                })
                .unwrap_or_default();
            if status != "101" {
                let resp = format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\n\r\n");
                sock.write_all(resp.as_bytes()).await.expect("write");
                return text;
            }
            let resp = format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
                crate::ws_accept_key(&key)
            );
            sock.write_all(resp.as_bytes()).await.expect("write");
            let (r, mut w) =
                WsCodec::from_io(sock, Vec::new(), WsConfig::server(1 << 20)).into_split();
            let mut r = WsMsgReader::new(r, 1 << 20);
            let WsMsg::Binary(b) = r.next().await.expect("msg") else {
                panic!("binary expected");
            };
            w.send_binary(&b).await.expect("echo");
            w.send_frame(&WsFrame {
                fin: false,
                opcode: WsOpcode::Binary,
                payload: vec![1, 2],
            })
            .await
            .expect("frag1");
            w.send_pong(b"p").await.expect("pong");
            w.send_frame(&WsFrame {
                fin: true,
                opcode: WsOpcode::Continuation,
                payload: vec![3],
            })
            .await
            .expect("frag2");
            let WsMsg::Close(code) = r.next().await.expect("close") else {
                panic!("close expected");
            };
            send_close_code(&mut w, code).await.expect("close back");
            text
        });
        (port, task)
    }

    #[tokio::test]
    async fn headers_close_codes_and_fragments() {
        let (port, srv) = serve_once("101").await;
        let mut ws = connect_ws_client(
            &format!("ws://127.0.0.1:{port}/h/x/ws/host"),
            &[("Authorization", "Bearer tok"), ("X-Hrn-Relay-Key", "k")],
            Duration::from_secs(5),
            1 << 16,
        )
        .await
        .expect("connect");
        ws.send_binary(&[9, 9]).await.expect("send");
        assert_eq!(ws.next().await.expect("echo"), WsMsg::Binary(vec![9, 9]));
        assert_eq!(ws.next().await.expect("pong"), WsMsg::Pong(b"p".to_vec()));
        assert_eq!(ws.next().await.expect("frag"), WsMsg::Binary(vec![1, 2, 3]));
        ws.close(4410).await.expect("close");
        assert_eq!(ws.next().await.expect("close"), WsMsg::Close(4410));
        let req = srv.await.expect("srv");
        assert!(req.contains("Authorization: Bearer tok\r\n"), "{req}");
        assert!(req.contains("X-Hrn-Relay-Key: k\r\n"), "{req}");
    }

    #[tokio::test]
    async fn status_maps_to_error_kind() {
        for (status, want) in [("401", "auth"), ("404", "not_found"), ("429", "provider")] {
            let (port, _srv) = serve_once(status).await;
            let err = connect_ws_client(
                &format!("ws://127.0.0.1:{port}/x"),
                &[("Authorization", "Bearer secret-token")],
                Duration::from_secs(5),
                1024,
            )
            .await
            .err()
            .expect("must fail");
            assert_eq!(err.code(), want, "{err}");
            assert!(!err.to_string().contains("secret-token"));
        }
        let bad = connect_ws_client(
            "ws://127.0.0.1:1/x",
            &[("a", "b\r\nc")],
            Duration::from_secs(1),
            1,
        )
        .await
        .err()
        .expect("header injection");
        assert_eq!(bad.code(), "config");
    }
}
